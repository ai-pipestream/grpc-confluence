package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import ai.pipestream.server.FlowControlInterceptor;
import ai.pipestream.sync.v1.ConnectionOutput;
import ai.pipestream.sync.v1.ConnectionServiceGrpc;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.ProtocolMessageEnum;
import com.google.protobuf.Timestamp;
import com.google.rpc.RetryInfo;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/**
 * The shared plumbing of the rpc handler classes behind {@link ConfluenceGrpcService}:
 * session lookup, paging, query building, validation and failure mapping.
 */
abstract class ConfluenceHandlers {

    /**
     * What every handler class shares.
     *
     * @param sessions the resolved connections
     * @param attachmentMaxBytes inline attachment byte cap; 0 means no cap
     * @param downloadChunkBytes default bytes per download message
     * @param downloadMaxChunkBytes the most bytes per download message
     * @param downstream optional extra sink for {@code Sync}; {@code null} for none
     * @param ledgerSink optional ledger sink for {@code Sync}; {@code null} for none
     */
    record Shared(ConfluenceSessions sessions, long attachmentMaxBytes, int downloadChunkBytes,
            int downloadMaxChunkBytes, ChangeSink downstream, SyncTableChangeSink ledgerSink) {
    }

    final ConfluenceSessions sessions;
    final ConfluenceLimits limits;
    final ConnectionServiceGrpc.ConnectionServiceBlockingStub connections;
    final long attachmentMaxBytes;
    final int downloadChunkBytes;
    final int downloadMaxChunkBytes;
    final ChangeSink downstream;
    final SyncTableChangeSink ledgerSink;

    ConfluenceHandlers(Shared shared) {
        this.sessions = shared.sessions();
        this.limits = shared.sessions().limits();
        this.connections = shared.sessions().connections();
        this.attachmentMaxBytes = shared.attachmentMaxBytes();
        this.downloadChunkBytes = shared.downloadChunkBytes();
        this.downloadMaxChunkBytes = shared.downloadMaxChunkBytes();
        this.downstream = shared.downstream();
        this.ledgerSink = shared.ledgerSink();
    }

    /** The connection a request names: the catalog row, or the process default when empty. */
    Session session(String connectionId) {
        return sessions.session(connectionId);
    }

    /** The largest {@code limit} any v2 list route accepts. */
    static final int MAX_LIMIT = 250;

    static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();
    static final ObjectMapper JSON =
            new ObjectMapper();
    /** {@code GET /attachments/{id}} and {@code GET /custom-content/{id}}. */
    static final Set<String> ATTACHMENT_INCLUDES = Set.of("include-labels",
            "include-properties", "include-operations", "include-versions",
            "include-collaborators");

    /** The bytes per download message: the caller's or the default, at most the ceiling. */
    int chunkBytes(int requested) {
        return Math.min(requested > 0 ? requested : downloadChunkBytes, downloadMaxChunkBytes);
    }

    /**
     * Re-chunks {@code in} onto a flow-controlled stream, enforcing the
     * caller's ceiling ({@code max}, 0 = no cap) on the running total.
     *
     * @return false when the client cancelled
     */
    static <T> boolean streamChunks(InputStream in, int chunk, long max,
            String what, FlowControl<T> flow, Function<ByteString, T> wrap)
            throws IOException, InterruptedException {
        byte[] buffer = new byte[chunk];
        long total = 0;
        while (true) {
            int read = in.readNBytes(buffer, 0, chunk);
            if (read <= 0) {
                return true;
            }
            total += read;
            if (max > 0 && total > max) {
                throw Status.FAILED_PRECONDITION
                        .withDescription(what + " exceeded the requested max_bytes " + max)
                        .asRuntimeException();
            }
            if (!flow.send(wrap.apply(ByteString.copyFrom(buffer, 0, read)))) {
                return false;
            }
            if (read < chunk) {
                return true;
            }
        }
    }

    /**
     * A binary download's sender. Readiness is enforced for every stream by
     * {@link FlowControlInterceptor} (the send parks the handler's virtual
     * thread until the transport is ready, so a slow client never makes the
     * server buffer a whole binary); this wrapper turns a cancelled call
     * into a {@code false} answer so the download loop stops quietly.
     */
    static final class FlowControl<T> {
        private final StreamObserver<T> observer;
        private final Context context = Context.current();

        private FlowControl(StreamObserver<T> observer) {
            this.observer = observer;
        }

        static <T> FlowControl<T> of(StreamObserver<T> observer) {
            return new FlowControl<>(observer);
        }

        /** Sends once the transport is ready; false when the call was cancelled. */
        boolean send(T message) {
            if (context.isCancelled()) {
                return false;
            }
            try {
                observer.onNext(message);
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.CANCELLED) {
                    return false;
                }
                throw e;
            }
            return true;
        }
    }

    /** The task date filters are epoch milliseconds on the wire. */
    static void epochMillis(Query query, String name, boolean set,
            Timestamp at) {
        if (set) {
            query.put(name, String.valueOf(Math.addExact(Math.multiplyExact(at.getSeconds(), 1000L),
                    at.getNanos() / 1_000_000L)));
        }
    }

    /** Request order kept, duplicates and blanks dropped. */
    static List<String> distinctNonBlank(List<String> values) {
        LinkedHashSet<String> distinct = new LinkedHashSet<>();
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                distinct.add(value);
            }
        }
        return new ArrayList<>(distinct);
    }

    /**
     * Whether a v1 offset page is the last: it is empty, or holds fewer results than the limit
     * Confluence says it applied, which can be lower than the {@code limit} asked for.
     */
    static boolean lastOffsetPage(JsonNode page, int limit) {
        JsonNode stated = page.path("limit");
        int applied = stated.isIntegralNumber() && stated.intValue() > 0
                ? Math.min(limit, stated.intValue()) : limit;
        int size = page.path("results").size();
        return size == 0 || size < applied;
    }

    /** A time as the audit routes take it: milliseconds since the epoch. */
    static String epochMillis(Timestamp time, String field) {
        return String.valueOf(ConfluenceWriter.epochMillis(time, field));
    }

    /** The JSON array a v1 route answers; a {@link ConfluenceClient.MalformedResponseException} otherwise. */
    static JsonNode requireArray(JsonNode body, String route) throws IOException {
        if (body == null || !body.isArray()) {
            throw ConfluenceClient.MalformedResponseException.missing(route, "a JSON array", body);
        }
        return body;
    }

    /**
     * Walks a v1 offset-paged list ({@code start}/{@code limit}), handing
     * each result to {@code onNode}, until a page holds fewer results than
     * the limit Confluence says it applied, or {@code maxResults} were sent.
     *
     * @param pageSize the request's page size; 0 = {@code defaultLimit}
     * @param maxResults the most results to send; 0 = all
     * @param defaultLimit the route's documented default limit
     * @param onFirstPage given the first page's answer before its results; may be {@code null}
     */
    void walkV1(Session session, String path, Map<String, String> query, int pageSize,
            int maxResults, int defaultLimit, Consumer<JsonNode> onNode,
            Consumer<JsonNode> onFirstPage) throws IOException, InterruptedException {
        if (pageSize < 0) {
            throw invalid("page_size must not be negative, got " + pageSize);
        }
        if (maxResults < 0) {
            throw invalid("max_results must not be negative, got " + maxResults);
        }
        int limit = pageSize == 0 ? defaultLimit : pageSize;
        int sent = 0;
        for (int start = 0; ; ) {
            requireNotCancelled();
            Map<String, String> params = new TreeMap<>(query);
            params.put("start", String.valueOf(start));
            params.put("limit", String.valueOf(limit));
            JsonNode page = session.client().getList(path, params);
            JsonNode results = page.path("results");
            if (start == 0 && onFirstPage != null) {
                onFirstPage.accept(page);
            }
            for (JsonNode node : results) {
                if (maxResults > 0 && sent >= maxResults) {
                    return;
                }
                onNode.accept(node);
                sent++;
            }
            if (lastOffsetPage(page, limit)) {
                return;
            }
            start += results.size();
        }
    }

    /**
     * Streams the results of a search page by page, each page followed by
     * its {@link SearchPage}, until the last page or {@code maxResults}
     * results (0 = no cap).
     */
    static void searchPages(CqlSearch search, String route, Map<String, String> query,
            String cursor, int maxResults, Consumer<JsonNode> onResult, Consumer<SearchPage> onPage)
            throws IOException, InterruptedException {
        long[] sent = {0};
        search.walk(route, query, cursor, (results, page) -> {
            requireNotCancelled();
            for (JsonNode node : results) {
                if (maxResults > 0 && sent[0] == maxResults) {
                    break;
                }
                onResult.accept(node);
                sent[0]++;
            }
            onPage.accept(page);
            return maxResults == 0 || sent[0] < maxResults;
        });
    }

    /** One rpc body: blocking, may throw anything {@link #fail} maps. */
    @FunctionalInterface
    interface Handler {
        void run() throws Exception;
    }

    /** Runs an rpc body, mapping any failure onto the observer. */
    static void handle(StreamObserver<?> observer, Handler body) {
        try {
            body.run();
        } catch (Throwable t) {
            fail(observer, t);
        }
    }

    /** Sends the single message of a unary rpc and completes it. */
    static <T> void reply(StreamObserver<T> observer, T message) {
        observer.onNext(message);
        observer.onCompleted();
    }

    /** Walks a list route, streaming each mapped result, then completes the stream. */
    <T> void stream(Session session, String path, Query query, StreamObserver<T> observer,
            Function<JsonNode, T> map) throws IOException, InterruptedException {
        walk(session, path, query.map(), node -> observer.onNext(map.apply(node)));
        observer.onCompleted();
    }

    /** A query carrying the connection's list page size. */
    static Query limit(Session session) {
        return new Query().put("limit", String.valueOf(session.config().pageSize()));
    }

    /** INVALID_ARGUMENT when a request field is set that the chosen route does not accept. */
    static void reject(boolean set, String field, String route) {
        if (set) {
            throw invalid(field + " is not accepted by " + route);
        }
    }

    /**
     * The answer of a single-entity read, once every body it holds has a slot
     * in {@code Body}. INTERNAL otherwise: the reply would come back OK with
     * the body the caller asked for left out.
     */
    static JsonNode requireBodySlots(JsonNode node, String route) {
        List<String> unknown = ConfluenceMapper.bodyKeysWithoutSlot(node);
        if (!unknown.isEmpty()) {
            throw Status.INTERNAL.withDescription("Confluence answered " + route
                    + " with a body under " + String.join(", ", unknown)
                    + ", a representation Body has no slot for; not answering without it")
                    .asRuntimeException();
        }
        return node;
    }

    /** A single-entity read's body format: UNSPECIFIED = storage, per the request docs. */
    static Query singleBodyQuery(BodyFormat format, Set<BodyFormat> accepted, String route) {
        BodyFormat effective = format == BodyFormat.BODY_FORMAT_UNSPECIFIED
                ? BodyFormat.BODY_FORMAT_STORAGE_XHTML : format;
        return new Query().put("body-format", ConfluenceRoutes.bodyFormat(effective, accepted, route));
    }

    /** A list's body format: UNSPECIFIED = metadata-only, so nothing is sent. */
    static void listBodyFormat(Query query, BodyFormat format, Set<BodyFormat> accepted,
            String route) {
        if (format != BodyFormat.BODY_FORMAT_UNSPECIFIED) {
            query.put("body-format", ConfluenceRoutes.bodyFormat(format, accepted, route));
        }
    }

    /** The {@code include-*} flags of {@code include} that the route offers. */
    static void includes(Query query, ContentIncludes include, Set<String> offered) {
        include(query, offered, "include-labels", include.getLabels());
        include(query, offered, "include-properties", include.getProperties());
        include(query, offered, "include-operations", include.getOperations());
        include(query, offered, "include-likes", include.getLikes());
        include(query, offered, "include-versions", include.getVersions());
        include(query, offered, "include-favorited-by-current-user-status",
                include.getFavoritedByCurrentUser());
        include(query, offered, "include-direct-children", include.getDirectChildren());
        include(query, offered, "include-collaborators", include.getCollaborators());
        include(query, offered, "include-webresources", include.getWebResources());
    }

    static void include(Query query, Set<String> offered, String flag, boolean set) {
        if (set && offered.contains(flag)) {
            query.put(flag, "true");
        }
    }

    /** The v2 query value of a proto enum: its name without the prefix, lower-cased. */
    static String apiValue(ProtocolMessageEnum value, String prefix) {
        String name = value.getValueDescriptor().getName();
        if (!name.startsWith(prefix)) {
            throw invalid("enum " + name + " lacks prefix " + prefix);
        }
        return name.substring(prefix.length()).toLowerCase(Locale.ROOT);
    }

    void walk(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode, BooleanSupplier done)
            throws IOException, InterruptedException {
        String url = path;
        Map<String, String> params = query;
        ConfluenceClient.CursorGuard guard = new ConfluenceClient.CursorGuard(path);
        while (url != null && !done.getAsBoolean()) {
            requireNotCancelled();
            ConfluenceClient.ResultPage resultPage = session.client().getPage(url, params);
            resultPage.body().path("results").forEach(onNode);
            url = guard.check(resultPage.nextUrl());
            params = Map.of();
        }
    }

    /**
     * Walks a list route like {@link #walk}, but answers {@code false}
     * instead of failing when the first page is a 404 (the id is not of
     * this route's kind).
     */
    boolean walkIfFound(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode) throws IOException, InterruptedException {
        ConfluenceClient.ResultPage first;
        try {
            first = session.client().getPage(path, query);
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404) {
                return false;
            }
            throw e;
        }
        first.body().path("results").forEach(onNode);
        if (first.nextUrl() != null) {
            walk(session, first.nextUrl(), Map.of(), onNode);
        }
        return true;
    }

    /** CANCELLED once the client has gone: stop paging instead of reading on for nobody. */
    static void requireNotCancelled() {
        if (Context.current().isCancelled()) {
            throw Status.CANCELLED.withDescription("the client cancelled the call")
                    .asRuntimeException();
        }
    }

    void walk(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode) throws IOException, InterruptedException {
        walk(session, path, query, onNode, () -> false);
    }

    static <T extends Message> T requireValid(T message) {
        VALIDATOR.requireValid(message);
        return message;
    }

    /** Takes the failure of an rpc body on the thread that ends the call with it, when bound. */
    static final ScopedValue<Consumer<Failure>> FAILURE_TAP = ScopedValue.newInstance();

    static void fail(StreamObserver<?> observer, Throwable t) {
        Failure failure = Failure.of(t);
        if (FAILURE_TAP.isBound()) {
            FAILURE_TAP.get().accept(failure);
        }
        observer.onError(failure.toException());
    }

    /**
     * A failure as the gRPC status it maps to.
     *
     * @param status the gRPC status
     * @param httpStatus the HTTP status Confluence answered with; 0 when it did not answer
     * @param retryAfterSeconds the seconds Confluence asked to wait; -1 when it named none
     */
    record Failure(Status status, int httpStatus, long retryAfterSeconds) {

        /** Maps any failure of an rpc body. */
        static Failure of(Throwable t) {
            if (t instanceof StatusRuntimeException e) {
                return new Failure(e.getStatus(), 0, -1L);
            } else if (t instanceof ConfluenceClient.ConfluenceApiException e) {
                // A redirect is not followed: the base URL names another
                // place than the one the API is served from, and no retry of
                // this call changes that.
                Status status = (switch (e.status()) {
                    case 400 -> Status.INVALID_ARGUMENT;
                    case 401, 403 -> Status.PERMISSION_DENIED;
                    case 404 -> Status.NOT_FOUND;
                    case 409 -> Status.ABORTED;
                    case 429 -> Status.RESOURCE_EXHAUSTED;
                    case 501 -> Status.UNIMPLEMENTED;
                    default -> e.status() >= 300 && e.status() < 400
                            ? Status.FAILED_PRECONDITION : Status.INTERNAL;
                }).withDescription(e.getMessage());
                return new Failure(status, e.status(), e.retryAfterSeconds());
            }
            Status status;
            if (t instanceof SyncTableChangeSink.WriteFailedException e) {
                // The ledger's own code is not this call's: its PERMISSION_DENIED
                // or NOT_FOUND would read as Confluence's. A ledger that could
                // not be reached in time is UNAVAILABLE (run the Sync again);
                // any other refusal is INTERNAL. The description names the RPC.
                status = (switch (e.ledgerStatus()) {
                    case UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, CANCELLED, ABORTED ->
                            Status.UNAVAILABLE;
                    default -> Status.INTERNAL;
                }).withDescription(e.getMessage());
            } else if (t instanceof ConfluenceCrawler.SpacesNotFoundException e) {
                status = Status.NOT_FOUND.withDescription(e.getMessage());
            } else if (t instanceof ConfluenceClient.ForgeAppRequiredException e) {
                status = Status.FAILED_PRECONDITION.withDescription(e.getMessage());
            } else if (t instanceof KafkaChangeSink.DeliveryFailedException e) {
                // Kafka's refusal is not this call's: a missing grant there
                // would read as Confluence's. Retriable (broker unreachable,
                // timed out) is UNAVAILABLE, run the Sync again; any other
                // refusal is INTERNAL. The description names topic and key.
                status = (e.retriable() ? Status.UNAVAILABLE : Status.INTERNAL)
                        .withDescription(e.getMessage());
            } else if (t instanceof ConfluenceClient.RepeatedCursorException
                    || t instanceof ConfluenceClient.MalformedResponseException) {
                // Confluence was reached and answered; the answer cannot be read.
                status = Status.INTERNAL.withDescription(t.getMessage());
            } else if (t instanceof ConfluenceClient.UnsafePathException
                    || t instanceof AdfCodec.AdfException) {
                status = Status.INVALID_ARGUMENT.withDescription(t.getMessage());
            } else if (t instanceof InterruptedException e) {
                Thread.currentThread().interrupt();
                status = Status.CANCELLED.withDescription("interrupted: " + e.getMessage());
            } else if (t instanceof IOException e) {
                status = Status.UNAVAILABLE.withDescription("Confluence unreachable: " + e.getMessage());
            } else {
                status = Status.INTERNAL.withDescription(String.valueOf(t.getMessage()));
            }
            return new Failure(status, 0, -1L);
        }

        /** The status as an exception, with {@code RetryInfo} when a wait was named. */
        StatusRuntimeException toException() {
            if (retryAfterSeconds < 0) {
                return status.asRuntimeException();
            }
            return StatusProto.toStatusRuntimeException(
                    com.google.rpc.Status.newBuilder()
                            .setCode(status.getCode().value())
                            .setMessage(String.valueOf(status.getDescription()))
                            .addDetails(Any.pack(
                                    RetryInfo.newBuilder()
                                            .setRetryDelay(com.google.protobuf.Duration.newBuilder()
                                                    .setSeconds(retryAfterSeconds))
                                            .build()))
                            .build());
        }

        /** The failure as a {@code Mutate} outcome. */
        MutateError toMutateError() {
            MutateError.Builder error = MutateError.newBuilder()
                    .setCode(switch (status.getCode()) {
                        case INVALID_ARGUMENT -> MutateErrorCode.MUTATE_ERROR_CODE_INVALID_ARGUMENT;
                        case PERMISSION_DENIED -> MutateErrorCode.MUTATE_ERROR_CODE_PERMISSION_DENIED;
                        case NOT_FOUND -> MutateErrorCode.MUTATE_ERROR_CODE_NOT_FOUND;
                        case ABORTED -> MutateErrorCode.MUTATE_ERROR_CODE_CONFLICT;
                        case RESOURCE_EXHAUSTED -> MutateErrorCode.MUTATE_ERROR_CODE_THROTTLED;
                        case UNAVAILABLE -> MutateErrorCode.MUTATE_ERROR_CODE_UNAVAILABLE;
                        case FAILED_PRECONDITION -> MutateErrorCode.MUTATE_ERROR_CODE_FAILED_PRECONDITION;
                        default -> MutateErrorCode.MUTATE_ERROR_CODE_INTERNAL;
                    })
                    .setMessage(String.valueOf(status.getDescription()))
                    .setHttpStatus(httpStatus);
            if (retryAfterSeconds >= 0) {
                error.setRetryAfter(com.google.protobuf.Duration.newBuilder()
                        .setSeconds(retryAfterSeconds));
            }
            return error.build();
        }
    }

    /**
     * One resolved connection.
     *
     * @param connectionId the catalog connection id
     * @param config the connector config
     * @param client the authorized REST client
     * @param mapper the response mapper
     * @param output the connection's output settings
     */
    record Session(String connectionId, ConfluenceConnectorConfig config,
            ConfluenceClient client, ConfluenceMapper mapper, ConnectionOutput output) {
    }
}
