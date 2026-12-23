package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.DiscoverOptions;
import ai.pipestream.confluence.v1.ExtractOptions;
import ai.pipestream.confluence.v1.FetchOptions;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceDescriptionFormat;
import ai.pipestream.confluence.v1.SpaceStatus;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.DiscoverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExpiredCursorPolicy;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import ai.pipestream.server.FlowControlInterceptor;
import ai.pipestream.server.WatchStream;
import ai.pipestream.server.WriteDedupe;
import ai.pipestream.server.WriteRefused;
import ai.pipestream.server.WriteStream;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.BindableService;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;

/**
 * The connector platform's {@code ConnectorService} for Confluence Cloud.
 * Every call reads the site a {@code ConnectionContext} names with the
 * settings and secrets it carries. InvokeAction runs the custom actions of
 * {@link ConfluenceActions}.
 */
public final class ConfluenceConnectorGrpcService
        implements ConnectorServiceGrpc.AsyncService, BindableService, AutoCloseable {

    private static final System.Logger LOG = System.getLogger(ConfluenceConnectorGrpcService.class.getName());
    private static final int DEFAULT_EVIDENCE = 5;
    /** Size of the content chunks Fetch sends: a caller that lowers its message limit still takes one. */
    private static final int CONTENT_CHUNK_BYTES = 64 * 1024;
    private static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();

    private final ConnectorDescriptor descriptor;
    private final ConfluenceLimits limits;
    private final HttpClient http;
    private final InstantSource clock;
    private final Map<String, Site> sites = new ConcurrentHashMap<>();
    private final WriteDedupe<WriteReceipt> dedupe = new WriteDedupe<>(WriteDedupe.DEFAULT_CAPACITY,
            receipt -> receipt.toBuilder().setReplayed(true).build());
    private final WriteDedupe<List<InvokeActionResponse>> actionDedupe = new WriteDedupe<>(
            WriteDedupe.DEFAULT_CAPACITY, ConfluenceConnectorGrpcService::replayed);
    private final RereadRetry retry;
    private volatile ConfluenceWatch.QueueListener queueListener = ConfluenceWatch.QueueListener.NONE;

    /** One site as a connection reads it, kept while its address and credentials stay the same. */
    private record Site(byte[] fingerprint, ConfluenceConnectorConfig config, ConfluenceClient client,
            ConfluenceMapper mapper, ForgeEventQueue queue, ServerServiceDefinition vendor) {
    }

    /**
     * Creates the service.
     *
     * @param limits the request budget of each connection
     */
    public ConfluenceConnectorGrpcService(ConfluenceLimits limits) {
        this(limits, RereadRetry.DEFAULTS);
    }

    /**
     * Creates the service with a retry policy for the queued events of a watch.
     *
     * @param limits the request budget of each connection
     * @param retry when a failed read of a queued event is tried again, and how often
     */
    public ConfluenceConnectorGrpcService(ConfluenceLimits limits, RereadRetry retry) {
        this(limits, InstantSource.system(), retry);
    }

    ConfluenceConnectorGrpcService(ConfluenceLimits limits, InstantSource clock) {
        this(limits, clock, RereadRetry.DEFAULTS);
    }

    ConfluenceConnectorGrpcService(ConfluenceLimits limits, InstantSource clock, RereadRetry retry) {
        this(limits, clock, retry, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build());
    }

    /**
     * Creates the service over an HTTP client of the caller's.
     *
     * @param limits the request budget of each connection
     * @param clock the time source
     * @param retry when a failed read of a queued event is tried again, and how often
     * @param http the client of every REST and queue request; {@link #close} shuts it down
     */
    ConfluenceConnectorGrpcService(ConfluenceLimits limits, InstantSource clock, RereadRetry retry, HttpClient http) {
        this.limits = limits;
        this.clock = clock;
        this.retry = Objects.requireNonNull(retry, "retry");
        this.http = Objects.requireNonNull(http, "http");
        String version = ConfluenceConnectorGrpcService.class.getPackage().getImplementationVersion();
        this.descriptor = ConfluenceKinds.descriptor(version == null ? "" : version);
    }

    /**
     * The service definition, with every server-streaming rpc behind
     * {@link FlowControlInterceptor}.
     *
     * @return the bound service
     */
    @Override
    public ServerServiceDefinition bindService() {
        return ServerInterceptors.intercept(ConnectorServiceGrpc.bindService(this),
                new FlowControlInterceptor());
    }

    /**
     * Tells {@code listener} of each read and acknowledgement of the event queue by the watches opened after.
     *
     * @param listener the listener
     */
    void onQueue(ConfluenceWatch.QueueListener listener) {
        this.queueListener = Objects.requireNonNull(listener, "listener");
    }

    /** Ends the requests in flight and releases the HTTP client. */
    @Override
    public void close() {
        http.shutdownNow();
    }

    @Override
    public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
        observer.onNext(DescribeResponse.newBuilder().setConnector(descriptor).build());
        observer.onCompleted();
    }

    @Override
    public void probe(ProbeRequest request, StreamObserver<ProbeResponse> observer) {
        try {
            if (request.getLimit() < 0) {
                throw invalid("limit must not be negative");
            }
            Site site = site(request.getConnection());
            int cap = request.getLimit() > 0 ? request.getLimit() : DEFAULT_EVIDENCE;
            ProbeResponse.Builder response = ProbeResponse.newBuilder();
            try {
                JsonNode caller = site.client.get("/rest/api/user/current", Map.of());
                if (caller.path("type").asString("").equals("anonymous")) {
                    throw new IOException("Confluence answered as the anonymous user: it does not accept"
                            + " the email and API token");
                }
                response.setIdentity(caller.path("accountId").asString(""));
                List<EntityRef> evidence = new ArrayList<>();
                walk(site, spacesQuery(site, DiscoverOptions.getDefaultInstance()),
                        node -> evidence.add(ref(request.getConnection(), node.path("id").asString(""))),
                        () -> evidence.size() >= cap);
                response.setOk(true).addAllEvidence(evidence.subList(0, Math.min(cap, evidence.size())));
            } catch (IOException e) {
                response.clear().setOk(false).setErrorMessage(String.valueOf(e.getMessage()));
            }
            observer.onNext(response.build());
            observer.onCompleted();
        } catch (Throwable t) {
            observer.onError(ConnectorErrors.of(t));
        }
    }

    @Override
    public void discover(DiscoverRequest request, StreamObserver<DiscoverResponse> observer) {
        try {
            for (String kind : request.getKindsList()) {
                if (!kind.equals(ConfluenceKinds.SPACE)) {
                    throw invalid("kind " + kind + " is not a top-level kind; Discover returns spaces");
                }
            }
            if (request.hasParent()) {
                throw invalid("Confluence has no containers under " + request.getParent().getKind()
                        + "; Discover returns spaces");
            }
            if (request.getLimit() < 0) {
                throw invalid("limit must not be negative");
            }
            DiscoverOptions options = request.hasOptions()
                    ? unpack(request.getOptions(), DiscoverOptions.class, "options")
                    : DiscoverOptions.getDefaultInstance();
            Site site = site(request.getConnection());
            int cap = request.getLimit();
            int[] sent = {0};
            // A pass reads the view description and no icon; anything else is not the canonical space.
            boolean partial = options.getIncludeIcon()
                    || options.getDescriptionFormat() == SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_PLAIN;
            walk(site, spacesQuery(site, options), node -> {
                if (cap > 0 && sent[0] >= cap) {
                    return;
                }
                Space space = site.mapper.toSpace(node);
                VALIDATOR.requireValid(space);
                observer.onNext(DiscoverResponse.newBuilder()
                        .setEntity(entity(request.getConnection(), space, partial)).build());
                sent[0]++;
            }, () -> cap > 0 && sent[0] >= cap);
            observer.onCompleted();
        } catch (Throwable t) {
            observer.onError(ConnectorErrors.of(t));
        }
    }

    @Override
    public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
        try {
            ExtractOptions options = request.hasOptions()
                    ? unpack(request.getOptions(), ExtractOptions.class, "options")
                    : ExtractOptions.getDefaultInstance();
            if (request.getOnExpiredCursor() == ExpiredCursorPolicy.UNRECOGNIZED) {
                throw invalid("on_expired_cursor is a value this connector does not know");
            }
            Site site = site(request.getConnection());
            BooleanSupplier cancelled = observer instanceof ServerCallStreamObserver<ExtractResponse> call
                    ? call::isCancelled : () -> false;
            new ConfluenceExtract(site.config, site.client, clock, limits).run(request, options,
                    event -> observer.onNext(ExtractResponse.newBuilder().setEvent(event).build()), cancelled);
            observer.onCompleted();
        } catch (Throwable t) {
            observer.onError(ConnectorErrors.of(t));
        }
    }

    /** A space as the envelope a pass sends for it. */
    private Entity entity(ConnectionContext connection, Space space, boolean partial) {
        Instant now = clock.instant();
        return ConfluenceEntities.toEntity(connection.getConnectionId(), ConfluenceEntity.newBuilder()
                .setEntityId(space.getId())
                .setSpace(space)
                .setIngestedAt(ProtoTime.timestamp(now))
                .build(), ChangeSink.Origin.NONE, false, partial);
    }

    private static EntityRef ref(ConnectionContext connection, String spaceId) {
        return EntityRef.newBuilder()
                .setConnectorId(ConfluenceKinds.CONNECTOR_ID)
                .setConnectionId(connection.getConnectionId())
                .setKind(ConfluenceKinds.SPACE)
                .setNativeId(spaceId)
                .build();
    }

    @Override
    public void fetch(FetchRequest request, StreamObserver<FetchResponse> observer) {
        try {
            FetchOptions options = request.hasOptions()
                    ? unpack(request.getOptions(), FetchOptions.class, "options")
                    : FetchOptions.getDefaultInstance();
            long max = request.getMaxBytes();
            if (max < 0) {
                throw invalid("max_bytes must not be negative");
            }
            Site site = site(request.getConnection());
            Entity entity = new ConfluenceFetch(site.config, site.client, clock).read(request, options);
            boolean content = request.getIncludeContent() && entity.getContent().hasReference();
            String what = entity.getRef().getKind() + " " + entity.getRef().getNativeId();
            if (content && max > 0 && entity.getContent().getSizeBytes() > max) {
                throw ConnectorErrors.contentTooLarge(what + " is " + entity.getContent().getSizeBytes()
                        + " bytes, above the requested max_bytes " + max);
            }
            observer.onNext(frame(FetchFrame.newBuilder().setEntity(entity)));
            FetchCompleted.Builder completed = FetchCompleted.newBuilder();
            if (content) {
                MessageDigest digest = Sha256.digest();
                long sent = 0;
                StreamedBinary binary = site.client.openAttachmentStream(
                        site.mapper.siteRelative(entity.getContent().getReference()));
                try (InputStream in = binary.body()) {
                    if (max > 0 && binary.contentLength() > max) {
                        throw ConnectorErrors.contentTooLarge("the download of " + what + " is "
                                + binary.contentLength() + " bytes, above the requested max_bytes " + max);
                    }
                    byte[] buffer = new byte[CONTENT_CHUNK_BYTES];
                    for (int read = in.readNBytes(buffer, 0, buffer.length); read > 0;
                            read = in.readNBytes(buffer, 0, buffer.length)) {
                        sent += read;
                        // The running total is checked too: both declared sizes may be absent or wrong.
                        if (max > 0 && sent > max) {
                            throw ConnectorErrors.contentTooLarge(what + " exceeded the requested max_bytes " + max);
                        }
                        digest.update(buffer, 0, read);
                        observer.onNext(frame(FetchFrame.newBuilder()
                                .setContentChunk(ByteString.copyFrom(buffer, 0, read))));
                    }
                }
                completed.setContentBytes(sent).setSha256(HexFormat.of().formatHex(digest.digest()));
            }
            observer.onNext(frame(FetchFrame.newBuilder().setCompleted(completed)));
            observer.onCompleted();
        } catch (Throwable t) {
            observer.onError(ConnectorErrors.of(t));
        }
    }

    @Override
    public StreamObserver<WriteRequest> write(StreamObserver<WriteResponse> observer) {
        return new WriteStream(observer, connection -> {
            Site site = site(connection);
            return new ConfluenceWrite(connection.getConnectionId(), site.config, site.client, site.mapper, clock,
                    TaskPoller.of(limits));
        }, ConfluenceWrite::status, dedupe, WriteHandlers.MUTATE_CONCURRENCY);
    }

    @Override
    public void invokeAction(InvokeActionRequest request, StreamObserver<InvokeActionResponse> observer) {
        try {
            MethodDescriptor<?, ?> method = ConfluenceActions.method(request.getCustomActionId());
            if (method == null) {
                throw StatusProto.toStatusRuntimeException(ConnectorErrors.status(Status.Code.UNIMPLEMENTED,
                        ConnectorErrors.ACTION_UNSUPPORTED, request.getCustomActionId().isEmpty()
                                ? "custom_action_id is required"
                                : "the connector declares no custom action " + request.getCustomActionId()));
            }
            if (request.hasTarget()) {
                throw invalid("target must be unset: the action's request names what it reads or writes");
            }
            Site site = site(request.getConnection());
            Message asked = ConfluenceActions.request(method, request.getRequest());
            if (!ConfluenceActions.mutating(method)) {
                ConfluenceActions.invoke(site.vendor, method, asked, observer);
                return;
            }
            String connectionId = request.getConnection().getConnectionId();
            String key = request.getIdempotencyKey();
            List<InvokeActionResponse> frames = key.isEmpty() ? change(site, connectionId, method, asked, key)
                    : actionDedupe.run(connectionId, key, request.getCustomActionId() + " "
                            + HexFormat.of().formatHex(Sha256.digest().digest(asked.toByteArray())),
                            () -> change(site, connectionId, method, asked, key));
            frames.forEach(observer::onNext);
            observer.onCompleted();
        } catch (Throwable t) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            observer.onError(t instanceof WriteRefused refused
                    ? StatusProto.toStatusRuntimeException(refused.status())
                    : ConnectorErrors.of(t));
        }
    }

    /**
     * Runs an action that changes Confluence: its result, then the receipt
     * of each entity it wrote. An action of {@link ConfluenceActions#TASKS}
     * or {@link ConfluenceActions#TRANSITIONS} answers once the task its
     * rpc started has ended; one of {@link ConfluenceActions#PARENTS} also
     * names what was under the item it deleted.
     */
    private List<InvokeActionResponse> change(Site site, String connectionId, MethodDescriptor<?, ?> method,
            Message asked, String key) throws InterruptedException {
        ConfluenceActions.Lookup lookup = lookup(site, connectionId);
        String rpc = method.getBareMethodName();
        ConfluenceActions.Owner owner = ConfluenceActions.accessOwner(method, asked, lookup);
        List<ConfluenceActions.Owner> owners = owner != null ? List.of(owner)
                : ConfluenceActions.transitionOwners(method, asked, lookup);
        Map<EntityRef, Entity> before = access(site, connectionId, owners);
        boolean task = ConfluenceActions.TASKS.contains(rpc);
        ConfluenceTreeAction tree = task || ConfluenceActions.PARENTS.contains(rpc)
                ? new ConfluenceTreeAction(site.client, site.config.pageSize(), TaskPoller.of(limits)) : null;
        ConfluenceTreeAction.Before below = null;
        if (tree != null) {
            try {
                below = tree.before(asked, lookup);
            } catch (IOException e) {
                throw ConnectorErrors.of(e);
            }
        }
        ConfluenceActions.Outcome outcome = ConfluenceActions.change(site.vendor, method, asked,
                ConfluenceActions.named(method, asked, lookup));
        List<ConfluenceActions.Written> wrote = treeWrites(tree, task, rpc, asked, outcome, below);
        if (ConfluenceActions.TRANSITIONS.contains(rpc)) {
            try {
                new ConfluenceTransition(site.client, site.mapper, TaskPoller.of(limits))
                        .await(rpc, asked, outcome.result().getResult());
            } catch (IOException e) {
                throw ConnectorErrors.of(e);
            }
        }
        List<InvokeActionResponse> frames = new ArrayList<>();
        frames.add(outcome.result());
        if (!owners.isEmpty()) {
            frames.addAll(accessReceipts(site, connectionId, owners, before, rpc, key));
        }
        ConfluenceWrite write = new ConfluenceWrite(connectionId, site.config, site.client, site.mapper, clock,
                TaskPoller.of(limits));
        for (ConfluenceActions.Written written : wrote) {
            frames.add(InvokeActionResponse.newBuilder().setReceipt(write.receiptOf(written.kind(), written.id(),
                    written.deleted(), key, rpc + " " + (written.deleted() ? "deleted "
                            : "wrote ") + written.kind() + " " + written.id())).build());
        }
        return List.copyOf(frames);
    }

    /** Answers what an action asks of Confluence about the connection's content and principals. */
    private ConfluenceActions.Lookup lookup(Site site, String connectionId) {
        return new ConfluenceActions.Lookup() {
            @Override
            public String contentKind(String contentId) throws InterruptedException {
                return ConfluenceConnectorGrpcService.contentKind(site, contentId);
            }

            @Override
            public String spaceId(String spaceKey) throws InterruptedException {
                return ConfluenceConnectorGrpcService.spaceId(site, spaceKey);
            }

            @Override
            public String labelId(String ownerKind, String contentId, String name) throws InterruptedException {
                return ConfluenceConnectorGrpcService.this.labelId(site, ownerKind, contentId, name);
            }

            @Override
            public List<String> groupMembers(String groupId) throws InterruptedException {
                try {
                    return new ConfluenceFetch(site.config, site.client, clock).group(connectionId, groupId).keySet()
                            .stream().filter(ref -> ref.getKind().equals("group_member")).map(EntityRef::getNativeId)
                            .toList();
                } catch (IOException e) {
                    throw ConnectorErrors.of(e);
                }
            }

            @Override
            public List<ConfluenceActions.InScope> spaces() throws InterruptedException {
                try {
                    return SpaceListing.list(site.config, site.client, site.mapper).stream()
                            .map(space -> new ConfluenceActions.InScope(space.getId(), space.getKey(),
                                    space.getType() == SpaceType.SPACE_TYPE_PERSONAL))
                            .toList();
                } catch (IOException e) {
                    throw ConnectorErrors.of(e);
                }
            }
        };
    }

    /**
     * What an action wrote: what its rpc names, or for an rpc that starts a task, what the task
     * did once it ended; with what was under an item it deleted.
     */
    private static List<ConfluenceActions.Written> treeWrites(ConfluenceTreeAction tree, boolean task, String rpc,
            Message asked, ConfluenceActions.Outcome outcome, ConfluenceTreeAction.Before below)
            throws InterruptedException {
        List<ConfluenceActions.Written> wrote = outcome.written();
        if (tree == null) {
            return wrote;
        }
        try {
            if (task) {
                return tree.after(rpc, asked, outcome.result().getResult(), below);
            }
            wrote = new ArrayList<>(wrote);
            wrote.addAll(tree.moved(rpc, below));
            return wrote;
        } catch (IOException e) {
            throw ConnectorErrors.of(e);
        }
    }

    /**
     * The receipts of the access control entities an action changed: each one deleted, made or at a
     * new revision since {@code before}.
     */
    private List<InvokeActionResponse> accessReceipts(Site site, String connectionId,
            List<ConfluenceActions.Owner> owners, Map<EntityRef, Entity> before, String rpc, String key)
            throws InterruptedException {
        List<InvokeActionResponse> frames = new ArrayList<>();
        Map<EntityRef, Entity> after = access(site, connectionId, owners);
        LOG.log(System.Logger.Level.INFO, "{0}: {1} access control entities of {2} owner(s) before,"
                + " {3} after, {4}", ConfluenceActions.id(rpc), before.size(), owners.size(), after.size(),
                sameAccess(before, after) ? "none changed" : "some changed");
        Instant now = clock.instant();
        Timestamp at = Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
        before.keySet().stream().filter(ref -> !after.containsKey(ref))
                .forEach(ref -> frames.add(InvokeActionResponse.newBuilder().setReceipt(WriteReceipt.newBuilder()
                        .setIdempotencyKey(key).setEntity(ref).setWrittenAt(at)
                        .setReceipt(rpc + " deleted " + ref.getKind() + " " + ref.getNativeId())).build()));
        after.forEach((ref, entity) -> {
            Entity was = before.get(ref);
            if (was == null || !was.getRevisionId().equals(entity.getRevisionId())) {
                frames.add(InvokeActionResponse.newBuilder().setReceipt(WriteReceipt.newBuilder()
                        .setIdempotencyKey(key).setEntity(ref).setWrittenAt(at)
                        .setRevisionId(entity.getRevisionId())
                        .setReceipt(rpc + " wrote " + ref.getKind() + " " + ref.getNativeId())).build());
            }
        });
        return frames;
    }

    /** Whether two reads of an owner's access control hold the same entities at the same revisions. */
    private static boolean sameAccess(Map<EntityRef, Entity> one, Map<EntityRef, Entity> other) {
        return one.keySet().equals(other.keySet()) && one.entrySet().stream().allMatch(
                entry -> entry.getValue().getRevisionId().equals(other.get(entry.getKey()).getRevisionId()));
    }

    /** The access control entities of items or spaces, as a pass with security sends them. */
    private Map<EntityRef, Entity> access(Site site, String connectionId, List<ConfluenceActions.Owner> owners)
            throws InterruptedException {
        Map<EntityRef, Entity> read = new LinkedHashMap<>();
        try {
            ConfluenceFetch fetch = new ConfluenceFetch(site.config, site.client, clock);
            for (ConfluenceActions.Owner owner : owners) {
                read.putAll(fetch.access(connectionId, owner.kind(), owner.id()));
            }
        } catch (IOException e) {
            throw ConnectorErrors.of(e);
        }
        return read;
    }

    /** The id of the space of a key. */
    private static String spaceId(Site site, String spaceKey) throws InterruptedException {
        try {
            String id = site.client.get("/api/v2/spaces", Map.of("keys", spaceKey)).path("results").path(0)
                    .path("id").asString("");
            if (id.isEmpty()) {
                throw Status.NOT_FOUND.withDescription("Confluence knows no space " + spaceKey).asRuntimeException();
            }
            return id;
        } catch (IOException e) {
            throw ConnectorErrors.of(e);
        }
    }

    /** The kind of a content item an action names by id alone, as Confluence answers it. */
    private static String contentKind(Site site, String contentId) throws InterruptedException {
        if (contentId.isBlank()) {
            throw invalid("the request names no content item");
        }
        String wire;
        try {
            ObjectNode body = JsonNodeFactory.instance.objectNode();
            body.putArray("contentIds").add(contentId);
            wire = site.client.post("/api/v2/content/convert-ids-to-types", body).path("results")
                    .path(contentId).asString("");
        } catch (IOException e) {
            throw ConnectorErrors.of(e);
        }
        if (wire.isEmpty()) {
            throw Status.NOT_FOUND.withDescription("Confluence knows no content item " + contentId)
                    .asRuntimeException();
        }
        return ContentKind.ofWire(wire).map(ContentKind::kind).orElseThrow(() -> Status.FAILED_PRECONDITION
                .withDescription("content item " + contentId + " is a " + wire + ", which this connector does not"
                        + " read by id, so the action could send no receipt for it").asRuntimeException());
    }

    /** The id of the label of a name on a page or blog post; empty when the item has none. */
    private String labelId(Site site, String ownerKind, String contentId, String name)
            throws InterruptedException {
        try {
            return new ConfluenceCrawler(site.config, site.client, new InMemoryChangeSink(), clock)
                    .labelId(ownerKind, contentId, name);
        } catch (IOException e) {
            throw ConnectorErrors.of(e);
        }
    }

    /** The frames of an earlier run of an action, each receipt marked as replayed. */
    private static List<InvokeActionResponse> replayed(List<InvokeActionResponse> frames) {
        List<InvokeActionResponse> replayed = new ArrayList<>();
        for (InvokeActionResponse frame : frames) {
            replayed.add(frame.hasReceipt() ? frame.toBuilder()
                    .setReceipt(frame.getReceipt().toBuilder().setReplayed(true)).build() : frame);
        }
        return replayed;
    }

    @Override
    public StreamObserver<WatchChangesRequest> watchChanges(StreamObserver<WatchChangesResponse> observer) {
        return new WatchStream(observer, open -> {
            Site site = site(open.getConnection());
            return new ConfluenceWatch(open, new ConfluenceWatch.Site(site.config, site.client, site.queue), clock,
                    retry, limits, queueListener);
        }, ConnectorErrors::of, ConfluenceWatch.DEFAULT_POLL_INTERVAL, clock);
    }

    private static FetchResponse frame(FetchFrame.Builder frame) {
        return FetchResponse.newBuilder().setFrame(frame).build();
    }

    private static Map<String, String> spacesQuery(Site site, DiscoverOptions options) {
        if (options.getType() == SpaceType.UNRECOGNIZED || options.getStatus() == SpaceStatus.UNRECOGNIZED) {
            throw invalid("options name a space type or status this connector does not know");
        }
        List<String> keys = options.getSpaceKeysList().isEmpty() ? site.config.spaces() : options.getSpaceKeysList();
        return SpaceHandlers.spacesQuery(site.config.pageSize(), keys, options.getSpaceIdsList(),
                options.getType(), options.getStatus(), options.getLabelsList(), options.getFavoritedBy(),
                options.getNotFavoritedBy(), options.getSort(),
                options.getDescriptionFormat() == SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_UNSPECIFIED
                        ? SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_VIEW : options.getDescriptionFormat(),
                options.getIncludeIcon()).map();
    }

    private static void walk(Site site, Map<String, String> query, Consumer<JsonNode> onNode, BooleanSupplier done)
            throws IOException, InterruptedException {
        String url = "/api/v2/spaces";
        Map<String, String> params = query;
        CursorGuard guard = new CursorGuard(url);
        while (url != null && !done.getAsBoolean()) {
            if (Context.current().isCancelled()) {
                throw Status.CANCELLED.withDescription("the caller cancelled").asRuntimeException();
            }
            ResultPage page = site.client.getPage(url, params);
            page.body().path("results").forEach(onNode);
            url = guard.check(page.nextUrl());
            params = Map.of();
        }
    }

    /** The site a connection context names, checked and with a client of its own request budget. */
    private Site site(ConnectionContext connection) {
        if (!connection.hasSettings()) {
            throw invalid("connection.settings is required");
        }
        if (!connection.hasSecrets()) {
            throw invalid("connection.secrets is required");
        }
        ConnectorSettings settings = unpack(connection.getSettings(), ConnectorSettings.class,
                "connection.settings");
        ConnectorSecrets secrets = unpack(connection.getSecrets(), ConnectorSecrets.class, "connection.secrets");
        if (settings.getBaseUrl().isBlank() || settings.getEmail().isBlank()) {
            throw invalid("connection.settings needs base_url and email");
        }
        if (!isHttpUrl(settings.getBaseUrl())) {
            throw invalid("connection.settings base_url must be an http or https URL");
        }
        String apiBaseUrl = settings.getApiBaseUrl().strip();
        if (!apiBaseUrl.isEmpty() && !isHttpUrl(apiBaseUrl)) {
            throw invalid("connection.settings api_base_url must be an http or https URL");
        }
        if (secrets.getApiToken().isBlank()) {
            throw invalid("connection.secrets needs api_token");
        }
        if (settings.getPageSize() < 0 || settings.getMaxAttachmentBytes() < 0) {
            throw invalid("connection.settings page_size and max_attachment_bytes must not be negative");
        }
        ConfluenceConnectorConfig.Builder config = ConfluenceConnectorConfig.builder()
                .baseUrl(settings.getBaseUrl())
                .apiBaseUrl(apiBaseUrl)
                .email(settings.getEmail())
                .apiToken(secrets.getApiToken())
                .spaces(settings.getSpaceKeysList())
                .maxAttachmentBytes(settings.getMaxAttachmentBytes());
        if (settings.getPageSize() > 0) {
            config.pageSize(settings.getPageSize());
        }
        switch (settings.getBodyFormat()) {
            case BODY_FORMAT_UNSPECIFIED -> {
            }
            case BODY_FORMAT_STORAGE_XHTML, BODY_FORMAT_ATLAS_DOC_FORMAT ->
                    config.bodyFormat(ConfluenceRoutes.representation(settings.getBodyFormat()));
            default -> throw invalid("connection.settings body_format must be STORAGE_XHTML or ATLAS_DOC_FORMAT, not "
                    + bodyFormatName(settings.getBodyFormat()));
        }
        ConfluenceConnectorConfig built;
        try {
            built = config.build();
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw invalid("connection.settings: " + e.getMessage());
        }
        String queueUrl = settings.getForgeQueueUrl().strip();
        String queueSecret = secrets.getForgeQueueSecret();
        if (!queueUrl.isEmpty() && queueSecret.isBlank()) {
            throw invalid("connection.secrets needs forge_queue_secret with connection.settings forge_queue_url");
        }
        if (!queueUrl.isEmpty() && !isQueueUrl(queueUrl)) {
            throw invalid("connection.settings forge_queue_url must be an https URL");
        }
        String appUrl = settings.getForgeAppUrl().strip();
        String appSecret = secrets.getForgeAppSecret();
        if (!appUrl.isEmpty() && appSecret.isBlank()) {
            throw invalid("connection.secrets needs forge_app_secret with connection.settings forge_app_url");
        }
        if (!appUrl.isEmpty() && !isQueueUrl(appUrl)) {
            throw invalid("connection.settings forge_app_url must be an https URL");
        }
        ForgeApp app = appUrl.isEmpty() ? null : new ForgeApp(appUrl, appSecret);
        byte[] fingerprint = fingerprint(built, queueUrl, queueUrl.isEmpty() ? "" : queueSecret, appUrl,
                appUrl.isEmpty() ? "" : appSecret);
        if (connection.getConnectionId().isEmpty()) {
            return newSite(fingerprint, built, queueUrl, queueSecret, app);
        }
        return sites.compute(connection.getConnectionId(), (id, cached) ->
                cached != null && MessageDigest.isEqual(cached.fingerprint, fingerprint)
                        && cached.config.equals(built)
                        ? cached : newSite(fingerprint, built, queueUrl, queueSecret, app));
    }

    private Site newSite(byte[] fingerprint, ConfluenceConnectorConfig config, String queueUrl, String queueSecret,
            ForgeApp app) {
        ConfluenceClient client = new ConfluenceClient(config.apiBaseUrl(), config.email(), config.apiToken(), limits,
                http);
        // The connection names the site's app; the one of the process environment may be another site's.
        client.forgeAppOnly(app);
        return new Site(fingerprint, config, client, new ConfluenceMapper(config.baseUrl()),
                queueUrl.isEmpty() ? null : new ForgeEventQueue(queueUrl, queueSecret, http),
                ConfluenceGrpcService.builder()
                        .defaultConnection(config, client)
                        .limits(limits)
                        .build().bindService());
    }

    /** Whether a URL is one a Forge web trigger is called at: https, or http to this host. */
    private static boolean isQueueUrl(String value) {
        try {
            URI uri = new URI(value);
            return uri.getHost() != null && ("https".equalsIgnoreCase(uri.getScheme())
                    || "http".equalsIgnoreCase(uri.getScheme())
                            && ("localhost".equalsIgnoreCase(uri.getHost()) || "127.0.0.1".equals(uri.getHost())));
        } catch (URISyntaxException e) {
            return false;
        }
    }

    private static boolean isHttpUrl(String value) {
        try {
            URI uri = new URI(value);
            return uri.getHost() != null && ("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()));
        } catch (URISyntaxException e) {
            return false;
        }
    }

    private static String bodyFormatName(BodyFormat format) {
        return format == BodyFormat.UNRECOGNIZED ? "an unknown value" : format.name();
    }

    private static byte[] fingerprint(ConfluenceConnectorConfig config, String queueUrl, String queueSecret,
            String appUrl, String appSecret) {
        MessageDigest digest = Sha256.digest();
        for (String part : List.of(config.baseUrl(), config.apiBaseUrl(), config.email(), config.apiToken(),
                queueUrl, queueSecret, appUrl, appSecret)) {
            byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return digest.digest();
    }

    private static <T extends Message> T unpack(Any any, Class<T> type, String field) {
        if (!any.is(type)) {
            throw invalid(field + " must be a " + type.getSimpleName() + " of this connector, not "
                    + any.getTypeUrl());
        }
        try {
            return any.unpack(type);
        } catch (InvalidProtocolBufferException e) {
            throw invalid(field + " does not parse as " + type.getSimpleName());
        }
    }
}
