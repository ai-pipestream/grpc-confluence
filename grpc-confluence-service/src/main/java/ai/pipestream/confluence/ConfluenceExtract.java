package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.ExtractOptions;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceCursor;
import ai.pipestream.confluence.v1.SpaceSweep;
import ai.pipestream.confluence.v1.UnreadItems;
import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.KindRole;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.ScopeProgress;
import ai.pipestream.server.SweepCursors;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.InstantSource;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ProtoTime.timestamp;

/**
 * One Extract pass of the connector platform: runs the crawler over the
 * spaces the request covers, in full for a space with no cursor and from its
 * cursor otherwise, and turns what the crawler emits into the platform's
 * changes, scope markers and the pass marker. The marker of a space carries
 * its cursor, which also holds the items that could not be read; later
 * passes read those again. While a space is swept in full, the pass sends
 * where the sweep goes on, and a request that holds that goes on with it.
 */
final class ConfluenceExtract {

    /** The most space ids or keys one {@code GET /spaces} names. */
    private static final int SPACES_PER_REQUEST = 100;
    /** The most space keys the CQL step names; past it the step searches the site and keeps the hits of the spaces. */
    private static final int SPACES_PER_SEARCH = 50;

    /** The content kinds a full sweep of a space lists in full. */
    private static final List<String> SWEPT = List.of("page", "blog_post", "comment", "attachment", "label",
            "content_property", "space_property");
    /** The kinds a full sweep lists in full when a page, blog post, comment or attachment could not be read. */
    private static final List<String> SWEPT_ITEMS = List.of("page", "blog_post", "space_property");
    /** The kinds a full sweep lists in full when every tree route answered. */
    private static final List<String> SWEPT_TREE = List.of("whiteboard", "database", "folder", "smart_link");
    /** The kinds a full sweep lists in full when every database route answered too. */
    private static final List<String> SWEPT_DATABASE_DATA = List.of("database_entry", "database_field_definition");
    /** The access controls a full sweep with security lists in full when none was refused. */
    private static final List<String> SWEPT_SECURITY = List.of("access_chain", "restriction_state",
            "content_permission", "space_access", "space_permission_assignment", "space_role_assignment");

    private static final System.Logger LOG = System.getLogger(ConfluenceExtract.class.getName());

    private final ConfluenceConnectorConfig config;
    private final ConfluenceClient client;
    private final InstantSource clock;
    private final ConfluenceLimits limits;

    /**
     * Creates the pass runner of one connection.
     *
     * @param config the connection's site, credentials and defaults
     * @param client the connection's REST client
     * @param clock the time source of pass markers and cursors
     * @param limits the most pages and blog posts walked at a time, and when an item Confluence
     *        refused is read again
     */
    ConfluenceExtract(ConfluenceConnectorConfig config, ConfluenceClient client, InstantSource clock,
            ConfluenceLimits limits) {
        this.config = config;
        this.client = client;
        this.clock = clock;
        this.limits = limits;
    }

    /**
     * Runs one pass and sends its events in order, the pass marker last.
     *
     * @param request the pass to run
     * @param options the request's options, or the default instance
     * @param out takes each event; called by one thread at a time
     * @param cancelled whether the caller went away
     * @throws IOException when Confluence cannot be read
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for a request the connector cannot run
     */
    void run(ExtractRequest request, ExtractOptions options, Consumer<ExtractEvent> out, BooleanSupplier cancelled)
            throws IOException, InterruptedException {
        run(request, options, out, cancelled, null);
    }

    /** Runs the pass and optionally shares its resolved scope with a watch. */
    void run(ExtractRequest request, ExtractOptions options, Consumer<ExtractEvent> out, BooleanSupplier cancelled,
            Consumer<Set<String>> coverage) throws IOException, InterruptedException {
        String connectionId = request.getConnection().getConnectionId();
        check(request, options);
        String bodyFormat = bodyFormat(options.getBodyFormat(), config.bodyFormat());
        boolean narrowed = request.getScopeCount() > 0 || options.getSpaceKeysCount() > 0;
        Instant started = clock.instant();
        Unread unread = new Unread(started);
        ByteString selection = selection(request, bodyFormat);
        Map<String, SpaceSweep> sweeps = sweeps(request, selection);
        Map<String, ByteString> accessDigests = new HashMap<>();
        Map<String, String> sinces = sinces(request, sweeps.keySet(), unread, accessDigests);
        sweeps.forEach((spaceId, sweep) -> addUnread(unread, spaceId, sweep.getUnreadList()));
        List<Space> spaces = spaces(request, options, connectionId, sinces.keySet());
        if (coverage != null) {
            coverage.accept(coveredKeys(request, options, spaces));
        }
        Map<String, List<Space>> groups = new LinkedHashMap<>();
        for (Space space : spaces) {
            groups.computeIfAbsent(sinces.getOrDefault(space.getId(), sinces.getOrDefault("", "")),
                    since -> new ArrayList<>()).add(space);
        }
        PassSink sink = new PassSink(request, !bodyFormat.equals(config.bodyFormat()), unread,
                started.plus(limits.refusedRetry()).truncatedTo(ChronoUnit.SECONDS), selection, sweeps, out, cancelled);
        PassCompleted.Builder pass = PassCompleted.newBuilder().setStartedAt(timestamp(started)).setFull(true);
        for (Map.Entry<String, List<Space>> group : groups.entrySet()) {
            boolean searchSite = group.getValue().size() > SPACES_PER_SEARCH
                    || !narrowed && !config.hasSpaceAllowlist() && groups.size() == 1;
            ConfluenceConnectorConfig scope = new ConfluenceConnectorConfig(config.baseUrl(), config.email(),
                    config.apiToken(), searchSite ? List.of() : group.getValue().stream().map(Space::getKey).toList(),
                    config.pageSize(), bodyFormat, config.maxAttachmentBytes(), config.apiBaseUrl());
            ConfluenceCrawler crawler = new ConfluenceCrawler(scope, client, sink, clock, limits.crawlWorkers());
            if (request.getIncludeSecurity()) {
                crawler.comparingAccess(selection, accessDigests);
            } else {
                crawler.withoutSecurity();
            }
            String since = group.getKey();
            if (since.isEmpty()) {
                crawler.crawl(group.getValue(), sweeps);
            } else {
                pass.setFull(false);
                crawler.crawlIncremental(group.getValue(), since, options.getCqlChangeStep(), unread);
            }
        }
        boolean everySpace = !narrowed && sink.sends(ConfluenceKinds.SPACE) && everySpaceSent(sink, started);
        sink.completeConnection(started, clock.instant(), everySpace, !narrowed && request.getIncludeSecurity());
        out.accept(ExtractEvent.newBuilder().setPassCompleted(pass
                .putAllEntityCounts(sink.totals())
                .setErrors(sink.errors())
                .setCompletedAt(timestamp(clock.instant()))).build());
    }

    /**
     * The time each space is read from, by space id, from the cursors of a request: "" for a space
     * to sweep in full, and under the id "" the time of every space the request names no cursor for.
     * The items the cursors hold are added to {@code unread}, and what they hold of the access of
     * the items of each space to {@code accessDigests}.
     *
     * @param sweeping the ids of the spaces whose sweep goes on
     */
    private static Map<String, String> sinces(ExtractRequest request, Set<String> sweeping, Unread unread,
            Map<String, ByteString> accessDigests) {
        Map<String, String> sinces = new HashMap<>();
        for (ScopeCursor cursor : request.getSinceList()) {
            String spaceId = cursor.getScope().getNativeId();
            if (cursor.getCursor().isEmpty() || sweeping.contains(spaceId)) {
                sinces.put(spaceId, "");
                continue;
            }
            SpaceCursor decoded = SpaceCursors.decode(cursor.getCursor());
            sinces.put(spaceId, CrawlerBase.rfc3339(decoded.getSince()));
            addUnread(unread, spaceId, decoded.getUnreadList());
            accessDigests.put(spaceId, decoded.getAccessDigests());
        }
        return sinces;
    }

    private static void addUnread(Unread unread, String spaceId, List<UnreadItems> more) {
        for (UnreadItems items : more) {
            Instant retryAt = items.hasRetryAt() ? ProtoTime.instant(items.getRetryAt()) : Instant.MIN;
            items.getIdsList().forEach(id -> unread.add(new Unread.Item(spaceId, items.getKind(), id), retryAt));
        }
    }

    /** The sweeps of a request that read what this pass does, by space id. */
    private static Map<String, SpaceSweep> sweeps(ExtractRequest request, ByteString selection) {
        Map<String, SpaceSweep> sweeps = new HashMap<>();
        for (ScopeCursor entry : sweepCursors(request)) {
            if (!entry.getSweepCursor().isEmpty()) {
                SpaceSweep sweep = SpaceCursors.decodeSweep(entry.getSweepCursor());
                if (sweep.getSelection().equals(selection)) {
                    sweeps.put(entry.getScope().getNativeId(), sweep);
                }
            }
        }
        return sweeps;
    }

    /** The entries of {@code since}, with the sweep cursors as the connector sent them. */
    private static List<ScopeCursor> sweepCursors(ExtractRequest request) {
        try {
            return SweepCursors.own(request.getSinceList());
        } catch (IllegalArgumentException e) {
            throw invalid("since: " + e.getMessage());
        }
    }

    /** Digest of what a pass reads of a space. */
    private static ByteString selection(ExtractRequest request, String bodyFormat) {
        MessageDigest digest = Sha256.digest();
        ExtractRequest.newBuilder().addAllKinds(request.getKindsList().stream().distinct().sorted().toList())
                .setMetadataOnly(request.getMetadataOnly()).setIncludeSecurity(request.getIncludeSecurity()).build()
                .toByteString().asReadOnlyByteBufferList().forEach(digest::update);
        return ByteString.copyFrom(digest.digest(bodyFormat.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Checks what a pass can be refused for before it reads the site: its
     * kinds, its scopes, its cursors and its body format.
     *
     * @param request the pass
     * @param options the request's options, or the default instance
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for a request the connector cannot run
     */
    void check(ExtractRequest request, ExtractOptions options) {
        String connectionId = request.getConnection().getConnectionId();
        for (String kind : request.getKindsList()) {
            if (!ConfluenceKinds.EXTRACTED.contains(kind)) {
                throw invalid("kind " + kind + " is not a kind Extract emits");
            }
        }
        bodyFormat(options.getBodyFormat(), config.bodyFormat());
        for (EntityRef scope : request.getScopeList()) {
            spaceId(scope, connectionId, "scope");
        }
        for (ScopeCursor cursor : sweepCursors(request)) {
            if (!cursor.getSweepCursor().isEmpty()) {
                if (!cursor.hasScope()) {
                    throw invalid("since holds a sweep_cursor and no scope that names its space");
                }
                SpaceCursors.decodeSweep(cursor.getSweepCursor());
            }
            boolean unread = !cursor.getCursor().isEmpty()
                    && SpaceCursors.decode(cursor.getCursor()).getUnreadCount() > 0;
            if (unread && !cursor.hasScope()) {
                throw invalid("since holds a cursor with items of one space and no scope that names the space");
            }
            if (cursor.hasScope()) {
                spaceId(cursor.getScope(), connectionId, "since.scope");
            }
        }
    }

    /**
     * The keys of the spaces whose events a watch of a request reads: the keys it names, as
     * written, whether or not the space exists now, and the keys of the spaces it names by id.
     *
     * @param request the pass
     * @param options the request's options, or the default instance
     * @return the keys; empty when the watch covers every space the credentials see
     * @throws IOException when Confluence cannot be read
     * @throws InterruptedException when the calling thread is interrupted
     */
    Set<String> coveredKeys(ExtractRequest request, ExtractOptions options) throws IOException, InterruptedException {
        if (coversAllSpaces(request, options)) {
            return Set.of();
        }
        if (request.getScopeCount() == 0) {
            return Set.copyOf(options.getSpaceKeysCount() > 0 ? options.getSpaceKeysList() : config.spaces());
        }
        Set<String> keys = new LinkedHashSet<>(options.getSpaceKeysList());
        spaces(request, ExtractOptions.getDefaultInstance(), request.getConnection().getConnectionId(), Set.of())
                .forEach(space -> keys.add(space.getKey()));
        return Set.copyOf(keys);
    }

    private Set<String> coveredKeys(ExtractRequest request, ExtractOptions options, List<Space> spaces) {
        if (coversAllSpaces(request, options)) {
            return Set.of();
        }
        Set<String> keys = new LinkedHashSet<>();
        spaces.forEach(space -> keys.add(space.getKey()));
        return Set.copyOf(keys);
    }

    private boolean coversAllSpaces(ExtractRequest request, ExtractOptions options) {
        return request.getScopeCount() == 0 && options.getSpaceKeysCount() == 0 && !config.hasSpaceAllowlist();
    }

    /**
     * A crawled change as the platform's change.
     *
     * @param connectionId the connection the change belongs to
     * @param change the crawled change
     * @param origin where the crawler read the record
     * @param kinds the kinds to send; empty = every kind
     * @param security whether security was read
     * @param metadataOnly whether bodies are left out
     * @param otherFormat whether bodies were read in another format than the connection's
     * @return the change; null when its kind is not sent
     */
    static Change.Builder change(String connectionId, ConfluenceChange change, ChangeSink.Origin origin,
            Set<String> kinds, boolean security, boolean metadataOnly, boolean otherFormat) {
        ConfluenceEntity record = change.getEntity();
        String kind = ConfluenceEntities.kind(record);
        if (!kinds.isEmpty() && !kinds.contains(kind)
                || !security && ConfluenceKinds.role(kind) == KindRole.KIND_ROLE_ACCESS_CONTROL) {
            return null;
        }
        Change.Builder sent = Change.newBuilder()
                .setChangeId(change.getChangeId())
                .setCursor(change.getCursor())
                .setSource(PassSink.source(change.getSource()))
                .setOccurredAt(change.getOccurredAt());
        if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
            return sent.setOperation(ai.pipestream.integration.v1.ChangeOperation.CHANGE_OPERATION_DELETE)
                    .setEntity(Entity.newBuilder().setRef(ConfluenceEntities.ref(connectionId, record, origin)));
        }
        boolean partial = metadataOnly || otherFormat && ConfluenceEntities.hasBody(record);
        return sent.setOperation(ai.pipestream.integration.v1.ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setEntity(ConfluenceEntities.toEntity(connectionId,
                        metadataOnly ? ConfluenceEntities.withoutBody(record) : record, origin, security, partial));
    }

    /**
     * Whether the pass sent every space of the connection, so that a space it did not send is gone
     * and may be deleted with all that is in it. A listing can leave a space out for a moment, so
     * the site is listed once more: a space older than the pass that the pass did not send, or a
     * listing that fails, means no.
     */
    private boolean everySpaceSent(PassSink sink, Instant started) throws InterruptedException {
        if (config.hasSpaceAllowlist()) {
            return true; // Each named space was returned, or the pass has failed.
        }
        Map<String, Space> listed = new LinkedHashMap<>();
        try {
            list(Map.of(), new ConfluenceMapper(config.baseUrl()), listed);
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "the spaces could not be listed again, so this pass deletes no "
                    + "space: {0}", e.getMessage());
            return false;
        }
        Set<String> sent = sink.sentSpaces();
        List<String> left = listed.values().stream()
                .filter(space -> !sent.contains(space.getId()) && (!space.hasCreatedAt()
                        || ProtoTime.instant(space.getCreatedAt()).isBefore(started)))
                .map(Space::getKey).toList();
        if (!left.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, "the first listing of the spaces left out {0}, so this pass "
                    + "deletes no space", String.join(", ", left));
        }
        return left.isEmpty();
    }

    /**
     * The spaces the pass covers; every space the request or the connection names must exist. A
     * pass of every space also covers those with a cursor that the listing left out and that
     * Confluence returns by id.
     */
    private List<Space> spaces(ExtractRequest request, ExtractOptions options, String connectionId,
            Set<String> withCursor) throws IOException, InterruptedException {
        ConfluenceMapper mapper = new ConfluenceMapper(config.baseUrl());
        Map<String, Space> found = new LinkedHashMap<>();
        List<String> ids = new ArrayList<>();
        for (EntityRef scope : request.getScopeList()) {
            ids.add(spaceId(scope, connectionId, "scope"));
        }
        List<String> keys = !ids.isEmpty() || options.getSpaceKeysCount() > 0 ? options.getSpaceKeysList()
                : config.spaces();
        if (ids.isEmpty() && keys.isEmpty()) {
            list(Map.of(), mapper, found);
            listByIds(withCursor.stream().filter(id -> !id.isEmpty() && !found.containsKey(id)).toList(), mapper,
                    found);
            return List.copyOf(found.values());
        }
        listByIds(ids, mapper, found);
        for (int from = 0; from < keys.size(); from += SPACES_PER_REQUEST) {
            list(Map.of("keys", String.join(",", keys.subList(from, Math.min(keys.size(), from + SPACES_PER_REQUEST)))),
                    mapper, found);
        }
        List<String> missingIds = ids.stream().filter(id -> !found.containsKey(id)).distinct().toList();
        if (!missingIds.isEmpty()) {
            throw Status.NOT_FOUND.withDescription("Confluence did not return the spaces with the ids "
                    + String.join(", ", missingIds) + ": they do not exist or the credentials cannot see them")
                    .asRuntimeException();
        }
        Set<String> returned = new HashSet<>();
        found.values().forEach(space -> returned.add(space.getKey()));
        List<String> missingKeys = keys.stream().filter(key -> !returned.contains(key)).distinct().toList();
        if (!missingKeys.isEmpty()) {
            throw new ConfluenceCrawler.SpacesNotFoundException(missingKeys);
        }
        return List.copyOf(found.values());
    }

    private void listByIds(List<String> ids, ConfluenceMapper mapper, Map<String, Space> found)
            throws IOException, InterruptedException {
        for (int from = 0; from < ids.size(); from += SPACES_PER_REQUEST) {
            list(Map.of("ids", String.join(",", ids.subList(from, Math.min(ids.size(), from + SPACES_PER_REQUEST)))),
                    mapper, found);
        }
    }

    private void list(Map<String, String> filter, ConfluenceMapper mapper, Map<String, Space> found)
            throws IOException, InterruptedException {
        Map<String, String> query = new TreeMap<>(filter);
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("description-format", "view");
        String url = "/api/v2/spaces";
        CursorGuard guard = new CursorGuard("GET /spaces");
        while (url != null) {
            ResultPage page = client.getPage(url, query);
            for (JsonNode node : page.body().path("results")) {
                Space space = mapper.toSpace(node);
                found.putIfAbsent(space.getId(), space);
            }
            url = guard.check(page.nextUrl());
            query = Map.of();
        }
    }

    /**
     * The body representation a call reads.
     *
     * @param format the format the call's options name
     * @param ofConnection the connection's representation
     * @return the API's name of the representation
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for a format a pass cannot read
     */
    static String bodyFormat(BodyFormat format, String ofConnection) {
        return switch (format) {
            case BODY_FORMAT_UNSPECIFIED -> ofConnection;
            case BODY_FORMAT_STORAGE_XHTML, BODY_FORMAT_ATLAS_DOC_FORMAT -> ConfluenceRoutes.representation(format);
            default -> throw invalid("options.body_format must be STORAGE_XHTML or ATLAS_DOC_FORMAT");
        };
    }

    /** The space id a scope ref names; the ref must be a space of this connection. */
    private static String spaceId(EntityRef scope, String connectionId, String field) {
        if (!scope.getKind().equals(ConfluenceKinds.SPACE) || scope.getNativeId().isEmpty()
                || !scope.getConnectorId().equals(ConfluenceKinds.CONNECTOR_ID)
                || !scope.getConnectionId().equals(connectionId)) {
            throw invalid(field + " must name a space of this connection (connector "
                    + ConfluenceKinds.CONNECTOR_ID + ", kind " + ConfluenceKinds.SPACE + ")");
        }
        return scope.getNativeId();
    }

    /** Takes what the crawler emits and sends the platform's events. */
    private static final class PassSink implements ChangeSink {

        private final Object lock = new Object();
        private final String connectionId;
        private final Set<String> kinds;
        private final boolean security;
        private final boolean metadataOnly;
        private final boolean otherFormat;
        private final Consumer<ExtractEvent> out;
        private final BooleanSupplier cancelled;
        /** Entities sent, by space id ("" for no space) and kind. */
        private final Map<String, Map<String, Long>> counts = new HashMap<>();
        private final Map<String, Long> totals = new TreeMap<>();
        private final Map<String, String> spaceIds = new HashMap<>();
        private final Set<String> treeGaps = new HashSet<>();
        private final Set<String> dataGaps = new HashSet<>();
        private final Set<String> securityGaps = new HashSet<>();
        /** The spaces with a content item that could not be read. */
        private final Set<String> itemGaps = new HashSet<>();
        /** The items that could not be read, with whether another attempt soon would not change it. */
        private final Map<Unread.Item, Boolean> failures = new HashMap<>();
        /** The items earlier passes could not read. */
        private final Unread unread;
        /** When an item is read again that another attempt soon would not change. */
        private final Instant refusedUntil;
        private final ByteString selection;
        /** What the next pass compares the access of the items of a space with, by space id. */
        private final Map<String, ByteString> accessDigests = new HashMap<>();
        /** Whether each crawl emitted every group, and every member of each; false before the first crawl. */
        private boolean everyGroup;
        private boolean everyMember;
        private boolean groupsRead;
        private int errors;

        PassSink(ExtractRequest request, boolean otherFormat, Unread unread, Instant refusedUntil,
                ByteString selection, Map<String, SpaceSweep> sweeps, Consumer<ExtractEvent> out,
                BooleanSupplier cancelled) {
            this.connectionId = request.getConnection().getConnectionId();
            this.kinds = new LinkedHashSet<>(request.getKindsList());
            this.security = request.getIncludeSecurity();
            this.metadataOnly = request.getMetadataOnly();
            this.otherFormat = otherFormat;
            this.unread = unread;
            this.refusedUntil = refusedUntil;
            this.selection = selection;
            this.out = out;
            this.cancelled = cancelled;
            sweeps.forEach((spaceId, sweep) -> {
                counts.put(spaceId, new TreeMap<>(sweep.getEntityCountsMap()));
                if (sweep.getItemsIncomplete()) {
                    itemGaps.add(spaceId);
                }
                if (sweep.getTreeIncomplete()) {
                    treeGaps.add(spaceId);
                }
                if (sweep.getDatabaseDataIncomplete()) {
                    dataGaps.add(spaceId);
                }
                if (sweep.getSecurityIncomplete()) {
                    securityGaps.add(spaceId);
                }
            });
        }

        @Override
        public void progress(String spaceId, SpaceSweep sweep) {
            synchronized (lock) {
                out.accept(ExtractEvent.newBuilder().setScopeProgress(ScopeProgress.newBuilder()
                        .setScope(ConfluenceEntities.space(connectionId, spaceId))
                        .setCursor(SpaceCursors.encode(sweep.toBuilder()
                                .clearUnread().addAllUnread(SpaceCursors.unread(left(spaceId)))
                                .clearEntityCounts().putAllEntityCounts(counts.getOrDefault(spaceId, Map.of()))
                                .setItemsIncomplete(itemGaps.contains(spaceId))
                                .setTreeIncomplete(treeGaps.contains(spaceId))
                                .setDatabaseDataIncomplete(dataGaps.contains(spaceId))
                                .setSecurityIncomplete(securityGaps.contains(spaceId))
                                .setSelection(selection).build()))).build());
            }
        }

        @Override
        public void startedOver(String spaceId) {
            synchronized (lock) {
                counts.remove(spaceId);
                List.of(itemGaps, treeGaps, dataGaps, securityGaps).forEach(gaps -> gaps.remove(spaceId));
                failures.keySet().removeIf(item -> item.spaceId().equals(spaceId));
                unread.clear(spaceId);
            }
        }

        Map<String, Long> totals() {
            synchronized (lock) {
                return new TreeMap<>(totals);
            }
        }

        @Override
        public void emit(ConfluenceChange change) {
            emit(change, Origin.NONE);
        }

        @Override
        public void emit(ConfluenceChange change, Origin origin) {
            if (cancelled.getAsBoolean()) {
                throw Status.CANCELLED.withDescription("the caller cancelled").asRuntimeException();
            }
            ConfluenceEntity record = change.getEntity();
            String kind = ConfluenceEntities.kind(record);
            boolean delete = change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE;
            boolean space = kind.equals(ConfluenceKinds.SPACE);
            String spaceId = space ? record.getEntityId() : origin.spaceId();
            synchronized (lock) {
                if (space && !delete) {
                    spaceIds.put(record.getSpace().getKey(), spaceId);
                }
                if (record.getSecurityCompleteness()
                        == AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE) {
                    securityGaps.add(spaceId);
                }
            }
            Change.Builder sent = change(connectionId, change, origin, kinds, security, metadataOnly, otherFormat);
            if (sent == null) {
                return;
            }
            ExtractEvent event = ExtractEvent.newBuilder().setChange(sent).build();
            synchronized (lock) {
                if (!delete) {
                    String scope = ConfluenceKinds.scoped(kind) ? spaceId : "";
                    counts.computeIfAbsent(scope, id -> new TreeMap<>()).merge(kind, 1L, Long::sum);
                    totals.merge(kind, 1L, Long::sum);
                }
                out.accept(event);
            }
        }

        @Override
        public boolean failed(Origin origin, String kind, String id, Exception cause) {
            if (cancelled.getAsBoolean()) {
                throw Status.CANCELLED.withDescription("the caller cancelled").asRuntimeException();
            }
            com.google.rpc.Status status = StatusProto.fromThrowable(ConnectorErrors.of(cause));
            boolean refused = cause instanceof ConfluenceApiException api && api.scopeRefused()
                    || QueuedEvents.permanent(cause);
            synchronized (lock) {
                // A tree item holds no comments, attachments, labels or properties: only the tree is not whole.
                (ContentCrawl.TREE_KINDS.contains(kind) ? treeGaps : itemGaps).add(origin.spaceId());
                failures.merge(new Unread.Item(origin.spaceId(), kind, id), refused, Boolean::logicalAnd);
                if (sends(kind)) {
                    errors++;
                    out.accept(ExtractEvent.newBuilder().setEntityError(EntityError.newBuilder()
                            .setRef(ConfluenceEntities.item(connectionId, kind, id))
                            .setStatus(status)).build());
                }
            }
            return true;
        }

        /**
         * The cursor of a space the pass has read: the time its next pass reads from, and the items
         * left for later or not read now. An item left for later that failed again keeps its time.
         */
        private String cursor(String spaceId, String resume) {
            return SpaceCursors.encode(MapperSupport.timestamp(resume), left(spaceId),
                    accessDigests.getOrDefault(spaceId, ByteString.EMPTY));
        }

        @Override
        public void accessRead(String spaceId, ByteString digests) {
            synchronized (lock) {
                accessDigests.put(spaceId, digests);
            }
        }

        /** The items of a space that a later pass reads again, each with the time from which it does. */
        private Map<Unread.Item, Instant> left(String spaceId) {
            Map<Unread.Item, Instant> again = unread.left(spaceId);
            failures.forEach((item, refused) -> {
                if (item.spaceId().equals(spaceId)) {
                    again.merge(item, refused ? refusedUntil : Instant.MIN,
                            (before, now) -> before.isBefore(now) ? before : now);
                }
            });
            return again;
        }

        @Override
        public void groupsRead(boolean groups, boolean members) {
            synchronized (lock) {
                everyGroup = groups && (everyGroup || !groupsRead);
                everyMember = members && (everyMember || !groupsRead);
                groupsRead = true;
            }
        }

        /** Whether the pass sends a kind. */
        boolean sends(String kind) {
            return kinds.isEmpty() || kinds.contains(kind);
        }

        /** The ids of the spaces emitted. */
        Set<String> sentSpaces() {
            synchronized (lock) {
                return Set.copyOf(spaceIds.values());
            }
        }

        /** The entity errors sent. */
        int errors() {
            synchronized (lock) {
                return errors;
            }
        }

        @Override
        public void skipped(Origin origin, Gap gap) {
            synchronized (lock) {
                (gap == Gap.TREE ? treeGaps : dataGaps).add(origin.spaceId());
            }
        }

        /** A full sweep of one space ended. */
        @Override
        public void snapshot(ConfluenceSnapshot snapshot) {
            synchronized (lock) {
                String spaceId = spaceIds.get(snapshot.getSpaceKey());
                if (spaceId == null) {
                    throw new IllegalStateException("the sweep of space " + snapshot.getSpaceKey()
                            + " ended before the space was emitted");
                }
                // Past a content item that could not be read, only the items and the space's properties are whole.
                List<String> listed = new ArrayList<>(itemGaps.contains(spaceId) ? SWEPT_ITEMS : SWEPT);
                if (!treeGaps.contains(spaceId) && !itemGaps.contains(spaceId)) {
                    listed.addAll(SWEPT_TREE);
                    if (!dataGaps.contains(spaceId)) {
                        listed.addAll(SWEPT_DATABASE_DATA);
                    }
                    if (security && !securityGaps.contains(spaceId)) {
                        listed.addAll(SWEPT_SECURITY);
                    }
                }
                if (!kinds.isEmpty()) {
                    listed.retainAll(kinds);
                }
                out.accept(ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                        .setScope(ConfluenceEntities.space(connectionId, spaceId))
                        .setSnapshotId(snapshot.getSnapshotId())
                        .putAllEntityCounts(counts.getOrDefault(spaceId, Map.of()))
                        .setStartedAt(snapshot.getStartedAt())
                        .setCompletedAt(snapshot.getCompletedAt())
                        .setCursor(cursor(spaceId, snapshot.getCursor()))
                        .addAllEnumeratedKinds(listed)).build());
            }
        }

        /** The marker of a space read from its cursor, with nothing to reconcile. */
        @Override
        public void spaceRead(String spaceId, String cursor, Instant started, Instant completed) {
            synchronized (lock) {
                out.accept(ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                        .setScope(ConfluenceEntities.space(connectionId, spaceId))
                        .setSnapshotId(UUID.randomUUID().toString())
                        .putAllEntityCounts(counts.getOrDefault(spaceId, Map.of()))
                        .setStartedAt(timestamp(started))
                        .setCompletedAt(timestamp(completed))
                        .setCursor(cursor(spaceId, cursor))).build());
            }
        }

        /**
         * The marker of what belongs to no space.
         *
         * @param everySpace whether the pass sent every space
         * @param everyPermission whether the pass read the permissions of every space, which name the
         *        groups the directory does not list
         */
        void completeConnection(Instant started, Instant now, boolean everySpace, boolean everyPermission) {
            synchronized (lock) {
                ScopeCompleted.Builder marker = ScopeCompleted.newBuilder()
                        .setSnapshotId(UUID.randomUUID().toString())
                        .putAllEntityCounts(counts.getOrDefault("", Map.of()))
                        .setStartedAt(timestamp(started))
                        .setCompletedAt(timestamp(now));
                if (everySpace) {
                    marker.addEnumeratedKinds(ConfluenceKinds.SPACE);
                }
                if (everyPermission && everyGroup && sends("group")) {
                    marker.addEnumeratedKinds("group");
                }
                if (everyPermission && everyMember && sends("group_member")) {
                    marker.addEnumeratedKinds("group_member");
                }
                out.accept(ExtractEvent.newBuilder().setScopeCompleted(marker).build());
            }
        }

        private static ChangeSource source(ai.pipestream.confluence.v1.ChangeSource source) {
            return switch (source) {
                case CHANGE_SOURCE_CRAWL -> ChangeSource.CHANGE_SOURCE_CRAWL;
                case CHANGE_SOURCE_CQL_INCREMENTAL -> ChangeSource.CHANGE_SOURCE_INCREMENTAL;
                case CHANGE_SOURCE_WEBHOOK -> ChangeSource.CHANGE_SOURCE_EVENT;
                default -> ChangeSource.CHANGE_SOURCE_UNSPECIFIED;
            };
        }
    }
}
