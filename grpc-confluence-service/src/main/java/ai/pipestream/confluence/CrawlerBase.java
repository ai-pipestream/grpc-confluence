package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.RestrictionState;
import ai.pipestream.sync.v1.AclCompleteness;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static ai.pipestream.confluence.ProtoTime.timestamp;

/**
 * The state a crawl shares across its steps, and the reads, emits and fan-out every step uses.
 */
abstract class CrawlerBase {

    /** What every step of one crawler shares. */
    record Shared(ConfluenceConnectorConfig config, ConfluenceClient client, ConfluenceMapper mapper,
            ChangeSink sink, InstantSource clock, Semaphore workers, PassState passState) {

        /**
         * The shared state of a crawler that walks at most {@code crawlWorkers} pages and blog
         * posts at a time.
         */
        static Shared of(ConfluenceConnectorConfig config, ConfluenceClient client, ChangeSink sink,
                InstantSource clock, int crawlWorkers) {
            Objects.requireNonNull(config, "config");
            Objects.requireNonNull(client, "client");
            ConfluenceMapper mapper = new ConfluenceMapper(config.baseUrl());
            Objects.requireNonNull(sink, "sink");
            Objects.requireNonNull(clock, "clock");
            if (crawlWorkers < 1) {
                throw new IllegalArgumentException("crawlWorkers must be at least 1");
            }
            return new Shared(config, client, mapper, sink, clock, new Semaphore(crawlWorkers),
                    new PassState());
        }
    }

    /** What a crawler's passes keep between them. */
    static final class PassState {
        /** Group ids named by a permission this run. */
        final Set<String> groupIds = ConcurrentHashMap.newKeySet();
        /** Account ids named by a permission this run. */
        final Set<String> accountIds = ConcurrentHashMap.newKeySet();
        /** The pages and blog posts crawled in full (comments and attachments included) this run. */
        final Set<String> fullyCrawled = ConcurrentHashMap.newKeySet();
        /** The security reads of each owner this run, by {@code <segment>/<id>}. */
        final Map<String, CompletableFuture<OwnerRead>> ownerReads = new ConcurrentHashMap<>();
        /** What the stream this crawler serves knows to exist; {@code null} = no deletes by absence. */
        volatile ContentInventory inventory;
        /** The listings of the running pass for {@link #inventory}; {@code null} without one. */
        volatile ContentInventory.Pass pass;
        /** Whether passes read permissions and restrictions. */
        volatile boolean security = true;
    }

    final ConfluenceConnectorConfig config;
    final ConfluenceClient client;
    final ConfluenceMapper mapper;
    final ChangeSink sink;
    final InstantSource clock;
    /** One permit per page or blog post being walked. */
    final Semaphore workers;
    final PassState passState;
    final Set<String> groupIds;
    final Set<String> accountIds;
    final Set<String> fullyCrawled;
    final Map<String, CompletableFuture<OwnerRead>> ownerReads;

    CrawlerBase(Shared shared) {
        this.config = shared.config();
        this.client = shared.client();
        this.mapper = shared.mapper();
        this.sink = shared.sink();
        this.clock = shared.clock();
        this.workers = shared.workers();
        this.passState = shared.passState();
        this.groupIds = passState.groupIds;
        this.accountIds = passState.accountIds;
        this.fullyCrawled = passState.fullyCrawled;
        this.ownerReads = passState.ownerReads;
    }

    static final System.Logger LOG = System.getLogger(ConfluenceCrawler.class.getName());

    /** Where the records the running step emits sit; unbound outside a space. */
    static final ScopedValue<ChangeSink.Origin> ORIGIN = ScopedValue.newInstance();

    /** The restriction state and direct permissions of one owner, and whether both were read in full. */
    record OwnerRead(RestrictionState state, List<ContentPermission> permissions, boolean complete) {
    }

    /** Whether a page listing entry is a live doc ({@code subtype} live). */
    static boolean live(JsonNode node) {
        return "live".equals(node.path("subtype").asString(""));
    }

    /**
     * Starts collecting this pass's listings when an inventory is set and
     * finds deletes by absence, after tying the inventory to this crawl's
     * site, account and space allowlist.
     */
    void startPass() {
        ContentInventory known = passState.inventory;
        passState.pass = null;
        if (known == null || !known.settings().enabled()) {
            return;
        }
        if (known.overLimit()) {
            LOG.log(System.Logger.Level.ERROR, "deletes by absence are off for this change feed: it "
                    + "tracked more than {0}={1} ids. No delete by absence is sent; raise the limit "
                    + "and restart the server, or set {2}=off, and run a full Sync to reconcile the "
                    + "ledger and the outputs", ContentInventory.ENV_MAX_IDS,
                    String.valueOf(known.settings().maxIds()), ContentInventory.ENV_ENABLED);
            return;
        }
        if (known.pinScope(config.baseUrl() + "|" + config.email() + "|"
                + String.join(",", new TreeSet<>(config.spaces())))) {
            LOG.log(System.Logger.Level.WARNING, "deletes by absence start again: the connection''s "
                    + "site, account or space allowlist changed. Content only the old scope "
                    + "covered gets no delete from this feed; run a full Sync to reconcile the "
                    + "ledger and the outputs");
        }
        passState.pass = known.begin();
    }

    /** Gives {@code what} the running pass's listings, when an inventory is set. */
    void observe(Consumer<ContentInventory.Pass> what) {
        ContentInventory.Pass running = passState.pass;
        if (running != null) {
            what.accept(running);
        }
    }

    /** The walk of one page or blog post. */
    @FunctionalInterface
    interface ContentWalk {
        void run() throws IOException, InterruptedException;
    }

    /**
     * Starts {@code walk} on {@code executor} once a crawl worker is free,
     * waiting for one on the calling thread. The first failure of a walk is
     * kept in {@code failure}.
     */
    void submitWorker(ExecutorService executor, AtomicReference<Throwable> failure,
            ContentWalk walk) throws InterruptedException {
        workers.acquire();
        try {
            executor.submit(() -> {
                try {
                    walk.run();
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                } finally {
                    workers.release();
                }
            });
        } catch (RuntimeException | Error e) {
            workers.release();
            throw e;
        }
    }

    /**
     * Runs the read of one content item. A failure that belongs to the
     * item alone (an answer of Confluence other than 401 and 429, or a
     * response the connector cannot read) ends the walk and is handed to the
     * sink; the pass goes on when the sink takes it.
     *
     * @param spaceId the space the item is in
     * @param kind the item's platform kind
     * @param id the item's id
     * @param walk the read
     * @throws IOException when the walk failed and the sink did not take it
     * @throws InterruptedException when the calling thread is interrupted
     */
    void walkItem(String spaceId, String kind, String id, ContentWalk walk)
            throws IOException, InterruptedException {
        try {
            walk.run();
        } catch (ConfluenceApiException | MalformedResponseException e) {
            boolean ofItem = !(e instanceof ConfluenceApiException api) || api.status() != 401 && api.status() != 429;
            if (!ofItem || id.isEmpty() || !sink.failed(ChangeSink.Origin.ofSpace(spaceId), kind, id, e)) {
                throw e;
            }
            LOG.log(System.Logger.Level.WARNING, "{0} {1} could not be read and the pass goes on without it: {2}",
                    kind, id, e.getMessage());
        }
    }

    /** The content kind of a restrictable type as the API names it; null for others (Smart Links). */
    static ContentType contentType(String apiType) {
        return ContentKind.ofWire(apiType).filter(ContentKind::restrictable).map(ContentKind::type).orElse(null);
    }

    /** The v2 route segment of a restrictable kind. */
    static String segmentOf(ContentType type) {
        return ContentKind.of(type).filter(ContentKind::restrictable).map(ContentKind::segment)
                .orElseThrow(() -> new IllegalArgumentException("no owner route for " + type));
    }

    /** An enum name's wire-ish form for an entity id: prefix stripped, lower-cased. */
    static String wire(String enumName, String prefix) {
        String bare = enumName.startsWith(prefix) ? enumName.substring(prefix.length()) : enumName;
        return bare.toLowerCase(Locale.ROOT);
    }

    /** A 4xx other than 429: the tenant does not serve the route (or this item) to us. */
    static boolean unserved(ConfluenceApiException e) {
        return e.status() >= 400 && e.status() < 500 && e.status() != 429;
    }

    static AclCompleteness completeness(boolean complete) {
        return complete ? AclCompleteness.ACL_COMPLETENESS_COMPLETE
                : AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE;
    }

    /**
     * A security read: what was read, and whether it is all of it.
     *
     * @param value the entries (or body) read; possibly partial
     * @param complete false when a 4xx other than 404 cut the read short
     */
    record SecurityRead<T>(T value, boolean complete) {
    }

    /**
     * Walks a paged security list. A 404 on the first page means the
     * tenant does not serve the route: empty and complete. Any other 4xx
     * (on any page, or a 404 after the first) keeps what was read and
     * marks it incomplete, logged at WARN; 429 and 5xx still fail the crawl.
     */
    SecurityRead<List<JsonNode>> listSecurity(String path, Map<String, String> query,
            String what) throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        String url = path;
        Map<String, String> params = query;
        CursorGuard guard = new CursorGuard(path);
        boolean first = true;
        while (url != null) {
            ResultPage page;
            try {
                page = client.getPage(url, params);
            } catch (ConfluenceApiException e) {
                if (!unserved(e)) {
                    throw e;
                }
                if (first && e.status() == 404) {
                    LOG.log(System.Logger.Level.INFO, "{0} not served at {1}: HTTP 404", what, path);
                    return new SecurityRead<>(results, true);
                }
                LOG.log(System.Logger.Level.WARNING,
                        "{0} at {1} unavailable after {2} entries: HTTP {3}; marking the owner's "
                                + "security data UNAVAILABLE", what, path, results.size(), e.status());
                return new SecurityRead<>(results, false);
            }
            page.body().path("results").forEach(results::add);
            url = guard.check(page.nextUrl());
            params = Map.of();
            first = false;
        }
        return new SecurityRead<>(results, true);
    }

    /** One security GET: 404 = not served (complete, no value); other 4xx = UNAVAILABLE (WARN). */
    SecurityRead<JsonNode> getSecurity(String path, String what)
            throws IOException, InterruptedException {
        return getSecurity(path, Map.of(), what);
    }

    /** {@link #getSecurity(String, String)} with a query. */
    SecurityRead<JsonNode> getSecurity(String path, Map<String, String> query, String what)
            throws IOException, InterruptedException {
        try {
            return new SecurityRead<>(client.get(path, query), true);
        } catch (ConfluenceApiException e) {
            if (!unserved(e)) {
                throw e;
            }
            if (e.status() == 404) {
                LOG.log(System.Logger.Level.INFO, "{0} not served at {1}: HTTP 404", what, path);
                return new SecurityRead<>(null, true);
            }
            LOG.log(System.Logger.Level.WARNING, "{0} at {1} unavailable: HTTP {2}; marking the "
                    + "owner's security data UNAVAILABLE", what, path, e.status());
            return new SecurityRead<>(null, false);
        }
    }

    /**
     * Walks a paged list of the tree and database routes. A 404 on the first
     * page means there is nothing to read: the tenant does not serve the
     * route, or the owner is not visible to us; empty, logged at INFO. Any
     * other failure, and a 404 after the first page, fails the crawl: what
     * hangs below {@code path} could not be read, and a pass that ended OK
     * without it would be taken for the whole of the space. {@code notServed}
     * runs on that first-page 404.
     */
    List<JsonNode> listAllOptional(String path, Map<String, String> query, String what,
            Runnable notServed) throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        String url = path;
        Map<String, String> params = query;
        CursorGuard guard = new CursorGuard(path);
        boolean first = true;
        while (url != null) {
            ResultPage page;
            try {
                page = client.getPage(url, params);
            } catch (ConfluenceApiException e) {
                if (first && e.status() == 404) {
                    LOG.log(System.Logger.Level.INFO, "{0} not served at {1}: HTTP 404", what, path);
                    notServed.run();
                    return List.of();
                }
                throw e.reading(what, path);
            }
            page.body().path("results").forEach(results::add);
            url = guard.check(page.nextUrl());
            params = Map.of();
            first = false;
        }
        return results;
    }

    /**
     * One GET of a tree node, or {@code null} (logged at INFO) on a 404: the
     * node went away, or is not visible to us, after its parent listed it.
     * Any other failure fails the crawl, as in {@link #listAllOptional}.
     */
    JsonNode getOptional(String path, String what) throws IOException, InterruptedException {
        try {
            return client.get(path);
        } catch (ConfluenceApiException e) {
            if (e.status() == 404) {
                LOG.log(System.Logger.Level.INFO, "{0} not served at {1}: HTTP 404", what, path);
                return null;
            }
            throw e.reading(what, path);
        }
    }

    Map<String, String> spacesQuery() {
        Map<String, String> query = new TreeMap<>();
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("description-format", "view");
        if (config.hasSpaceAllowlist()) {
            query.put("keys", String.join(",", config.spaces()));
        }
        return query;
    }

    /** Every resolution status of an inline comment, as the v2 listings name them. */
    static final String INLINE_RESOLUTIONS = "resolved,open,dangling,reopened";

    /**
     * The footer or inline comments of one page or blog post: each root
     * comment, inline ones with every resolution status, followed by the
     * replies under it, depth first. A reply listing that answers 404 holds
     * nothing: its comment went away after it was listed.
     *
     * @param contentPath the v2 path of the page or blog post
     * @param footer true for the footer comments, false for the inline ones
     * @param query the query of each listing, without a resolution status
     */
    List<JsonNode> listComments(String contentPath, boolean footer, Map<String, String> query)
            throws IOException, InterruptedException {
        Map<String, String> roots = new TreeMap<>(query);
        if (!footer) {
            roots.put("resolution-status", INLINE_RESOLUTIONS);
        }
        String rootPath = contentPath + (footer ? "/footer-comments" : "/inline-comments");
        String replies = footer ? "/api/v2/footer-comments/" : "/api/v2/inline-comments/";
        List<JsonNode> comments = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (JsonNode root : listAll(rootPath, roots)) {
            addWithReplies(root, rootPath, replies, query, seen, comments);
        }
        return comments;
    }

    /** Adds {@code comment} and, depth first, the replies under it. */
    private void addWithReplies(JsonNode comment, String listedAt, String replies, Map<String, String> query,
            Set<String> seen, List<JsonNode> comments) throws IOException, InterruptedException {
        String id = comment.path("id").asString("");
        if (id.isEmpty()) {
            throw MalformedResponseException.missing(listedAt, "id", comment);
        }
        if (!seen.add(id)) {
            return;
        }
        comments.add(comment);
        String path = replies + id + "/children";
        List<JsonNode> children;
        try {
            children = listAll(path, query);
        } catch (ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
            LOG.log(System.Logger.Level.INFO, "{0} answered 404: the comment went away after it was listed",
                    path);
            return;
        }
        for (JsonNode child : children) {
            addWithReplies(child, path, replies, query, seen, comments);
        }
    }

    /** Walks a cursor-paginated list endpoint to exhaustion, following _links.next. */
    List<JsonNode> listAll(String path, Map<String, String> query)
            throws IOException, InterruptedException {
        return listAll(path, query, new CursorGuard(path));
    }

    List<JsonNode> listAll(String path, Map<String, String> query, CursorGuard guard)
            throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        String url = path;
        Map<String, String> params = query;
        while (url != null) {
            ResultPage page = client.getPage(url, params);
            page.body().path("results").forEach(results::add);
            url = guard.check(page.nextUrl());
            params = Map.of();
        }
        return results;
    }

    /** A step of a pass. */
    interface Step {
        void run() throws IOException, InterruptedException;
    }

    /** A step of a pass that answers with a value. */
    interface Read<T> {
        T run() throws IOException, InterruptedException;
    }

    /** Runs {@code step} with {@code origin} as where its records sit. */
    static void within(ChangeSink.Origin origin, Step step) throws IOException, InterruptedException {
        readWithin(origin, () -> {
            step.run();
            return null;
        });
    }

    /** Runs {@code read} with {@code origin} as where its records sit and returns its answer. */
    static <T> T readWithin(ChangeSink.Origin origin, Read<T> read)
            throws IOException, InterruptedException {
        try {
            return ScopedValue.where(ORIGIN, origin).call(read::run);
        } catch (IOException | InterruptedException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static ChangeSink.Origin origin() {
        return ORIGIN.isBound() ? ORIGIN.get() : ChangeSink.Origin.NONE;
    }

    void emit(ConfluenceEntity entity, ChangeSource source, String cursor) {
        emit(entity, source, cursor, null);
    }

    /** Emits an upsert; {@code modified} (may be null) becomes its {@code modified_at}. */
    void emit(ConfluenceEntity entity, ChangeSource source, String cursor,
            Timestamp modified) {
        ConfluenceChange.Builder change = ConfluenceChange.newBuilder()
                .setChangeId(UUID.randomUUID().toString())
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setEntity(entity)
                .setCursor(cursor)
                .setSource(source)
                .setOccurredAt(timestamp(Instant.now()));
        if (modified != null) {
            change.setModifiedAt(modified);
        }
        ConfluenceChange built = change.build();
        ConfluenceValidator.create().requireValid(built);
        sink.emit(built, origin());
    }

    /** Emits a delete of the entity {@code identity} names, with its {@code modified_at}. */
    void emitDelete(ConfluenceEntity.Builder identity, ChangeSource source, String cursor,
            Timestamp modified) {
        ConfluenceChange change = ConfluenceChange.newBuilder()
                .setChangeId(UUID.randomUUID().toString())
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(identity)
                .setCursor(cursor)
                .setSource(source)
                .setOccurredAt(timestamp(Instant.now()))
                .setModifiedAt(modified)
                .build();
        ConfluenceValidator.create().requireValid(change);
        sink.emit(change);
    }

    static ConfluenceEntity.Builder entity(String entityId) {
        return ConfluenceEntity.newBuilder()
                .setEntityId(entityId)
                .setIngestedAt(timestamp(Instant.now()));
    }

    static void count(Map<String, Long> counts, String kind) {
        counts.merge(kind, 1L, Long::sum);
    }

    static Map<String, Long> sortedCounts(Map<String, Long> counts) {
        return new TreeMap<>(counts);
    }

    /** Timestamp comparison, seconds first (protobuf-java only, no Timestamps util). */
    static int compare(Timestamp a, Timestamp b) {
        int bySeconds = Long.compare(a.getSeconds(), b.getSeconds());
        return bySeconds != 0 ? bySeconds : Integer.compare(a.getNanos(), b.getNanos());
    }

    static String rfc3339(Timestamp timestamp) {
        if (timestamp == null) {
            return "";
        }
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos()).toString();
    }

    static void awaitTermination(ExecutorService executor) throws InterruptedException {
        while (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
            // keep waiting; virtual-thread tasks are short-lived HTTP reads
        }
    }

    static void rethrow(Throwable t) throws IOException, InterruptedException {
        if (t instanceof IOException e) {
            throw e;
        }
        if (t instanceof UncheckedIOException e) {
            throw e.getCause();
        }
        if (t instanceof InterruptedException e) {
            throw e;
        }
        if (t instanceof RuntimeException e) {
            throw e;
        }
        throw new IOException("crawl task failed", t);
    }
}
