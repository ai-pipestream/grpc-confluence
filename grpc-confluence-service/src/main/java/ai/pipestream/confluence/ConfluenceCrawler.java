package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ContentAccessChain;
import ai.pipestream.confluence.v1.ContentAccessOwner;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentPermissionPrincipalType;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.DatabaseEntry;
import ai.pipestream.confluence.v1.DatabaseField;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.Group;
import ai.pipestream.confluence.v1.GroupMember;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PrincipalType;
import ai.pipestream.confluence.v1.RestrictionState;
import ai.pipestream.sync.v1.AclCompleteness;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceAccess;
import ai.pipestream.confluence.v1.SpacePermissionAssignment;
import ai.pipestream.confluence.v1.SpacePermissionPrincipalType;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.v1.SpaceRoleAssignment;
import ai.pipestream.confluence.v1.User;
import ai.pipestream.confluence.ConfluenceClient.CursorGuard;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * The crawl orchestration: enumerate spaces (or the configured allowlist),
 * then per space sweep pages and blog posts - bodies in the configured
 * format - plus each item's footer and inline comments, attachments
 * (metadata; bytes come from {@link ConfluenceClient#openAttachmentStream}
 * on demand), labels, and properties. Every entity leaves as a
 * {@code ConfluenceChange{UPSERT}} and each completed space leaves one
 * {@code ConfluenceSnapshot} with per-kind counts and the resume cursor.
 *
 * <p>Full crawls emit {@code source=CRAWL} with the run id as the change
 * cursor. {@link #crawlIncremental(String)} lists pages and blog posts with
 * {@code sort=-modified-date} (a v2 list-endpoint parameter per the spec's
 * PageSortOrder/BlogPostSortOrder), walks newest-first, stops at the stored
 * cursor timestamp, and emits {@code source=CQL_INCREMENTAL}. Comments and
 * attachments do not change the version of the page or blog post they are
 * on, so with the CQL step ({@link #crawlIncremental(String, boolean)}) the
 * pass then runs a CQL search ({@link CqlChanges}) for the
 * comments and attachments modified since the cursor and re-reads each one
 * whose page or blog post the walk did not crawl in full. A label add or
 * removal changes no version and no {@code lastmodified}, so neither CQL
 * nor the walk sees it: labels reach the change feed through the Forge
 * {@code avi:confluence:added:label} and {@code removed:label} events.</p>
 *
 * <p>The resume cursor of a pass is the time the pass began, less
 * {@link #CURSOR_OVERLAP}, read before the first list call. It is never
 * taken from the modification times the pass saw: a pass runs for a long
 * time, and an edit made to an item after the pass listed it is older than
 * a later edit the pass did see, so a cursor at the newest time seen would
 * put that edit behind it for good. The next pass therefore emits again
 * whatever changed inside the overlap; consumers already treat every change
 * as an upsert.</p>
 *
 * <p>Security-trimming data rides along: per space its permission
 * assignments and (role-based-access tenants) role assignments, per page,
 * blog post, whiteboard, database and folder its restriction state and
 * direct content permissions. The non-page content of the tree
 * (whiteboards, databases, folders, Smart Links) is discovered through
 * the direct children of each crawled page, recursively through the
 * non-page nodes, and every crawled database also emits its field
 * definitions and entries. These sub-entities have no id of their own,
 * so their {@code entity_id} is composed from the owner and the item's
 * identity, for example {@code page:123/permission/read/user/abc}. Each
 * owner also gets its owner chain ({@code page:123/access}: the item, then
 * its restrictable ancestors, nearest first, each with its restriction
 * state and direct permissions, read once per run), each space its grants
 * in one record ({@code space:<id>/access}), and every group of the site's
 * group directory and every group a permission names is emitted with its
 * members ({@code group:<id>/member/<account id>}), and every named user with
 * what the API shows of them, email included.</p>
 *
 * <p>Security data fails closed: each owner is emitted with a
 * {@link AclCompleteness} on its envelope, and every security read
 * also emits the owner's {@code restriction-state} record carrying the
 * same marker. A security route answering 404 is not served (complete,
 * nothing to emit); any other 4xx, on the first page or a later one,
 * marks the owner UNAVAILABLE (logged at WARN) and keeps what was read.
 * Non-security routes a tenant does not serve (direct children, the
 * experimental database routes) are logged at WARN and skipped.</p>
 *
 * <p>Work fans out on virtual threads, at most {@code crawlWorkers} pages
 * and blog posts at a time ({@link ConfluenceLimits}); the sink must be
 * thread-safe. Each space sweep logs the request budget it used.</p>
 */
public final class ConfluenceCrawler {

    private static final System.Logger LOG = System.getLogger(ConfluenceCrawler.class.getName());

    /**
     * How far before the start of a pass its resume cursor is set. It covers
     * the difference between this host's clock and Confluence's, and an edit
     * that a list call does not show yet although its timestamp has passed.
     */
    public static final Duration CURSOR_OVERLAP = Duration.ofMinutes(5);

    /** Every resolution status of an inline comment, as the v2 listings name them. */
    private static final String INLINE_RESOLUTIONS = "resolved,open,dangling,reopened";

    /** The most ancestors one {@code ancestors} read returns. */
    private static final int ANCESTORS_LIMIT = 250;

    /** Where the records the running step emits sit; unbound outside a space. */
    private static final ScopedValue<ChangeSink.Origin> ORIGIN = ScopedValue.newInstance();

    private final ConfluenceConnectorConfig config;
    private final ConfluenceClient client;
    private final ConfluenceMapper mapper;
    private final ChangeSink sink;
    private final InstantSource clock;
    /** One permit per page or blog post being walked. */
    private final Semaphore workers;
    /** Group ids named by a permission this run. */
    private final Set<String> groupIds = ConcurrentHashMap.newKeySet();
    /** Account ids named by a permission this run. */
    private final Set<String> accountIds = ConcurrentHashMap.newKeySet();
    /** The pages and blog posts crawled in full (comments and attachments included) this run. */
    private final Set<String> fullyCrawled = ConcurrentHashMap.newKeySet();
    /** The security reads of each owner this run, by {@code <segment>/<id>}. */
    private final Map<String, CompletableFuture<OwnerRead>> ownerReads = new ConcurrentHashMap<>();
    /** What the stream this crawler serves knows to exist; {@code null} = no deletes by absence. */
    private volatile ContentInventory inventory;
    /** The listings of the running pass for {@link #inventory}; {@code null} without one. */
    private volatile ContentInventory.Pass pass;
    /** Whether passes read permissions and restrictions. */
    private volatile boolean security = true;

    /** The restriction state and direct permissions of one owner, and whether both were read in full. */
    private record OwnerRead(RestrictionState state, List<ContentPermission> permissions, boolean complete) {
    }

    /**
     * Creates a crawler that maps REST entities and emits them to {@code sink},
     * with the crawl worker limit the process environment sets
     * ({@link ConfluenceLimits#fromEnvironment}).
     *
     * @param config crawl scope and credentials
     * @param client the authorized REST client
     * @param sink where changes and snapshots go
     */
    public ConfluenceCrawler(ConfluenceConnectorConfig config, ConfluenceClient client,
            ChangeSink sink) {
        this(config, client, sink,
                ConfluenceLimits.fromEnvironment(System.getenv()).crawlWorkers());
    }

    /**
     * Creates a crawler that walks at most {@code crawlWorkers} pages and
     * blog posts at a time.
     *
     * @param config crawl scope and credentials
     * @param client the authorized REST client
     * @param sink where changes and snapshots go
     * @param crawlWorkers the most content items walked at a time; at least 1
     */
    public ConfluenceCrawler(ConfluenceConnectorConfig config, ConfluenceClient client,
            ChangeSink sink, int crawlWorkers) {
        this(config, client, sink, InstantSource.system(), crawlWorkers);
    }

    /**
     * Creates a crawler that reads the start of each pass from {@code clock},
     * with the default crawl worker limit.
     *
     * @param config crawl scope and credentials
     * @param client the authorized REST client
     * @param sink where changes and snapshots go
     * @param clock the time source for resume cursors
     */
    ConfluenceCrawler(ConfluenceConnectorConfig config, ConfluenceClient client,
            ChangeSink sink, InstantSource clock) {
        this(config, client, sink, clock, ConfluenceLimits.DEFAULT_CRAWL_WORKERS);
    }

    /**
     * Creates a crawler with an explicit clock and crawl worker limit.
     *
     * @param config crawl scope and credentials
     * @param client the authorized REST client
     * @param sink where changes and snapshots go
     * @param clock the time source for resume cursors
     * @param crawlWorkers the most content items walked at a time; at least 1
     */
    ConfluenceCrawler(ConfluenceConnectorConfig config, ConfluenceClient client,
            ChangeSink sink, InstantSource clock, int crawlWorkers) {
        this.config = Objects.requireNonNull(config, "config");
        this.client = Objects.requireNonNull(client, "client");
        this.mapper = new ConfluenceMapper(config.baseUrl());
        this.sink = Objects.requireNonNull(sink, "sink");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (crawlWorkers < 1) {
            throw new IllegalArgumentException("crawlWorkers must be at least 1");
        }
        this.workers = new Semaphore(crawlWorkers);
    }

    /**
     * Makes every later pass find deletes by absence against {@code inventory}:
     * once a pass has listed everything it covers, it lists the comments and
     * attachments of the pages and blog posts in the inventory's window,
     * then emits a delete for each item {@link ContentInventory#reconcile}
     * finds gone, before the principals.
     *
     * @param inventory what the change stream knows to exist
     */
    void reconcileWith(ContentInventory inventory) {
        this.inventory = Objects.requireNonNull(inventory, "inventory");
    }

    /**
     * Makes every later pass read no permission, restriction or ancestor
     * route and emit no security record; content records then carry no
     * security completeness. Groups, members and users are still read.
     */
    void withoutSecurity() {
        this.security = false;
    }

    /**
     * The resume cursor of a pass that begins now. Call it before the pass
     * lists anything.
     */
    private Timestamp passCursor() {
        return timestamp(clock.instant().minus(CURSOR_OVERLAP).truncatedTo(ChronoUnit.MILLIS));
    }

    /**
     * A full crawl of every space the credentials can see, or of the
     * configured space-key allowlist.
     *
     * @return the resume cursor for {@link #crawlIncremental(String)}: the
     *         time this crawl began less {@link #CURSOR_OVERLAP}, as RFC3339,
     *         which is also the cursor on every snapshot of the crawl; empty
     *         when no space was swept, so that the next pass is a full crawl
     *         again
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public String crawl() throws IOException, InterruptedException {
        Timestamp resume = passCursor();
        boolean swept = false;
        String runId = UUID.randomUUID().toString();
        groupIds.clear();
        accountIds.clear();
        ownerReads.clear();
        fullyCrawled.clear();
        startPass();
        List<Space> spaces = spacesInScope();
        observe(p -> p.spaces(spaces));
        for (Space space : spaces) {
            crawlSpace(space, runId, ChangeSource.CHANGE_SOURCE_CRAWL, null, runId, resume);
            swept = true;
        }
        listWindow();
        crawlPrincipals(ChangeSource.CHANGE_SOURCE_CRAWL, runId);
        reconcile(ChangeSource.CHANGE_SOURCE_CRAWL, runId);
        return swept ? rfc3339(resume) : "";
    }

    /**
     * An incremental sync: only pages and blog posts (and their sub-entities)
     * modified after {@code sinceRfc3339} are emitted in full, walking the v2
     * list endpoints newest-first via {@code sort=-modified-date} and
     * stopping at the cursor.
     *
     * <p>A comment or attachment added to or changed on unchanged content
     * does not bump that content's version either. With
     * the CQL step ({@link #crawlIncremental(String, boolean)}) the pass then
     * searches with CQL for the comments and attachments
     * modified at or after the cursor ({@link CqlChanges}) and emits each
     * one, read again through REST v2, unless its page or blog post was
     * crawled in full this pass. Each such change carries the hit's
     * {@code lastModified} in {@code modified_at}. CQL answers current
     * content only, so a removal is found only when the search index still
     * lists a hit whose REST v2 read answers 404 (sent as a delete); other
     * removals reach the feed through the Forge delete and trash events or
     * a full {@code Sync}. Labels change no {@code lastmodified} and are not
     * found this way.</p>
     *
     * <p>Security-trimming data does not bump a content version, so every
     * run also re-reads it for every in-scope owner: the space (permission
     * and role assignments, emitted with the space), and each page and blog
     * post through one extra metadata-only list walk per space and kind
     * (no bodies), with two reads per item ({@code restriction-state} and
     * the {@code permissions} pages). Under each page the non-page tree is
     * revisited: one {@code direct-children} walk per page and one read per
     * whiteboard, database, folder or Smart Link, which is re-emitted (and,
     * for databases, its fields and entries re-read) only when its version
     * is newer than the cursor; its security data is re-read every run.</p>
     *
     * @param sinceRfc3339 the cursor a previous pass returned (an RFC3339
     *        timestamp)
     * @return the new cursor: the time this pass began less
     *         {@link #CURSOR_OVERLAP}, as RFC3339, whatever the pass saw
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public String crawlIncremental(String sinceRfc3339) throws IOException, InterruptedException {
        return crawlIncremental(sinceRfc3339, false);
    }

    /**
     * An incremental sync, as {@link #crawlIncremental(String)}, and with
     * {@code cqlChangeStep} also the CQL search for the comments and
     * attachments modified at or after the cursor.
     *
     * @param sinceRfc3339 the cursor a previous pass returned (an RFC3339
     *        timestamp)
     * @param cqlChangeStep whether to run the CQL step
     * @return the new cursor: the time this pass began less
     *         {@link #CURSOR_OVERLAP}, as RFC3339, whatever the pass saw
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public String crawlIncremental(String sinceRfc3339, boolean cqlChangeStep)
            throws IOException, InterruptedException {
        Objects.requireNonNull(sinceRfc3339, "sinceRfc3339");
        Timestamp since = ConfluenceMapper.timestamp(sinceRfc3339);
        Timestamp resume = passCursor();
        groupIds.clear();
        accountIds.clear();
        ownerReads.clear();
        fullyCrawled.clear();
        startPass();
        List<Space> spaces = spacesInScope();
        observe(p -> p.spaces(spaces));
        for (Space space : spaces) {
            crawlSpace(space, UUID.randomUUID().toString(),
                    ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, since, sinceRfc3339, resume);
        }
        if (cqlChangeStep) {
            crawlCqlChanges(spaces, since, sinceRfc3339);
        }
        listWindow();
        crawlPrincipals(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, sinceRfc3339);
        reconcile(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, sinceRfc3339);
        return rfc3339(resume);
    }

    /**
     * The spaces a pass covers: every space the listing returns, or those of
     * the allowlist. Confluence answers {@code GET /spaces?keys=} with the
     * spaces it has and can show us and says nothing about the other keys,
     * so the allowlist is checked against the answer before anything is
     * crawled: a pass that left a named space out and ended OK would pass
     * for the whole allowlist.
     *
     * @throws SpacesNotFoundException when an allow-listed key was not returned
     */
    private List<Space> spacesInScope() throws IOException, InterruptedException {
        List<Space> spaces = listedSpaces();
        if (config.hasSpaceAllowlist()) {
            Set<String> returned = new HashSet<>();
            spaces.forEach(space -> returned.add(space.getKey()));
            List<String> missing = config.spaces().stream()
                    .filter(key -> !returned.contains(key)).distinct().toList();
            if (!missing.isEmpty()) {
                throw new SpacesNotFoundException(missing);
            }
        }
        return spaces;
    }

    /**
     * Lists the spaces Confluence returns for the connection: every space
     * it shows the credentials, or those of the allowlist it has.
     *
     * @return the spaces, as the listing orders them
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    List<Space> listedSpaces() throws IOException, InterruptedException {
        List<Space> spaces = new ArrayList<>();
        for (JsonNode spaceNode : listAll("/api/v2/spaces", spacesQuery(),
                new CursorGuard("GET /spaces"))) {
            Space space = mapper.toSpace(spaceNode);
            if (config.hasSpaceAllowlist() && !config.spaces().contains(space.getKey())) {
                continue;
            }
            spaces.add(space);
        }
        return spaces;
    }

    /**
     * Confluence did not return every space of the allowlist: a key is
     * misspelled (keys match exactly, including case), the space is gone, or
     * the credentials cannot see it.
     */
    public static final class SpacesNotFoundException extends IOException {
        /** Serialization identifier. */
        @java.io.Serial
        private static final long serialVersionUID = 1L;

        /** The allow-listed keys Confluence did not return. */
        private final ArrayList<String> keys;

        SpacesNotFoundException(List<String> keys) {
            super("Confluence did not return " + (keys.size() == 1 ? "space " : "spaces ")
                    + String.join(", ", keys) + " of the space allowlist: the key does not "
                    + "exist as written, or the credentials cannot see the space. Nothing was "
                    + "crawled.");
            this.keys = new ArrayList<>(keys);
        }

        /**
         * The allow-listed keys Confluence did not return.
         *
         * @return the keys, in allowlist order
         */
        public List<String> keys() {
            return List.copyOf(keys);
        }
    }

    /**
     * One space sweep. When {@code stopAt} is non-null the sweep is
     * incremental: content lists walk newest-first and stop at that
     * timestamp, and the security data of the unchanged content is re-read.
     * The space itself is emitted after its security data, carrying its
     * {@link AclCompleteness}. A full sweep's snapshot carries
     * {@code resume}, the cursor of the whole pass. The request budget the
     * client used during the sweep is logged when it ends.
     */
    private void crawlSpace(Space space, String runId, ChangeSource source, Timestamp stopAt,
            String changeCursor, Timestamp resume) throws IOException, InterruptedException {
        ConfluenceClient.Usage usage = client.measure();
        try {
            sweepSpace(space, runId, source, stopAt, changeCursor, resume);
        } finally {
            usage.close();
            LOG.log(System.Logger.Level.INFO, "space {0} sweep: {1} requests, at most {2} in "
                    + "flight, {3} answered 429, {4} ms waited for the request budget",
                    space.getKey(), String.valueOf(usage.requests()),
                    String.valueOf(usage.peakInFlight()), String.valueOf(usage.throttled()),
                    String.valueOf(usage.waited().toMillis()));
        }
    }

    /** The sweep {@link #crawlSpace} measures. */
    private void sweepSpace(Space space, String runId, ChangeSource source, Timestamp stopAt,
            String changeCursor, Timestamp resume) throws IOException, InterruptedException {
        Instant started = clock.instant();
        Map<String, Long> counts = new ConcurrentHashMap<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Set<String> seenTree = ConcurrentHashMap.newKeySet();

        AclCompleteness spaceSecurity = crawlSpaceSecurity(space, source, changeCursor, counts);
        emit(entity(space.getId()).setSpace(space).setSecurityCompleteness(spaceSecurity).build(),
                source, changeCursor);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            executor.submit(() -> {
                try {
                    crawlContent(space, "page", source, stopAt, changeCursor, counts, seenTree);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            executor.submit(() -> {
                try {
                    crawlContent(space, "blogpost", source, stopAt, changeCursor, counts,
                            seenTree);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            // Space properties ride along; they are one cheap call per space.
            executor.submit(() -> {
                try {
                    within(ChangeSink.Origin.ofSpace(space.getId()), () -> {
                        for (JsonNode node : listAll("/api/v2/spaces/" + space.getId() + "/properties",
                                Map.of("limit", String.valueOf(config.pageSize())))) {
                            SpaceProperty property = mapper.toSpaceProperty(node);
                            emit(entity(property.getId()).setSpaceProperty(property).build(), source,
                                    changeCursor);
                            count(counts, "space_property");
                        }
                    });
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            executor.shutdown();
            awaitTermination(executor);
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }

        if (source == ChangeSource.CHANGE_SOURCE_CRAWL) {
            ConfluenceSnapshot snapshot = ConfluenceSnapshot.newBuilder()
                    .setSnapshotId(runId + "-" + space.getKey())
                    .setSpaceKey(space.getKey())
                    .putAllEntityCounts(sortedCounts(counts))
                    .setCursor(rfc3339(resume))
                    .setStartedAt(timestamp(started))
                    .setCompletedAt(timestamp(clock.instant()))
                    .build();
            ConfluenceValidator.create().requireValid(snapshot);
            sink.snapshot(snapshot);
        }
    }

    /**
     * Pages or blog posts of one space, newest-first when incremental, with
     * all sub-entities; when incremental, then the security re-read (and,
     * for pages, the tree revisit) of every item the first walk did not
     * crawl in full.
     */
    private void crawlContent(Space space, String kind, ChangeSource source, Timestamp stopAt,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree)
            throws IOException, InterruptedException {
        Map<String, String> query = new TreeMap<>();
        query.put("space-id", space.getId());
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("body-format", config.bodyFormat());
        if (stopAt != null) {
            query.put("sort", "-modified-date");
        }
        String segment = "page".equals(kind) ? "pages" : "blogposts";
        String path = "/api/v2/" + segment;
        Set<String> crawled = ConcurrentHashMap.newKeySet();

        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            String url = path;
            Map<String, String> params = query;
            boolean reachedCursor = false;
            CursorGuard guard = new CursorGuard("GET /" + segment);
            while (url != null && !reachedCursor && failure.get() == null) {
                ConfluenceClient.ResultPage resultPage = client.getPage(url, params);
                url = guard.check(resultPage.nextUrl());
                params = Map.of(); // the next URL already carries cursor and query
                for (JsonNode node : resultPage.body().path("results")) {
                    Timestamp modified = ConfluenceMapper.timestamp(
                            node.path("version").path("createdAt").asString(""));
                    if (stopAt != null && modified != null && compare(modified, stopAt) <= 0) {
                        // Content at or older than the cursor: the sweep is done.
                        reachedCursor = true;
                        break;
                    }
                    crawled.add(node.path("id").asString(""));
                    fullyCrawled.add(node.path("id").asString(""));
                    observe(p -> p.listed(node.path("id").asString(""), !"page".equals(kind),
                            space.getId(), live(node)));
                    submitWorker(executor, failure, () -> {
                        if ("page".equals(kind)) {
                            crawlPage(node, source, changeCursor, counts, seenTree, stopAt);
                        } else {
                            crawlBlogPost(node, source, changeCursor, counts);
                        }
                    });
                }
            }
            if (stopAt != null && failure.get() == null) {
                revisit(space, kind, segment, source, changeCursor, counts, seenTree, stopAt,
                        crawled, executor, failure);
            }
            executor.shutdown();
            awaitTermination(executor);
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /** A comment or attachment the CQL step found. */
    private record CqlHit(String id, String type, String spaceKey, String containerId,
            String containerType, Timestamp modified, String location) {
    }

    /**
     * The CQL step of an incremental pass: the comments and attachments
     * Confluence last modified at or after {@code since}, in the swept
     * spaces, each re-read through REST v2 and emitted with its
     * {@code lastModified} in {@code modified_at}. A hit is left out when its
     * exact {@code lastModified} is before {@code since} (the query starts
     * on a whole minute, before the cursor), when it was already handled
     * this pass, when it is on something other than a page or blog post
     * (no Sync crawls those comments and attachments), or when its page or
     * blog post was crawled in full this pass. A hit that is gone when it is
     * read (404) is emitted as a delete. Every page of hits is read; a
     * refused or unreadable page fails the pass.
     */
    private void crawlCqlChanges(List<Space> spaces, Timestamp since, String changeCursor)
            throws IOException, InterruptedException {
        if (spaces.isEmpty()) {
            return;
        }
        Map<String, String> keys = new java.util.HashMap<>();
        spaces.forEach(space -> keys.put(space.getKey(), space.getId()));
        Instant sinceAt = Instant.ofEpochSecond(since.getSeconds(), since.getNanos());
        String cql = CqlChanges.query(sinceAt, searchZone(),
                config.hasSpaceAllowlist() ? spaces.stream().map(Space::getKey).toList() : List.of());
        Map<String, String> query = new TreeMap<>();
        query.put("cql", cql);
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("expand", "content.space,content.container");
        CqlSearch search = new CqlSearch(client, mapper);
        Set<String> seen = new HashSet<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ConfluenceClient.Usage usage = client.measure();
        long[] hits = {0, 0};
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                search.walk(CqlSearch.CONTENT_ROUTE, query, "", (results, page) -> {
                    for (JsonNode node : results) {
                        hits[0]++;
                        CqlHit hit = cqlHit(node);
                        if (compare(hit.modified(), since) < 0 || !seen.add(hit.id())
                                || !keys.containsKey(hit.spaceKey())
                                || !("page".equals(hit.containerType())
                                        || "blogpost".equals(hit.containerType()))
                                || fullyCrawled.contains(hit.containerId())) {
                            continue;
                        }
                        hits[1]++;
                        ChangeSink.Origin container = ChangeSink.Origin.ofSpace(keys.get(hit.spaceKey()))
                                .on(hit.containerType(), hit.containerId());
                        submitWorker(executor, failure,
                                () -> within(container, () -> emitCqlHit(hit, changeCursor)));
                    }
                    return failure.get() == null;
                });
            } catch (StatusRuntimeException e) {
                throw Status.INTERNAL.withDescription("the incremental pass's CQL query "
                        + cql + " was refused: " + e.getStatus().getDescription())
                        .withCause(e).asRuntimeException();
            } finally {
                executor.shutdown();
                awaitTermination(executor);
            }
        } finally {
            usage.close();
            LOG.log(System.Logger.Level.INFO, "CQL change step: {0} hits, {1} re-read; {2} "
                    + "requests, {3} answered 429, {4} ms waited for the request budget",
                    String.valueOf(hits[0]), String.valueOf(hits[1]),
                    String.valueOf(usage.requests()), String.valueOf(usage.throttled()),
                    String.valueOf(usage.waited().toMillis()));
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /**
     * The time zone CQL dates are read in: the calling user's, from
     * {@code GET /rest/api/user/current}; {@code null} when the profile does
     * not show one or it is not a zone id.
     */
    private ZoneId searchZone() throws IOException, InterruptedException {
        String zone = client.get("/rest/api/user/current", Map.of()).path("timeZone").asString("");
        if (!zone.isBlank()) {
            try {
                return ZoneId.of(zone);
            } catch (DateTimeException e) {
                LOG.log(System.Logger.Level.WARNING, "the calling user''s time zone {0} is not a "
                        + "zone id; the CQL change step reaches back {1} more", zone,
                        CqlChanges.WIDEST_WEST_OFFSET);
                return null;
            }
        }
        LOG.log(System.Logger.Level.WARNING, "the calling user''s profile shows no time zone; the "
                + "CQL change step reaches back {0} more", CqlChanges.WIDEST_WEST_OFFSET);
        return null;
    }

    /** One result of the CQL step, with every field the step relies on. */
    private static CqlHit cqlHit(JsonNode result) throws ConfluenceClient.MalformedResponseException {
        JsonNode content = result.path("content");
        String route = CqlSearch.CONTENT_ROUTE;
        if (!content.isObject()) {
            throw ConfluenceClient.MalformedResponseException.missing(route, "content", result);
        }
        String id = content.path("id").asString("");
        String type = content.path("type").asString("");
        String spaceKey = content.path("space").path("key").asString("");
        String containerId = content.path("container").path("id").asString("");
        String containerType = content.path("container").path("type").asString("");
        Timestamp modified = ConfluenceMapper.timestamp(result.path("lastModified").asString(""));
        for (String[] required : new String[][] {{"content.id", id}, {"content.type", type},
                {"content.space.key", spaceKey}, {"content.container.id", containerId},
                {"content.container.type", containerType}}) {
            if (required[1].isEmpty()) {
                throw ConfluenceClient.MalformedResponseException.missing(route, required[0], result);
            }
        }
        if (modified == null) {
            throw ConfluenceClient.MalformedResponseException.missing(route, "lastModified", result);
        }
        if (!CqlChanges.TYPES.contains(type)) {
            throw ConfluenceClient.MalformedResponseException.missing(route,
                    "content.type comment or attachment", result);
        }
        return new CqlHit(id, type, spaceKey, containerId, containerType, modified,
                content.path("extensions").path("location").asString(""));
    }

    /** Re-reads one CQL hit and emits it, or a delete when it is gone. */
    private void emitCqlHit(CqlHit hit, String changeCursor)
            throws IOException, InterruptedException {
        ChangeSource source = ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL;
        if ("attachment".equals(hit.type())) {
            JsonNode node;
            try {
                node = client.get("/api/v2/attachments/" + hit.id(), Map.of());
            } catch (ConfluenceClient.ConfluenceApiException e) {
                if (e.status() != 404) {
                    throw e;
                }
                emitDelete(entity(hit.id()).setAttachment(Attachment.newBuilder().setId(hit.id())),
                        source, changeCursor, hit.modified());
                return;
            }
            emit(entity(hit.id()).setAttachment(mapper.toAttachment(node)).build(), source,
                    changeCursor, hit.modified());
            return;
        }
        List<CommentKind> kinds = switch (hit.location()) {
            case "footer" -> List.of(CommentKind.COMMENT_KIND_FOOTER);
            case "inline" -> List.of(CommentKind.COMMENT_KIND_INLINE);
            default -> List.of(CommentKind.COMMENT_KIND_FOOTER, CommentKind.COMMENT_KIND_INLINE);
        };
        for (CommentKind kind : kinds) {
            String route = kind == CommentKind.COMMENT_KIND_FOOTER ? "footer-comments"
                    : "inline-comments";
            JsonNode node;
            try {
                node = client.get("/api/v2/" + route + "/" + hit.id(),
                        Map.of("body-format", config.bodyFormat()));
            } catch (ConfluenceClient.ConfluenceApiException e) {
                if (e.status() != 404) {
                    throw e;
                }
                continue;
            }
            emit(entity(hit.id()).setComment(mapper.toComment(node, kind)).build(), source,
                    changeCursor, hit.modified());
            return;
        }
        emitDelete(entity(hit.id()).setComment(Comment.newBuilder().setId(hit.id())), source,
                changeCursor, hit.modified());
    }

    /** Whether a page listing entry is a live doc ({@code subtype} live). */
    private static boolean live(JsonNode node) {
        return "live".equals(node.path("subtype").asString(""));
    }

    /**
     * Starts collecting this pass's listings when an inventory is set and
     * finds deletes by absence, after tying the inventory to this crawl's
     * site, account and space allowlist.
     */
    private void startPass() {
        ContentInventory known = inventory;
        pass = null;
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
        pass = known.begin();
    }

    /** Gives {@code what} the running pass's listings, when an inventory is set. */
    private void observe(Consumer<ContentInventory.Pass> what) {
        ContentInventory.Pass running = pass;
        if (running != null) {
            what.accept(running);
        }
    }

    /**
     * The deletes by absence of a pass that has listed everything it covers
     * and read its principals: asks the inventory for its plan, reads again
     * and sends as upserts at most {@code repairReads} listed items it does
     * not know, confirms at most {@code confirmReads} due items with a direct
     * read (others through their confirmed space, page or blog post), sends a
     * delete for each confirmed one, and only then applies the plan. Reads go
     * to the items read longest ago first. A due item or repair whose read
     * fails or that the budget does not reach waits for a later pass, logged
     * at WARN and counted on the pass. Nothing happens without an inventory.
     */
    private void reconcile(ChangeSource source, String changeCursor)
            throws IOException, InterruptedException {
        ContentInventory.Pass running = pass;
        if (running == null) {
            return;
        }
        running.finish();
        ContentInventory.Plan plan = inventory.plan(running);
        if (inventory.overLimit()) {
            LOG.log(System.Logger.Level.ERROR, "deletes by absence turned off for this change feed: "
                    + "it would track more than {0}={1} ids. No delete by absence is sent from now "
                    + "on; raise the limit (about 250 bytes of heap per id) and restart the "
                    + "server, or set {2}=off, and run a full Sync to reconcile the ledger and the "
                    + "outputs", ContentInventory.ENV_MAX_IDS,
                    String.valueOf(inventory.settings().maxIds()), ContentInventory.ENV_ENABLED);
            inventory.apply(plan, ContentInventory.Outcome.none());
            return;
        }
        ConfluenceClient.Usage usage = client.measure();
        Set<String> repaired = new HashSet<>();
        Set<String> read = new HashSet<>();
        List<ContentInventory.Candidate> deleted = new ArrayList<>();
        Set<String> existing = new HashSet<>();
        List<ContentInventory.Candidate> held = new ArrayList<>();
        int[] forbidden = {0};
        try {
            int budget = inventory.settings().repairReads();
            for (ContentInventory.Repair repair : plan.repairs()) {
                if (read.size() >= budget) {
                    break;
                }
                read.add(repair.id());
                if (repair(repair, source, changeCursor)) {
                    repaired.add(repair.id());
                }
            }
            confirm(plan.candidates(), deleted, existing, held, read, forbidden);
        } finally {
            usage.close();
        }
        for (ContentInventory.Candidate gone : deleted) {
            sink.emit(ConfluenceChange.newBuilder()
                    .setChangeId(UUID.randomUUID().toString())
                    .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                    .setEntity(gone.identity().setIngestedAt(timestamp(Instant.now())))
                    .setCursor(changeCursor)
                    .setSource(source)
                    .setOccurredAt(timestamp(Instant.now()))
                    .build());
        }
        inventory.apply(plan, new ContentInventory.Outcome(deleted, existing, held, repaired,
                read));
        int pendingRepairs = plan.repairs().size() - repaired.size();
        boolean warn = running.treeMisses() > 0 || !held.isEmpty() || pendingRepairs > 0;
        LOG.log(warn ? System.Logger.Level.WARNING : System.Logger.Level.INFO,
                "deletes by absence: {0} due, {1} deleted ({2} confirmed by a 403: the service user "
                        + "may not view them), {3} still exist, {4} kept for a later pass (their "
                        + "read failed or passed {5}={6}), {7} of {8} repairs done (the rest wait for "
                        + "a later pass, {9}={10}) ({11} requests); {12} tree listings or reads "
                        + "answered 404, so this pass checked no tree item it did not find when "
                        + "that is above 0",
                String.valueOf(plan.candidates().size()), String.valueOf(deleted.size()),
                String.valueOf(forbidden[0]), String.valueOf(existing.size()),
                String.valueOf(held.size()), ContentInventory.ENV_CONFIRM_READS,
                String.valueOf(inventory.settings().confirmReads()),
                String.valueOf(repaired.size()), String.valueOf(plan.repairs().size()),
                ContentInventory.ENV_REPAIR_READS,
                String.valueOf(inventory.settings().repairReads()),
                String.valueOf(usage.requests()), String.valueOf(running.treeMisses()));
    }

    /** What a direct read of a due item showed. */
    private enum Confirmed {
        /** 404, or a status outside current and archived. */
        GONE,
        /** 403: the service user may not view it, which reads as deleted. */
        FORBIDDEN,
        /** It exists. */
        EXISTS,
        /** The read failed; a later pass tries again. */
        FAILED
    }

    /**
     * Confirms due items, in the plan's order: a page, blog post or tree item
     * of a confirmed space and a comment or attachment of a confirmed page or
     * blog post need no read; every other item is read directly, at most
     * {@code confirmReads} times per pass. Each item ends in exactly one of
     * {@code deleted}, {@code existing} or {@code held}, except an item due
     * only through its container, which is left out when the container is
     * not confirmed. The ids read go to {@code read}; the 403 answers are
     * counted in {@code forbidden}.
     */
    private void confirm(List<ContentInventory.Candidate> candidates,
            List<ContentInventory.Candidate> deleted, Set<String> existing,
            List<ContentInventory.Candidate> held, Set<String> read, int[] forbidden)
            throws InterruptedException {
        Set<String> goneSpaces = new HashSet<>();
        Set<String> goneContainers = new HashSet<>();
        int reads = 0;
        for (ContentInventory.Candidate item : candidates) {
            boolean inherited = !item.container().isEmpty() && goneContainers.contains(item.container())
                    || item.kind() != ContentInventory.Kind.SPACE && item.container().isEmpty()
                            && goneSpaces.contains(item.spaceId());
            if (item.followsOnly() && !inherited) {
                continue;
            }
            Confirmed result;
            if (inherited) {
                result = Confirmed.GONE;
            } else if (reads >= inventory.settings().confirmReads()) {
                held.add(item);
                continue;
            } else {
                reads++;
                read.add(item.id());
                result = read(item);
            }
            switch (result) {
                case GONE, FORBIDDEN -> {
                    if (result == Confirmed.FORBIDDEN) {
                        forbidden[0]++;
                    }
                    deleted.add(item);
                    if (item.kind() == ContentInventory.Kind.SPACE) {
                        goneSpaces.add(item.id());
                    } else if (item.kind() == ContentInventory.Kind.PAGE
                            || item.kind() == ContentInventory.Kind.BLOG_POST) {
                        goneContainers.add(item.id());
                    }
                }
                case EXISTS -> existing.add(item.id());
                case FAILED -> held.add(item);
            }
        }
    }

    /** The v2 route of one item of {@code kind}. */
    private static String itemPath(ContentInventory.Kind kind, String id) {
        return "/api/v2/" + switch (kind) {
            case SPACE -> "spaces";
            case PAGE -> "pages";
            case BLOG_POST -> "blogposts";
            case WHITEBOARD -> "whiteboards";
            case DATABASE -> "databases";
            case FOLDER -> "folders";
            case EMBED -> "embeds";
            case ATTACHMENT -> "attachments";
            case INLINE_COMMENT -> "inline-comments";
            case FOOTER_COMMENT -> "footer-comments";
        } + "/" + id;
    }

    /** One direct read of a due item. */
    private Confirmed read(ContentInventory.Candidate item) throws InterruptedException {
        try {
            String status = client.get(itemPath(item.kind(), item.id()), Map.of()).path("status")
                    .asString("current");
            return status.equals("current") || status.equals("archived") ? Confirmed.EXISTS
                    : Confirmed.GONE;
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404) {
                return Confirmed.GONE;
            }
            if (e.status() == 403) {
                return Confirmed.FORBIDDEN;
            }
            LOG.log(System.Logger.Level.WARNING, "the read that confirms the delete of {0} {1} "
                    + "failed; the delete waits for a later pass: {2}", item.kind(), item.id(),
                    e.getMessage());
            return Confirmed.FAILED;
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "the read that confirms the delete of {0} {1} "
                    + "failed; the delete waits for a later pass: {2}", item.kind(), item.id(),
                    e.toString());
            return Confirmed.FAILED;
        }
    }

    /**
     * Reads one listed item the inventory does not know again and sends it
     * as an upsert. Whether the repair is done: true when it was sent, or
     * when the read answered 404 or 403 (deleted, or not viewable by the
     * service user, as a confirmed delete reads it), so that it is not sent;
     * false when the read failed, so a later pass tries again (logged at
     * WARN).
     */
    private boolean repair(ContentInventory.Repair repair, ChangeSource source, String cursor)
            throws InterruptedException {
        String id = repair.id();
        try {
            switch (repair.kind()) {
                case SPACE -> rereadSpace(id, source, cursor);
                case PAGE -> reread(false, id, source, cursor);
                case BLOG_POST -> reread(true, id, source, cursor);
                case WHITEBOARD, DATABASE, FOLDER, EMBED ->
                        rereadTreeItem(repair.kind().treeType(), id, source, cursor);
                case ATTACHMENT -> emit(entity(id).setAttachment(mapper.toAttachment(
                        client.get(itemPath(repair.kind(), id), Map.of()))).build(), source, cursor);
                case FOOTER_COMMENT, INLINE_COMMENT -> {
                    CommentKind kind = repair.kind() == ContentInventory.Kind.INLINE_COMMENT
                            ? CommentKind.COMMENT_KIND_INLINE : CommentKind.COMMENT_KIND_FOOTER;
                    emit(entity(id).setComment(mapper.toComment(client.get(itemPath(repair.kind(),
                            id), Map.of("body-format", config.bodyFormat())), kind)).build(),
                            source, cursor);
                }
            }
            return true;
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404 || e.status() == 403) {
                LOG.log(System.Logger.Level.INFO, "{0} {1} is listed but its read answered {2}; "
                        + "it is not sent", repair.kind(), id, String.valueOf(e.status()));
                return true;
            }
            LOG.log(System.Logger.Level.WARNING, "the read that repairs {0} {1} failed; a later "
                    + "pass tries again: {2}", repair.kind(), id, e.getMessage());
            return false;
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "the read that repairs {0} {1} failed; a later "
                    + "pass tries again: {2}", repair.kind(), id, e.toString());
            return false;
        }
    }

    /**
     * Lists the root footer and inline comments (every resolution status)
     * and the attachments (ids only, no bodies) of each page or blog post of
     * the inventory's window, and only the inline comments of one the pass
     * crawled in full. A page or blog post that answers 404 went away
     * after the pass listed it and is left out; any other failure fails the
     * pass. Nothing happens without an inventory.
     */
    private void listWindow() throws IOException, InterruptedException {
        ContentInventory.Pass running = pass;
        if (running == null) {
            return;
        }
        List<ContentInventory.Container> window = running.window(Set.copyOf(fullyCrawled));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ConfluenceClient.Usage usage = client.measure();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (ContentInventory.Container container : window) {
                if (failure.get() != null) {
                    break;
                }
                submitWorker(executor, failure, () -> listContainer(running, container));
            }
            executor.shutdown();
            awaitTermination(executor);
        } finally {
            usage.close();
            LOG.log(System.Logger.Level.INFO, "delete window: {0} pages and blog posts had their "
                    + "comments and attachments listed; {1} requests, {2} answered 429, {3} ms "
                    + "waited for the request budget", String.valueOf(window.size()),
                    String.valueOf(usage.requests()), String.valueOf(usage.throttled()),
                    String.valueOf(usage.waited().toMillis()));
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /**
     * The comment and attachment listings of one page or blog post of the
     * window; only the inline comments of one the pass crawled in full.
     */
    private void listContainer(ContentInventory.Pass running, ContentInventory.Container container)
            throws IOException, InterruptedException {
        String path = "/api/v2/" + (container.blogPost() ? "blogposts" : "pages") + "/"
                + container.id();
        String limit = String.valueOf(config.pageSize());
        Map<String, List<String>> ids = new TreeMap<>();
        try {
            for (String route : container.inlineOnly() ? List.of("inline-comments")
                    : List.of("footer-comments", "inline-comments", "attachments")) {
                Map<String, String> query = route.equals("inline-comments")
                        ? Map.of("limit", limit, "resolution-status", INLINE_RESOLUTIONS)
                        : Map.of("limit", limit);
                List<String> listed = new ArrayList<>();
                for (JsonNode node : listAll(path + "/" + route, query)) {
                    String id = node.path("id").asString("");
                    if (id.isEmpty()) {
                        throw ConfluenceClient.MalformedResponseException.missing(
                                path + "/" + route, "id", node);
                    }
                    listed.add(id);
                }
                ids.put(route, listed);
            }
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
            LOG.log(System.Logger.Level.INFO, "{0} answered 404 in the delete window; its "
                    + "comments and attachments are listed in a later pass", path);
            return;
        }
        running.children(container.id(), ids.getOrDefault("footer-comments", List.of()),
                ids.get("inline-comments"), ids.getOrDefault("attachments", List.of()),
                !container.inlineOnly(), true);
    }

    /** The walk of one page or blog post. */
    @FunctionalInterface
    private interface ContentWalk {
        void run() throws IOException, InterruptedException;
    }

    /**
     * Starts {@code walk} on {@code executor} once a crawl worker is free,
     * waiting for one on the calling thread. The first failure of a walk is
     * kept in {@code failure}.
     */
    private void submitWorker(ExecutorService executor, AtomicReference<Throwable> failure,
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
     * The incremental security re-read: a metadata-only walk of the
     * space's pages or blog posts (no {@code body-format}, so no bodies);
     * every item not crawled in full this run gets its restriction state and
     * permissions re-read, and every page its non-page tree revisited.
     */
    private void revisit(Space space, String kind, String segment, ChangeSource source,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt,
            Set<String> crawled, ExecutorService executor, AtomicReference<Throwable> failure)
            throws IOException, InterruptedException {
        Map<String, String> query = new TreeMap<>();
        query.put("space-id", space.getId());
        query.put("limit", String.valueOf(config.pageSize()));
        String url = "/api/v2/" + segment;
        Map<String, String> params = query;
        CursorGuard guard = new CursorGuard("GET /" + segment + " (security re-read)");
        while (url != null && failure.get() == null) {
            ConfluenceClient.ResultPage resultPage = client.getPage(url, params);
            url = guard.check(resultPage.nextUrl());
            params = Map.of();
            for (JsonNode node : resultPage.body().path("results")) {
                String id = node.path("id").asString("");
                observe(p -> p.listed(id, !"page".equals(kind), space.getId(), live(node)));
                if (id.isEmpty() || !crawled.add(id)) {
                    continue; // already crawled in full this run
                }
                submitWorker(executor, failure, () -> {
                    crawlSecurity(segment, kind, id, space.getId(), source, changeCursor, counts);
                    if ("page".equals(kind)) {
                        crawlTreeChildren("pages", id, space.getId(), source, changeCursor,
                                counts, seenTree, stopAt);
                    }
                });
            }
        }
    }

    /**
     * Re-reads one page or blog post with its security data, comments,
     * attachments, labels and content properties, emitting each record with
     * {@code source} and {@code cursor}.
     *
     * @param blogPost true for a blog post, false for a page
     * @param id the content id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (404 when the content is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void reread(boolean blogPost, String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        String segment = blogPost ? "blogposts" : "pages";
        JsonNode node = client.get("/api/v2/" + segment + "/" + id,
                Map.of("body-format", config.bodyFormat()));
        Map<String, Long> counts = new java.util.HashMap<>();
        if (blogPost) {
            crawlBlogPost(node, source, cursor, counts);
        } else {
            Page page = mapper.toPage(node);
            within(ChangeSink.Origin.ofSpace(page.getSpaceId()), () -> {
                AclCompleteness security = crawlSecurity("pages", "page", page.getId(),
                        page.getSpaceId(), source, cursor, counts);
                emit(entity(page.getId()).setPage(page).setSecurityCompleteness(security).build(),
                        source, cursor);
                CommentIds comments = crawlComments("/api/v2/pages/" + page.getId(), source, cursor,
                        counts);
                List<String> attachments = crawlSubEntities("/api/v2/pages/" + page.getId(),
                        "page:" + page.getId(), source, cursor, counts);
                observe(p -> p.children(page.getId(), comments.footer(), comments.inline(),
                        attachments, true, false));
            });
        }
    }

    /**
     * Re-reads one space and its permission and role assignments, without its content.
     *
     * @param id the space id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (404 when the space is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void rereadSpace(String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        Space space = mapper.toSpace(client.get("/api/v2/spaces/" + id, Map.of()));
        AclCompleteness security = crawlSpaceSecurity(space, source, cursor,
                new java.util.HashMap<>());
        emit(entity(space.getId()).setSpace(space).setSecurityCompleteness(security).build(),
                source, cursor);
    }

    /**
     * Reads one space, page, blog post, comment, attachment, whiteboard,
     * database, folder or Smart Link the way a pass reads it and emits its
     * record, after the security records of an item that has its own, and
     * nothing of what hangs on it. Also one label or property of a page or
     * blog post, one property of a space, one access control record of
     * the item or space its id starts with, and one user, group or member
     * of a group.
     *
     * @param kind the kind, as the connector platform names it
     * @param id the item's id; for a label {@code <owner>/label/<id>} and
     *        for a property {@code <owner>/property/<id>}, the owner as
     *        {@code page:<id>}, {@code blogpost:<id>} or {@code space:<id>};
     *        for a member of a group {@code group:<group id>/member/<account id>}
     * @throws IOException if a REST call fails (404 when the item is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     * @throws IllegalArgumentException for a kind that is not read by id
     */
    void readOne(String kind, String id) throws IOException, InterruptedException {
        ChangeSource source = ChangeSource.CHANGE_SOURCE_CRAWL;
        String cursor = UUID.randomUUID().toString();
        Map<String, Long> counts = new java.util.HashMap<>();
        switch (kind) {
            case "space" -> {
                Space space = mapper.toSpace(client.get("/api/v2/spaces/" + id,
                        Map.of("description-format", "view")));
                AclCompleteness security = crawlSpaceSecurity(space, source, cursor, counts);
                emit(entity(space.getId()).setSpace(space).setSecurityCompleteness(security).build(),
                        source, cursor);
            }
            case "page" -> {
                Page page = mapper.toPage(client.get("/api/v2/pages/" + id,
                        Map.of("body-format", config.bodyFormat())));
                within(ChangeSink.Origin.ofSpace(page.getSpaceId()), () -> {
                    AclCompleteness security = crawlSecurity("pages", "page", page.getId(),
                            page.getSpaceId(), source, cursor, counts);
                    emit(entity(page.getId()).setPage(page).setSecurityCompleteness(security).build(),
                            source, cursor);
                });
            }
            case "blog_post" -> {
                BlogPost blogPost = mapper.toBlogPost(client.get("/api/v2/blogposts/" + id,
                        Map.of("body-format", config.bodyFormat())));
                within(ChangeSink.Origin.ofSpace(blogPost.getSpaceId()), () -> {
                    AclCompleteness security = crawlSecurity("blogposts", "blogpost", blogPost.getId(),
                            blogPost.getSpaceId(), source, cursor, counts);
                    emit(entity(blogPost.getId()).setBlogPost(blogPost).setSecurityCompleteness(security)
                            .build(), source, cursor);
                });
            }
            case "comment" -> {
                Comment comment = readComment(id);
                within(ChangeSink.Origin.ofSpace(spaceOf(comment.getPageId(), comment.getBlogPostId(),
                        comment.getAttachmentId(), comment.getCustomContentId())),
                        () -> emit(entity(comment.getId()).setComment(comment).build(), source, cursor));
            }
            case "attachment" -> {
                Attachment attachment = mapper.toAttachment(client.get("/api/v2/attachments/" + id, Map.of()));
                within(ChangeSink.Origin.ofSpace(spaceOf(attachment.getPageId(), attachment.getBlogPostId(), "",
                        attachment.getCustomContentId())),
                        () -> emit(entity(attachment.getId()).setAttachment(attachment).build(), source, cursor));
            }
            case "whiteboard", "database", "folder" -> rereadTreeItem(kind, id, source, cursor);
            case "smart_link" -> rereadTreeItem("embed", id, source, cursor);
            case "label" -> {
                Under named = Under.parse(kind, "label", id);
                String path = named.contentPath(kind);
                within(ChangeSink.Origin.ofSpace(spaceOf(named)).on(named.ownerKind(), named.ownerId()), () -> {
                    for (JsonNode node : listAll(path + "/labels",
                            Map.of("limit", String.valueOf(config.pageSize())))) {
                        Label label = mapper.toLabel(node);
                        if (label.getId().equals(named.id())) {
                            emit(entity(id).setLabel(label).build(), source, cursor);
                            return;
                        }
                    }
                    throw new ConfluenceClient.ConfluenceApiException(404, named.ownerKind() + " "
                            + named.ownerId() + " has no label " + named.id());
                });
            }
            case "content_property" -> {
                Under named = Under.parse(kind, "property", id);
                ContentProperty property = mapper.toContentProperty(
                        client.get(named.contentPath(kind) + "/properties/" + named.id(), Map.of()));
                within(ChangeSink.Origin.ofSpace(spaceOf(named)).on(named.ownerKind(), named.ownerId()),
                        () -> emit(entity(property.getId()).setContentProperty(property).build(), source, cursor));
            }
            case "space_property" -> {
                Under named = Under.parse(kind, "property", id);
                if (!named.ownerKind().equals("space")) {
                    throw new IllegalArgumentException("a space_property is set on a space, not on a "
                            + named.ownerKind());
                }
                SpaceProperty property = mapper.toSpaceProperty(client.get(
                        "/api/v2/spaces/" + named.ownerId() + "/properties/" + named.id(), Map.of()));
                within(ChangeSink.Origin.ofSpace(named.ownerId()),
                        () -> emit(entity(property.getId()).setSpaceProperty(property).build(), source, cursor));
            }
            case "content_permission", "restriction_state", "access_chain", "space_access",
                    "space_permission_assignment", "space_role_assignment" -> {
                int colon = id.indexOf(':');
                int slash = id.indexOf('/');
                if (colon < 1 || slash < colon + 2) {
                    throw new IllegalArgumentException("the native id of a " + kind
                            + " starts with <owner kind>:<owner id>/, got " + id);
                }
                String ownerKind = id.substring(0, colon);
                if (kind.startsWith("space_") != ownerKind.equals("space")) {
                    throw new IllegalArgumentException("a " + kind + " is not read on a " + ownerKind);
                }
                readAccess(ownerKind, id.substring(colon + 1, slash));
            }
            case "group" -> rereadGroup(id, source, cursor);
            case "group_member" -> {
                int member = id.indexOf("/member/");
                if (!id.startsWith("group:") || member < 7) {
                    throw new IllegalArgumentException(
                            "the native id of a group_member is group:<group id>/member/<account id>, got " + id);
                }
                rereadGroup(id.substring(6, member), source, cursor);
            }
            case "user" -> {
                Map<String, String> query = new java.util.LinkedHashMap<>();
                query.put("accountId", id);
                query.put("expand", "operations");
                emit(entity(id).setUser(mapper.toUser(client.get("/rest/api/user", query))).build(), source, cursor);
            }
            default -> throw new IllegalArgumentException("not a kind read by id: " + kind);
        }
    }

    /**
     * Reads the access control of one owner and emits its records as a pass
     * with security does: the direct permissions, the restriction state and
     * the access chain of a content item, or the permission and role
     * assignments and the access of a space.
     *
     * @param ownerKind {@code page}, {@code blogpost}, {@code whiteboard},
     *        {@code database}, {@code folder} or {@code space}
     * @param ownerId the id of that item or space
     * @throws IOException if a REST call fails (404 when the owner is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     * @throws IllegalArgumentException for an owner whose access control no pass reads
     */
    void readAccess(String ownerKind, String ownerId) throws IOException, InterruptedException {
        ChangeSource source = ChangeSource.CHANGE_SOURCE_CRAWL;
        String cursor = UUID.randomUUID().toString();
        Map<String, Long> counts = new java.util.HashMap<>();
        if (ownerKind.equals("space")) {
            Space space = mapper.toSpace(client.get("/api/v2/spaces/" + ownerId, Map.of()));
            readWithin(ChangeSink.Origin.ofSpace(space.getId()),
                    () -> readSpaceSecurity(space, source, cursor, counts));
            return;
        }
        String segment = switch (ownerKind) {
            case "page" -> "pages";
            case "blogpost" -> "blogposts";
            case "whiteboard" -> "whiteboards";
            case "database" -> "databases";
            case "folder" -> "folders";
            default -> throw new IllegalArgumentException("no access control is read on a " + ownerKind);
        };
        String spaceId = client.get("/api/v2/" + segment + "/" + ownerId, Map.of()).path("spaceId").asString("");
        readWithin(ChangeSink.Origin.ofSpace(spaceId).on(ownerKind, ownerId),
                () -> readSecurity(segment, ownerKind, ownerId, spaceId, source, cursor, counts));
    }

    /**
     * The id of the label of a name on a page or blog post.
     *
     * @param ownerKind {@code page} or {@code blog_post}
     * @param ownerId the item's id
     * @param name the label's name
     * @return the id of the label of that name, the global one before another
     *         prefix's; empty when the item has no label of that name
     * @throws IOException if a REST call fails (404 when the item is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    String labelId(String ownerKind, String ownerId, String name) throws IOException, InterruptedException {
        String found = "";
        for (JsonNode node : listAll((ownerKind.equals("page") ? "/api/v2/pages/" : "/api/v2/blogposts/") + ownerId
                + "/labels", Map.of("limit", String.valueOf(config.pageSize())))) {
            Label label = mapper.toLabel(node);
            if (label.getName().equals(name) && (found.isEmpty() || label.getPrefix().equals("global"))) {
                found = label.getId();
            }
        }
        return found;
    }

    /** The space of the page or blog post a label or a property is on. */
    private String spaceOf(Under named) throws IOException, InterruptedException {
        boolean page = named.ownerKind().equals("page");
        return spaceOf(page ? named.ownerId() : "", page ? "" : named.ownerId(), "", "");
    }

    /**
     * What a native id of the form {@code <ownerKind>:<ownerId>/<part>/<id>} names.
     *
     * @param ownerKind the kind of the item or space, as the crawler names it ({@code blogpost}, not {@code blog_post})
     * @param ownerId the id of that item or space
     * @param id the id of the label or property itself
     */
    private record Under(String ownerKind, String ownerId, String id) {

        static Under parse(String kind, String part, String nativeId) {
            int colon = nativeId.indexOf(':');
            int slash = nativeId.indexOf("/" + part + "/");
            int id = slash + part.length() + 2;
            if (colon < 1 || slash < colon + 2 || id >= nativeId.length()) {
                throw new IllegalArgumentException("the native id of a " + kind + " is <owner kind>:<owner id>/"
                        + part + "/<id>, got " + nativeId);
            }
            return new Under(nativeId.substring(0, colon), nativeId.substring(colon + 1, slash),
                    nativeId.substring(id));
        }

        /** The v2 path of the page or blog post; a pass reads the labels and properties of no other item. */
        String contentPath(String kind) {
            return switch (ownerKind) {
                case "page" -> "/api/v2/pages/" + ownerId;
                case "blogpost" -> "/api/v2/blogposts/" + ownerId;
                default -> throw new IllegalArgumentException("a " + kind + " is read on a page or a blogpost,"
                        + " not on a " + ownerKind);
            };
        }
    }

    /** One comment by id: a footer comment, or an inline one when the footer route does not know it. */
    private Comment readComment(String id) throws IOException, InterruptedException {
        Map<String, String> query = Map.of("body-format", config.bodyFormat());
        try {
            return mapper.toComment(client.get("/api/v2/footer-comments/" + id, query),
                    CommentKind.COMMENT_KIND_FOOTER);
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
        }
        return mapper.toComment(client.get("/api/v2/inline-comments/" + id, query),
                CommentKind.COMMENT_KIND_INLINE);
    }

    /**
     * The space of what a comment or an attachment is on; an attachment's
     * is that of the item it is on. Empty when no id is given.
     */
    private String spaceOf(String pageId, String blogPostId, String attachmentId, String customContentId)
            throws IOException, InterruptedException {
        if (!pageId.isEmpty()) {
            return client.get("/api/v2/pages/" + pageId, Map.of()).path("spaceId").asString("");
        }
        if (!blogPostId.isEmpty()) {
            return client.get("/api/v2/blogposts/" + blogPostId, Map.of()).path("spaceId").asString("");
        }
        if (!customContentId.isEmpty()) {
            return client.get("/api/v2/custom-content/" + customContentId, Map.of()).path("spaceId").asString("");
        }
        if (!attachmentId.isEmpty()) {
            JsonNode attachment = client.get("/api/v2/attachments/" + attachmentId, Map.of());
            return spaceOf(attachment.path("pageId").asString(""), attachment.path("blogPostId").asString(""), "",
                    attachment.path("customContentId").asString(""));
        }
        return "";
    }

    /**
     * Re-reads one whiteboard, database, folder or Smart Link and its security data.
     *
     * @param type the item type ({@code whiteboard}, {@code database}, {@code folder} or {@code embed})
     * @param id the item id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (404 when the item is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void rereadTreeItem(String type, String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        String segment = switch (type) {
            case "whiteboard" -> "whiteboards";
            case "database" -> "databases";
            case "folder" -> "folders";
            case "embed" -> "embeds";
            default -> throw new IllegalArgumentException("not a tree item type: " + type);
        };
        JsonNode node = client.get("/api/v2/" + segment + "/" + id, Map.of());
        Map<String, Long> counts = new java.util.HashMap<>();
        AclCompleteness security = "embed".equals(type)
                ? AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED
                : crawlSecurity(segment, type, id, node.path("spaceId").asString(""), source, cursor,
                        counts);
        ConfluenceEntity.Builder entity = entity(id).setSecurityCompleteness(security);
        switch (type) {
            case "whiteboard" -> entity.setWhiteboard(mapper.toWhiteboard(node));
            case "database" -> entity.setDatabase(mapper.toDatabase(node));
            case "folder" -> entity.setFolder(mapper.toFolder(node));
            default -> entity.setSmartLink(mapper.toSmartLink(node));
        }
        within(ChangeSink.Origin.ofSpace(node.path("spaceId").asString("")),
                () -> emit(entity.build(), source, cursor));
    }

    /**
     * Re-reads one group and its members ({@code group:<id>/member/<account id>}).
     *
     * @param id the group id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (400 or 404 when the group is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void rereadGroup(String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        Group group = ConfluenceMapper.toGroup(client.get("/rest/api/group/by-id", Map.of("id", id)));
        emitGroup(group, true, source, cursor);
    }

    /**
     * Emits the members of a group, then the group with the completeness of
     * that read. The members are not read when the group itself was not.
     *
     * @return the account ids of the members read
     */
    private Set<String> emitGroup(Group group, boolean groupRead, ChangeSource source,
            String changeCursor) throws IOException, InterruptedException {
        Set<String> memberIds = new HashSet<>();
        boolean complete = groupRead;
        if (complete) {
            SecurityRead<List<JsonNode>> members = walkOffsets(
                    "/rest/api/group/" + group.getId() + "/membersByGroupId", "group members");
            complete = members.complete();
            for (JsonNode node : members.value()) {
                User user = mapper.toUser(node);
                emit(entity("group:" + group.getId() + "/member/" + user.getAccountId())
                        .setGroupMember(GroupMember.newBuilder().setGroupId(group.getId())
                                .setUser(user))
                        .build(), source, changeCursor);
                memberIds.add(user.getAccountId());
            }
        }
        emit(entity(group.getId()).setGroup(group).setSecurityCompleteness(completeness(complete))
                .build(), source, changeCursor);
        return memberIds;
    }

    private void crawlPage(JsonNode node, ChangeSource source, String changeCursor,
            Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt)
            throws IOException, InterruptedException {
        Page page = mapper.toPage(node);
        within(ChangeSink.Origin.ofSpace(page.getSpaceId()), () -> {
            AclCompleteness security = crawlSecurity("pages", "page", page.getId(),
                    page.getSpaceId(), source, changeCursor, counts);
            emit(entity(page.getId()).setPage(page).setSecurityCompleteness(security).build(), source,
                    changeCursor);
            count(counts, "page");
            CommentIds comments = crawlComments("/api/v2/pages/" + page.getId(), source,
                    changeCursor, counts);
            List<String> attachments = crawlSubEntities("/api/v2/pages/" + page.getId(),
                    "page:" + page.getId(), source, changeCursor, counts);
            observe(p -> p.children(page.getId(), comments.footer(), comments.inline(), attachments,
                    true, false));
            crawlTreeChildren("pages", page.getId(), page.getSpaceId(), source, changeCursor, counts,
                    seenTree, stopAt);
        });
    }

    private void crawlBlogPost(JsonNode node, ChangeSource source, String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        BlogPost blogPost = mapper.toBlogPost(node);
        within(ChangeSink.Origin.ofSpace(blogPost.getSpaceId()), () -> {
            AclCompleteness security = crawlSecurity("blogposts", "blogpost", blogPost.getId(),
                    blogPost.getSpaceId(), source, changeCursor, counts);
            emit(entity(blogPost.getId()).setBlogPost(blogPost).setSecurityCompleteness(security)
                    .build(), source, changeCursor);
            count(counts, "blogpost");
            CommentIds comments = crawlComments("/api/v2/blogposts/" + blogPost.getId(), source,
                    changeCursor, counts);
            List<String> attachments = crawlSubEntities("/api/v2/blogposts/" + blogPost.getId(),
                    "blogpost:" + blogPost.getId(), source, changeCursor, counts);
            observe(p -> p.children(blogPost.getId(), comments.footer(), comments.inline(),
                    attachments, true, false));
        });
    }

    /**
     * The ids of the root comments one crawl of a page or blog post listed.
     *
     * @param footer the footer comments
     * @param inline the inline comments, as the listing's default resolution statuses show them
     */
    private record CommentIds(List<String> footer, List<String> inline) {
    }

    /** Footer plus inline comments of one page or blog post; their ids. */
    private CommentIds crawlComments(String contentPath, ChangeSource source,
            String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        CommentIds ids = new CommentIds(new ArrayList<>(), new ArrayList<>());
        for (CommentKind commentKind : List.of(CommentKind.COMMENT_KIND_FOOTER,
                CommentKind.COMMENT_KIND_INLINE)) {
            String route = commentKind == CommentKind.COMMENT_KIND_FOOTER
                    ? "footer-comments" : "inline-comments";
            for (JsonNode node : listAll(contentPath + "/" + route,
                    Map.of("body-format", config.bodyFormat(),
                            "limit", String.valueOf(config.pageSize())))) {
                Comment comment = mapper.toComment(node, commentKind);
                emit(entity(comment.getId()).setComment(comment).build(), source, changeCursor);
                count(counts, "comment");
                (commentKind == CommentKind.COMMENT_KIND_FOOTER ? ids.footer() : ids.inline())
                        .add(comment.getId());
            }
        }
        return ids;
    }

    /**
     * Attachments (metadata only), labels and content properties of one page or blog post;
     * the ids of the attachments. A label is shared by every item that carries it, so its record is keyed
     * {@code <owner>/label/<labelId>}: one record per (item, label) pair keeps the
     * association and the entity ids unique within a run.
     */
    private List<String> crawlSubEntities(String contentPath, String owner, ChangeSource source,
            String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        int colon = owner.indexOf(':');
        return readWithin(origin().on(owner.substring(0, colon), owner.substring(colon + 1)),
                () -> readSubEntities(contentPath, owner, source, changeCursor, counts));
    }

    /** The reads and records of {@link #crawlSubEntities}. */
    private List<String> readSubEntities(String contentPath, String owner, ChangeSource source,
            String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        List<String> attachments = new ArrayList<>();
        for (JsonNode node : listAll(contentPath + "/attachments",
                Map.of("limit", String.valueOf(config.pageSize())))) {
            Attachment attachment = mapper.toAttachment(node);
            emit(entity(attachment.getId()).setAttachment(attachment).build(), source,
                    changeCursor);
            count(counts, "attachment");
            attachments.add(attachment.getId());
        }
        for (JsonNode node : listAll(contentPath + "/labels",
                Map.of("limit", String.valueOf(config.pageSize())))) {
            Label label = mapper.toLabel(node);
            emit(entity(owner + "/label/" + label.getId()).setLabel(label).build(), source, changeCursor);
            count(counts, "label");
        }
        for (JsonNode node : listAll(contentPath + "/properties",
                Map.of("limit", String.valueOf(config.pageSize())))) {
            ContentProperty property = mapper.toContentProperty(node);
            emit(entity(property.getId()).setContentProperty(property).build(), source,
                    changeCursor);
            count(counts, "content_property");
        }
        return attachments;
    }


    // ======================================================================
    // SECURITY TRIMMING AND THE NON-PAGE CONTENT TREE
    // ======================================================================

    /**
     * Space permission assignments and role assignments of one space.
     *
     * @return whether both lists were read in full
     */
    private AclCompleteness crawlSpaceSecurity(Space space, ChangeSource source,
            String changeCursor, Map<String, Long> counts) throws IOException, InterruptedException {
        if (!security) {
            return AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED;
        }
        return readWithin(ChangeSink.Origin.ofSpace(space.getId()),
                () -> readSpaceSecurity(space, source, changeCursor, counts));
    }

    /** The reads and records of {@link #crawlSpaceSecurity}. */
    private AclCompleteness readSpaceSecurity(Space space, ChangeSource source,
            String changeCursor, Map<String, Long> counts) throws IOException, InterruptedException {
        String owner = "space:" + space.getId();
        SpaceAccess.Builder access = SpaceAccess.newBuilder().setSpaceId(space.getId());
        Map<String, String> limit = Map.of("limit", String.valueOf(config.pageSize()));
        SecurityRead<List<JsonNode>> permissions = listSecurity(
                "/api/v2/spaces/" + space.getId() + "/permissions", limit, "space permissions");
        for (JsonNode node : permissions.value()) {
            SpacePermissionAssignment assignment = mapper.toSpacePermissionAssignment(node);
            if (assignment.getPrincipal().getType() == SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_GROUP) {
                groupIds.add(assignment.getPrincipal().getId());
            } else if (assignment.getPrincipal().getType()
                    == SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_USER) {
                accountIds.add(assignment.getPrincipal().getId());
            }
            String identity = !assignment.getId().isEmpty() ? assignment.getId()
                    : wire(assignment.getPrincipal().getType().name(), "SPACE_PERMISSION_PRINCIPAL_TYPE_")
                            + "/" + assignment.getPrincipal().getId() + "/"
                            + wire(assignment.getOperation().getKey().name(), "SPACE_PERMISSION_OPERATION_KEY_")
                            + "/" + wire(assignment.getOperation().getTargetType().name(),
                                    "SPACE_PERMISSION_OPERATION_TARGET_TYPE_");
            emit(entity(owner + "/permission/" + identity)
                    .setSpacePermissionAssignment(assignment).build(), source, changeCursor);
            access.addPermissions(assignment);
            count(counts, "space_permission_assignment");
        }
        // Role-based-access tenants only; classic tenants answer 404 (not served).
        SecurityRead<List<JsonNode>> roles = listSecurity(
                "/api/v2/spaces/" + space.getId() + "/role-assignments", limit,
                "space role assignments");
        for (JsonNode node : roles.value()) {
            SpaceRoleAssignment assignment = mapper.toSpaceRoleAssignment(node);
            if (assignment.getPrincipal().getPrincipalType() == PrincipalType.PRINCIPAL_TYPE_GROUP) {
                groupIds.add(assignment.getPrincipal().getPrincipalId());
            } else if (assignment.getPrincipal().getPrincipalType() == PrincipalType.PRINCIPAL_TYPE_USER) {
                accountIds.add(assignment.getPrincipal().getPrincipalId());
            }
            emit(entity(owner + "/role-assignment/" + assignment.getRoleId() + "/"
                    + wire(assignment.getPrincipal().getPrincipalType().name(), "PRINCIPAL_TYPE_")
                    + "/" + assignment.getPrincipal().getPrincipalId())
                    .setSpaceRoleAssignment(assignment).build(), source, changeCursor);
            access.addRoleAssignments(assignment);
            count(counts, "space_role_assignment");
        }
        AclCompleteness completeness = completeness(permissions.complete() && roles.complete());
        emit(entity(owner + "/access").setSpaceAccess(access).setSecurityCompleteness(completeness).build(),
                source, changeCursor);
        return completeness;
    }

    /**
     * Direct permissions and restriction state of one page, blog post,
     * whiteboard, database or folder. The restriction-state record is
     * emitted on every call, after the permission entries and even when
     * its route failed, as the owner's per-run {@link AclCompleteness}
     * marker; a failed read leaves its state UNSPECIFIED.
     *
     * @param segment the v2 route segment ({@code pages}, ...)
     * @param kind the entity-id owner prefix ({@code page}, ...)
     * @param spaceId the space the owner is in
     * @return whether every security read of the owner was complete
     */
    private AclCompleteness crawlSecurity(String segment, String kind, String id,
            String spaceId, ChangeSource source, String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        if (!security) {
            return AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED;
        }
        return readWithin(ChangeSink.Origin.ofSpace(spaceId).on(kind, id),
                () -> readSecurity(segment, kind, id, spaceId, source, changeCursor, counts));
    }

    /** The reads and records of {@link #crawlSecurity}. */
    private AclCompleteness readSecurity(String segment, String kind, String id,
            String spaceId, ChangeSource source, String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        String owner = kind + ":" + id;
        OwnerRead read = readOwner(segment, id);
        for (ContentPermission permission : read.permissions()) {
            String principalId = permission.getPrincipal().getPrincipalId();
            if (permission.getPrincipal().getPrincipalType()
                    == ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP) {
                groupIds.add(principalId);
            } else if (permission.getPrincipal().getPrincipalType()
                    == ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER) {
                accountIds.add(principalId);
            }
            emit(entity(owner + "/permission/"
                    + wire(permission.getOperation().name(), "CONTENT_PERMISSION_OPERATION_") + "/"
                    + wire(permission.getPrincipal().getPrincipalType().name(),
                            "CONTENT_PERMISSION_PRINCIPAL_TYPE_")
                    + "/" + principalId)
                    .setContentPermission(permission).build(), source, changeCursor);
            count(counts, "content_permission");
        }
        AclCompleteness completeness = completeness(read.complete());
        emit(entity(owner + "/restriction-state").setRestrictionState(read.state())
                .setSecurityCompleteness(completeness).build(), source, changeCursor);
        count(counts, "restriction_state");
        crawlAccessChain(segment, kind, id, spaceId, source, changeCursor, counts);
        return completeness;
    }

    /**
     * The restriction state and direct permissions of one owner, read once
     * per run: a later call for the same owner waits for and shares the
     * first read.
     */
    private OwnerRead readOwner(String segment, String id) throws IOException, InterruptedException {
        CompletableFuture<OwnerRead> mine = new CompletableFuture<>();
        CompletableFuture<OwnerRead> first = ownerReads.putIfAbsent(segment + "/" + id, mine);
        if (first != null) {
            try {
                return first.get();
            } catch (ExecutionException e) {
                rethrow(e.getCause());
                throw new IllegalStateException(e.getCause());
            }
        }
        try {
            String path = "/api/v2/" + segment + "/" + id;
            SecurityRead<List<JsonNode>> permissions = listSecurity(path + "/permissions",
                    Map.of("limit", String.valueOf(config.pageSize())), "content permissions");
            SecurityRead<JsonNode> state = getSecurity(path + "/restriction-state", "restriction state");
            OwnerRead read = new OwnerRead(state.value() == null ? RestrictionState.getDefaultInstance()
                    : mapper.toRestrictionState(state.value()),
                    permissions.value().stream().map(mapper::toContentPermission).toList(),
                    permissions.complete() && state.complete());
            mine.complete(read);
            return read;
        } catch (IOException | InterruptedException | RuntimeException e) {
            mine.completeExceptionally(e);
            ownerReads.remove(segment + "/" + id, mine);
            throw e;
        }
    }

    /**
     * The owner chain of one content item: the item, then each ancestor
     * that can carry restrictions, nearest first, emitted as
     * {@code <kind>:<id>/access}. Blog posts have no tree, so their chain
     * is the item alone. A 4xx other than 404 on the ancestors read marks
     * the record UNAVAILABLE.
     */
    private void crawlAccessChain(String segment, String kind, String id, String spaceId,
            ChangeSource source, String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        ContentType type = contentType(kind);
        ContentAccessChain.Builder chain = ContentAccessChain.newBuilder().setSpaceId(spaceId);
        boolean complete = addOwner(chain, type, id);
        if (type != ContentType.CONTENT_TYPE_BLOG_POST) {
            List<JsonNode> ancestors = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            String path = "/api/v2/" + segment + "/" + id;
            while (path != null) {
                SecurityRead<JsonNode> read = getSecurity(path + "/ancestors",
                        Map.of("limit", String.valueOf(ANCESTORS_LIMIT)), "ancestors");
                complete &= read.complete();
                List<JsonNode> batch = new ArrayList<>();
                if (read.value() != null) {
                    ConfluenceClient.requireResults(read.value(), path + "/ancestors")
                            .forEach(batch::add);
                }
                ancestors.addAll(0, batch);
                path = null;
                if (batch.size() >= ANCESTORS_LIMIT) {
                    JsonNode top = batch.getFirst();
                    ContentType topType = contentType(top.path("type").asString(""));
                    String topId = top.path("id").asString("");
                    if (topType != null && !topId.isEmpty() && seen.add(topType + "/" + topId)) {
                        path = "/api/v2/" + segmentOf(topType) + "/" + topId;
                    }
                }
            }
            for (JsonNode ancestor : ancestors.reversed()) {
                ContentType ancestorType = contentType(ancestor.path("type").asString(""));
                String ancestorId = ancestor.path("id").asString("");
                if (ancestorType != null && ancestorType != ContentType.CONTENT_TYPE_BLOG_POST
                        && !ancestorId.isEmpty()) {
                    complete &= addOwner(chain, ancestorType, ancestorId);
                }
            }
        }
        emit(entity(kind + ":" + id + "/access").setAccessChain(chain)
                .setSecurityCompleteness(completeness(complete)).build(), source, changeCursor);
        count(counts, "access_chain");
    }

    /** Adds one owner with its security reads to {@code chain}; whether they were complete. */
    private boolean addOwner(ContentAccessChain.Builder chain, ContentType type, String id)
            throws IOException, InterruptedException {
        OwnerRead read = readOwner(segmentOf(type), id);
        chain.addOwners(ContentAccessOwner.newBuilder()
                .setContent(ContentRef.newBuilder().setType(type).setId(id))
                .setRestrictionState(read.state()).addAllPermissions(read.permissions()));
        return read.complete();
    }

    /** The content kind of a tree node type as the API names it; null for others (Smart Links). */
    private static ContentType contentType(String apiType) {
        return switch (apiType) {
            case "page" -> ContentType.CONTENT_TYPE_PAGE;
            case "blogpost" -> ContentType.CONTENT_TYPE_BLOG_POST;
            case "whiteboard" -> ContentType.CONTENT_TYPE_WHITEBOARD;
            case "database" -> ContentType.CONTENT_TYPE_DATABASE;
            case "folder" -> ContentType.CONTENT_TYPE_FOLDER;
            default -> null;
        };
    }

    /** The v2 route segment of a tree node kind. */
    private static String segmentOf(ContentType type) {
        return switch (type) {
            case CONTENT_TYPE_PAGE -> "pages";
            case CONTENT_TYPE_WHITEBOARD -> "whiteboards";
            case CONTENT_TYPE_DATABASE -> "databases";
            case CONTENT_TYPE_FOLDER -> "folders";
            case CONTENT_TYPE_BLOG_POST -> "blogposts";
            default -> throw new IllegalArgumentException("no owner route for " + type);
        };
    }

    /**
     * Every group of the site's group directory and every group a permission
     * named this run, each with its members
     * ({@code group:<id>/member/<account id>}), then each named user and each
     * member with the operations it may do in Confluence. A group the
     * directory lists is taken from the listing; a named group it does not
     * list is read by id, and emitted UNAVAILABLE when that read fails with a
     * 4xx other than 404. A directory the account may not list (a 4xx other
     * than 429) is logged at WARN and the named groups are still emitted.
     */
    private void crawlPrincipals(ChangeSource source, String changeCursor)
            throws IOException, InterruptedException {
        Map<String, JsonNode> listed = new java.util.TreeMap<>();
        for (JsonNode node : walkOffsets("/rest/api/group", "group directory").value()) {
            String id = node.path("id").asString("");
            if (!id.isEmpty()) {
                listed.put(id, node);
            }
        }
        Set<String> ids = new java.util.TreeSet<>(groupIds);
        ids.addAll(listed.keySet());
        Set<String> memberIds = new HashSet<>();
        for (String groupId : ids) {
            if (groupId.isEmpty()) {
                continue;
            }
            JsonNode node = listed.get(groupId);
            boolean read = node != null;
            if (node == null) {
                SecurityRead<JsonNode> byId = getSecurity("/rest/api/group/by-id",
                        Map.of("id", groupId), "group");
                node = byId.value();
                read = byId.complete() && node != null;
            }
            Group group = node == null ? Group.newBuilder().setId(groupId).build()
                    : ConfluenceMapper.toGroup(node);
            memberIds.addAll(emitGroup(group, read, source, changeCursor));
        }
        Set<String> users = new java.util.TreeSet<>(accountIds);
        users.addAll(memberIds);
        users.remove("");
        for (String accountId : users) {
            Map<String, String> query = new java.util.LinkedHashMap<>();
            query.put("accountId", accountId);
            query.put("expand", "operations");
            SecurityRead<JsonNode> read = getSecurity("/rest/api/user", query, "user");
            if (read.value() != null) {
                emit(entity(accountId).setUser(mapper.toUser(read.value())).build(), source, changeCursor);
            }
        }
    }

    /**
     * Walks a v1 offset-paged list ({@code start}/{@code limit}) until a
     * page shorter than the limit Confluence applied; a 4xx other than 429
     * keeps what was read and marks it incomplete.
     */
    private SecurityRead<List<JsonNode>> walkOffsets(String path, String what)
            throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        int pageSize = config.pageSize();
        for (int start = 0; ; ) {
            JsonNode page;
            try {
                page = client.getList(path, Map.of("start", String.valueOf(start),
                        "limit", String.valueOf(pageSize)));
            } catch (ConfluenceClient.ConfluenceApiException e) {
                if (!unserved(e)) {
                    throw e;
                }
                LOG.log(System.Logger.Level.WARNING, "{0} at {1} unavailable after {2} entries: HTTP {3}",
                        what, path, results.size(), e.status());
                return new SecurityRead<>(results, false);
            }
            JsonNode batch = page.path("results");
            batch.forEach(results::add);
            if (ConfluenceGrpcService.lastOffsetPage(page, pageSize)) {
                return new SecurityRead<>(results, true);
            }
            start += batch.size();
        }
    }

    /**
     * The non-page direct children of a tree node: each whiteboard,
     * database, folder or Smart Link is read, given its security data,
     * emitted (with its {@link AclCompleteness}) and, for databases,
     * its fields and entries, then descended into. Pages are skipped: the
     * space's page list already crawls them. When {@code stopAt} is set
     * (incremental), a node whose version is not newer than it is not
     * re-emitted and its database data is not re-read, but its security
     * data is and its children are still visited.
     */
    private void crawlTreeChildren(String segment, String id, String spaceId, ChangeSource source,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt)
            throws IOException, InterruptedException {
        within(ChangeSink.Origin.ofSpace(spaceId), () -> readTreeChildren(segment, id, spaceId, source,
                changeCursor, counts, seenTree, stopAt));
    }

    /** The reads and records of {@link #crawlTreeChildren}. */
    private void readTreeChildren(String segment, String id, String spaceId, ChangeSource source,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt)
            throws IOException, InterruptedException {
        for (JsonNode child : listAllOptional("/api/v2/" + segment + "/" + id + "/direct-children",
                Map.of("limit", String.valueOf(config.pageSize())), "direct children",
                this::treeIncomplete)) {
            String type = child.path("type").asString("");
            String childId = child.path("id").asString("");
            String childSegment = switch (type) {
                case "whiteboard" -> "whiteboards";
                case "database" -> "databases";
                case "folder" -> "folders";
                case "embed" -> "embeds";
                default -> null; // pages are crawled from the space list
            };
            if (childSegment == null || childId.isEmpty() || !seenTree.add(type + ":" + childId)) {
                continue;
            }
            JsonNode node = getOptional("/api/v2/" + childSegment + "/" + childId, type);
            if (node == null) {
                // What hangs below the node was not walked.
                treeIncomplete();
                continue;
            }
            observe(p -> p.treeItem(childId, ContentInventory.Kind.ofTreeType(type), spaceId));
            Timestamp modified = ConfluenceMapper.timestamp(
                    node.path("version").path("createdAt").asString(""));
            boolean changed = stopAt == null || modified == null || compare(modified, stopAt) > 0;
            // Smart Links have no restriction or permission routes.
            AclCompleteness security = "embed".equals(type)
                    ? AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED
                    : crawlSecurity(childSegment, type, childId, spaceId, source, changeCursor, counts);
            if (changed) {
                ConfluenceEntity.Builder entity = entity(childId).setSecurityCompleteness(security);
                switch (type) {
                    case "whiteboard" -> entity.setWhiteboard(mapper.toWhiteboard(node));
                    case "database" -> entity.setDatabase(mapper.toDatabase(node));
                    case "folder" -> entity.setFolder(mapper.toFolder(node));
                    default -> entity.setSmartLink(mapper.toSmartLink(node));
                }
                emit(entity.build(), source, changeCursor);
                count(counts, "embed".equals(type) ? "smart_link" : type);
                if ("database".equals(type)) {
                    crawlDatabaseData(childId, source, changeCursor, counts);
                }
            }
            crawlTreeChildren(childSegment, childId, spaceId, source, changeCursor, counts, seenTree,
                    stopAt);
        }
    }

    /** A listing or read of the tree below a content item was not served. */
    private void treeIncomplete() {
        observe(ContentInventory.Pass::treeIncomplete);
        sink.skipped(origin(), ChangeSink.Gap.TREE);
    }

    /** The field definitions and entries of one database (experimental upstream). */
    private void crawlDatabaseData(String databaseId, ChangeSource source, String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        String path = "/api/v2/databases/" + databaseId;
        String owner = "database:" + databaseId;
        Map<String, String> limit = Map.of("limit", String.valueOf(config.pageSize()));
        Runnable skipped = () -> sink.skipped(origin(), ChangeSink.Gap.DATABASE_DATA);
        for (JsonNode node : listAllOptional(path + "/fields", limit, "database fields", skipped)) {
            DatabaseField field = mapper.toDatabaseField(node);
            emit(entity(owner + "/field/" + field.getId()).setDatabaseFieldDefinition(field).build(),
                    source, changeCursor);
            count(counts, "database_field");
        }
        for (JsonNode node : listAllOptional(path + "/entries", limit, "database entries", skipped)) {
            DatabaseEntry entry = mapper.toDatabaseEntry(node);
            emit(entity(owner + "/entry/" + entry.getId()).setDatabaseEntry(entry).build(),
                    source, changeCursor);
            count(counts, "database_entry");
        }
    }

    /** An enum name's wire-ish form for an entity id: prefix stripped, lower-cased. */
    private static String wire(String enumName, String prefix) {
        String bare = enumName.startsWith(prefix) ? enumName.substring(prefix.length()) : enumName;
        return bare.toLowerCase(Locale.ROOT);
    }

    /** A 4xx other than 429: the tenant does not serve the route (or this item) to us. */
    private static boolean unserved(ConfluenceClient.ConfluenceApiException e) {
        return e.status() >= 400 && e.status() < 500 && e.status() != 429;
    }

    private static AclCompleteness completeness(boolean complete) {
        return complete ? AclCompleteness.ACL_COMPLETENESS_COMPLETE
                : AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE;
    }

    /**
     * A security read: what was read, and whether it is all of it.
     *
     * @param value the entries (or body) read; possibly partial
     * @param complete false when a 4xx other than 404 cut the read short
     */
    private record SecurityRead<T>(T value, boolean complete) {
    }

    /**
     * Walks a paged security list. A 404 on the first page means the
     * tenant does not serve the route: empty and complete. Any other 4xx
     * (on any page, or a 404 after the first) keeps what was read and
     * marks it incomplete, logged at WARN; 429 and 5xx still fail the crawl.
     */
    private SecurityRead<List<JsonNode>> listSecurity(String path, Map<String, String> query,
            String what) throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        String url = path;
        Map<String, String> params = query;
        CursorGuard guard = new CursorGuard(path);
        boolean first = true;
        while (url != null) {
            ConfluenceClient.ResultPage page;
            try {
                page = client.getPage(url, params);
            } catch (ConfluenceClient.ConfluenceApiException e) {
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
    private SecurityRead<JsonNode> getSecurity(String path, String what)
            throws IOException, InterruptedException {
        return getSecurity(path, Map.of(), what);
    }

    /** {@link #getSecurity(String, String)} with a query. */
    private SecurityRead<JsonNode> getSecurity(String path, Map<String, String> query, String what)
            throws IOException, InterruptedException {
        try {
            return new SecurityRead<>(client.get(path, query), true);
        } catch (ConfluenceClient.ConfluenceApiException e) {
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
    private List<JsonNode> listAllOptional(String path, Map<String, String> query, String what,
            Runnable notServed) throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        String url = path;
        Map<String, String> params = query;
        CursorGuard guard = new CursorGuard(path);
        boolean first = true;
        while (url != null) {
            ConfluenceClient.ResultPage page;
            try {
                page = client.getPage(url, params);
            } catch (ConfluenceClient.ConfluenceApiException e) {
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
    private JsonNode getOptional(String path, String what) throws IOException, InterruptedException {
        try {
            return client.get(path);
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404) {
                LOG.log(System.Logger.Level.INFO, "{0} not served at {1}: HTTP 404", what, path);
                return null;
            }
            throw e.reading(what, path);
        }
    }

    // ======================================================================
    // PLUMBING
    // ======================================================================

    private Map<String, String> spacesQuery() {
        Map<String, String> query = new TreeMap<>();
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("description-format", "view");
        if (config.hasSpaceAllowlist()) {
            query.put("keys", String.join(",", config.spaces()));
        }
        return query;
    }

    /** Walks a cursor-paginated list endpoint to exhaustion, following _links.next. */
    private List<JsonNode> listAll(String path, Map<String, String> query)
            throws IOException, InterruptedException {
        return listAll(path, query, new CursorGuard(path));
    }

    private List<JsonNode> listAll(String path, Map<String, String> query, CursorGuard guard)
            throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        String url = path;
        Map<String, String> params = query;
        while (url != null) {
            ConfluenceClient.ResultPage page = client.getPage(url, params);
            page.body().path("results").forEach(results::add);
            url = guard.check(page.nextUrl());
            params = Map.of();
        }
        return results;
    }

    /** A step of a pass. */
    private interface Step {
        void run() throws IOException, InterruptedException;
    }

    /** A step of a pass that answers with a value. */
    private interface Read<T> {
        T run() throws IOException, InterruptedException;
    }

    /** Runs {@code step} with {@code origin} as where its records sit. */
    private static void within(ChangeSink.Origin origin, Step step) throws IOException, InterruptedException {
        readWithin(origin, () -> {
            step.run();
            return null;
        });
    }

    /** Runs {@code read} with {@code origin} as where its records sit and returns its answer. */
    private static <T> T readWithin(ChangeSink.Origin origin, Read<T> read)
            throws IOException, InterruptedException {
        try {
            return ScopedValue.where(ORIGIN, origin).call(read::run);
        } catch (IOException | InterruptedException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static ChangeSink.Origin origin() {
        return ORIGIN.isBound() ? ORIGIN.get() : ChangeSink.Origin.NONE;
    }

    private void emit(ConfluenceEntity entity, ChangeSource source, String cursor) {
        emit(entity, source, cursor, null);
    }

    /** Emits an upsert; {@code modified} (may be null) becomes its {@code modified_at}. */
    private void emit(ConfluenceEntity entity, ChangeSource source, String cursor,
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
    private void emitDelete(ConfluenceEntity.Builder identity, ChangeSource source, String cursor,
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

    private static ConfluenceEntity.Builder entity(String entityId) {
        return ConfluenceEntity.newBuilder()
                .setEntityId(entityId)
                .setIngestedAt(timestamp(Instant.now()));
    }

    private static void count(Map<String, Long> counts, String kind) {
        counts.merge(kind, 1L, Long::sum);
    }

    private static Map<String, Long> sortedCounts(Map<String, Long> counts) {
        return new TreeMap<>(counts);
    }

    /** Timestamp comparison, seconds first (protobuf-java only, no Timestamps util). */
    private static int compare(Timestamp a, Timestamp b) {
        int bySeconds = Long.compare(a.getSeconds(), b.getSeconds());
        return bySeconds != 0 ? bySeconds : Integer.compare(a.getNanos(), b.getNanos());
    }

    private static String rfc3339(Timestamp timestamp) {
        if (timestamp == null) {
            return "";
        }
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos()).toString();
    }

    private static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }

    private static void awaitTermination(ExecutorService executor) throws InterruptedException {
        while (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
            // keep waiting; virtual-thread tasks are short-lived HTTP reads
        }
    }

    private static void rethrow(Throwable t) throws IOException, InterruptedException {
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
