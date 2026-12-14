package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.sync.v1.AclCompleteness;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.ConfluenceClient.CursorGuard;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static ai.pipestream.confluence.ProtoTime.timestamp;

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
 *
 * <p>This class runs the passes and sweeps each space. The steps of a pass live in their own
 * classes over the state {@link CrawlerBase} shares: {@link ContentCrawl} (the walk of pages and
 * blog posts), {@link SecurityCrawl}, {@link PrincipalCrawl}, {@link CqlChangeCrawl},
 * {@link ItemReread} (one item by id) and {@link InventoryReconcile} (deletes by absence).</p>
 */
public final class ConfluenceCrawler extends CrawlerBase {

    /**
     * How far before the start of a pass its resume cursor is set. It covers
     * the difference between this host's clock and Confluence's, and an edit
     * that a list call does not show yet although its timestamp has passed.
     */
    public static final Duration CURSOR_OVERLAP = Duration.ofMinutes(5);

    private final SecurityCrawl securityCrawl;
    private final PrincipalCrawl principalCrawl;
    private final CqlChangeCrawl cqlCrawl;
    private final ContentCrawl contentCrawl;
    private final ItemReread itemReread;
    private final InventoryReconcile inventoryReconcile;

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
        this(Shared.of(config, client, sink, clock, crawlWorkers));
    }

    private ConfluenceCrawler(Shared shared) {
        super(shared);
        this.securityCrawl = new SecurityCrawl(shared);
        this.principalCrawl = new PrincipalCrawl(shared);
        this.cqlCrawl = new CqlChangeCrawl(shared);
        this.contentCrawl = new ContentCrawl(shared, securityCrawl);
        this.itemReread = new ItemReread(shared, contentCrawl, principalCrawl, securityCrawl);
        this.inventoryReconcile = new InventoryReconcile(shared, itemReread);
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
        passState.inventory = Objects.requireNonNull(inventory, "inventory");
    }

    /**
     * Makes every later pass read no permission, restriction or ancestor
     * route and emit no security record; content records then carry no
     * security completeness. Groups, members and users are still read.
     */
    void withoutSecurity() {
        passState.security = false;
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
        inventoryReconcile.listWindow();
        principalCrawl.crawlPrincipals(ChangeSource.CHANGE_SOURCE_CRAWL, runId);
        inventoryReconcile.reconcile(ChangeSource.CHANGE_SOURCE_CRAWL, runId);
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
        Timestamp since = MapperSupport.timestamp(sinceRfc3339);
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
            cqlCrawl.crawlCqlChanges(spaces, since, sinceRfc3339);
        }
        inventoryReconcile.listWindow();
        principalCrawl.crawlPrincipals(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, sinceRfc3339);
        inventoryReconcile.reconcile(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, sinceRfc3339);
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

        AclCompleteness spaceSecurity = securityCrawl.crawlSpaceSecurity(space, source, changeCursor, counts);
        emit(entity(space.getId()).setSpace(space).setSecurityCompleteness(spaceSecurity).build(),
                source, changeCursor);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            executor.submit(() -> {
                try {
                    contentCrawl.crawlContent(space, "page", source, stopAt, changeCursor, counts, seenTree);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            executor.submit(() -> {
                try {
                    contentCrawl.crawlContent(space, "blogpost", source, stopAt, changeCursor, counts,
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
                            SpaceProperty property = ContentMetadataMapper.toSpaceProperty(node);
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
        itemReread.reread(blogPost, id, source, cursor);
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
        itemReread.rereadSpace(id, source, cursor);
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
        itemReread.readOne(kind, id);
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
        itemReread.readAccess(ownerKind, ownerId);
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
        return itemReread.labelId(ownerKind, ownerId, name);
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
        itemReread.rereadTreeItem(type, id, source, cursor);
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
        principalCrawl.rereadGroup(id, source, cursor);
    }
}
