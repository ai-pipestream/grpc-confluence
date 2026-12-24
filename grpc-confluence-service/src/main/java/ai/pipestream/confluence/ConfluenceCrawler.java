package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.v1.SpaceSweep;
import ai.pipestream.integration.v1.AclCompleteness;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.Serial;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static ai.pipestream.confluence.ProtoTime.timestamp;

/**
 * Crawls a Confluence site into a {@link ChangeSink}. A full or incremental pass lists the spaces
 * in scope, sweeps the pages and blog posts of each with what hangs on them and their security
 * data, then emits the principals and the deletes by absence, and returns a resume cursor.
 *
 * <p>This class runs the passes and sweeps each space. The steps of a pass live in their own
 * classes over the state {@link CrawlerBase} shares: {@link ContentCrawl} (the walk of pages and
 * blog posts), {@link SecurityCrawl}, {@link PrincipalCrawl}, {@link CqlChangeCrawl},
 * and {@link ItemReread} (one item by id). Why cursors, the CQL step and security data work as
 * they do is in {@code docs/design/crawl.md}.</p>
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
     * Makes every later pass with security list the access of the items of each space, and an
     * incremental one read again only that which differs from what the pass before saw. The sink is
     * told what to keep for the next pass ({@link ChangeSink#accessRead}).
     *
     * @param salt digest of what the passes read of an item
     * @param digests what the pass before kept, by space id; a space without an entry is read whole
     */
    void comparingAccess(ByteString salt, Map<String, ByteString> digests) {
        passState.knownAccess = new KnownAccess(salt, Map.copyOf(digests));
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
        return crawl(spacesInScope(), Map.of(), resume);
    }

    /**
     * A full crawl, as {@link #crawl()}, of spaces the caller listed.
     *
     * @param spaces the spaces
     * @return the resume cursor
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    String crawl(List<Space> spaces) throws IOException, InterruptedException {
        return crawl(spaces, Map.of());
    }

    /**
     * A full crawl, as {@link #crawl()}, of spaces the caller listed, that goes on with the sweeps
     * earlier passes began.
     *
     * @param spaces the spaces
     * @param sweeps where the sweep of a space goes on, by space id
     * @return the resume cursor
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    String crawl(List<Space> spaces, Map<String, SpaceSweep> sweeps) throws IOException, InterruptedException {
        return crawl(spaces, sweeps, passCursor());
    }

    private String crawl(List<Space> spaces, Map<String, SpaceSweep> sweeps, Timestamp resume)
            throws IOException, InterruptedException {
        passState.unread = new Unread(clock.instant());
        boolean swept = false;
        String runId = UUID.randomUUID().toString();
        groupIds.clear();
        accountIds.clear();
        ownerReads.clear();
        passState.access.clear();
        fullyCrawled.clear();
        for (Space space : spaces) {
            crawlSpace(space, runId, ChangeSource.CHANGE_SOURCE_CRAWL, null, runId, resume,
                    sweeps.get(space.getId()));
            swept = true;
        }
        principalCrawl.crawlPrincipals(ChangeSource.CHANGE_SOURCE_CRAWL, runId);
        return swept ? rfc3339(resume) : "";
    }

    /**
     * An incremental pass: emits in full the pages and blog posts (and what hangs on them)
     * modified after {@code sinceRfc3339}, walking the v2 lists newest first and stopping at the
     * cursor, and reads the security data of every owner in scope again. See
     * {@code docs/design/crawl.md} ("Incremental passes and the CQL step").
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
     * An incremental pass, as {@link #crawlIncremental(String)}, and with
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
        Timestamp resume = passCursor();
        return crawlIncremental(spacesInScope(), sinceRfc3339, cqlChangeStep, new Unread(clock.instant()), resume);
    }

    /**
     * An incremental pass, as {@link #crawlIncremental(String, boolean)}, of spaces the caller
     * listed, that also reads the due items of {@code unread} again, changed or not, with what
     * hangs on each.
     *
     * @param spaces the spaces
     * @param sinceRfc3339 the cursor a previous pass returned (an RFC3339 timestamp)
     * @param cqlChangeStep whether to run the CQL step
     * @param unread the items earlier passes could not read; the pass takes out each one it reads
     * @return the new cursor
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    String crawlIncremental(List<Space> spaces, String sinceRfc3339, boolean cqlChangeStep, Unread unread)
            throws IOException, InterruptedException {
        return crawlIncremental(spaces, sinceRfc3339, cqlChangeStep, unread, passCursor());
    }

    private String crawlIncremental(List<Space> spaces, String sinceRfc3339, boolean cqlChangeStep, Unread unread,
            Timestamp resume) throws IOException, InterruptedException {
        Objects.requireNonNull(sinceRfc3339, "sinceRfc3339");
        passState.unread = Objects.requireNonNull(unread, "unread");
        Timestamp since = MapperSupport.timestamp(sinceRfc3339);
        groupIds.clear();
        accountIds.clear();
        ownerReads.clear();
        passState.access.clear();
        fullyCrawled.clear();
        Map<String, Instant> started = new HashMap<>();
        for (Space space : spaces) {
            started.put(space.getId(), clock.instant());
            crawlSpace(space, UUID.randomUUID().toString(),
                    ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, since, sinceRfc3339, resume, null);
            if (!cqlChangeStep) {
                endSpace(space, sinceRfc3339, started.get(space.getId()), resume);
            }
        }
        if (cqlChangeStep) {
            cqlCrawl.crawlCqlChanges(spaces, since, sinceRfc3339);
            for (Space space : spaces) {
                endSpace(space, sinceRfc3339, started.get(space.getId()), resume);
            }
        }
        principalCrawl.crawlPrincipals(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, sinceRfc3339);
        return rfc3339(resume);
    }

    /** Reads the due comments and attachments no pass could read, the last an incremental pass reads of a space. */
    private void endSpace(Space space, String changeCursor, Instant started, Timestamp resume)
            throws IOException, InterruptedException {
        itemReread.readUnread(space.getId(), ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL, changeCursor);
        keepAccess(space.getId());
        sink.spaceRead(space.getId(), rfc3339(resume), started, clock.instant());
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
        return SpaceListing.list(config, client, mapper);
    }

    /**
     * Confluence did not return every space of the allowlist: a key is
     * misspelled (keys match exactly, including case), the space is gone, or
     * the credentials cannot see it.
     */
    public static final class SpacesNotFoundException extends IOException {
        /** Serialization identifier. */
        @Serial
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
     * {@code resume}, the cursor of the whole pass, or that of the sweep
     * {@code goesOn} when it goes on with one; when Confluence no longer
     * takes the cursors of that one, the space is swept from the start. The
     * request budget the client used during the sweep is logged when it ends.
     */
    private void crawlSpace(Space space, String runId, ChangeSource source, Timestamp stopAt,
            String changeCursor, Timestamp resume, SpaceSweep goesOn) throws IOException, InterruptedException {
        RequestUsage usage = client.measure();
        try {
            SpaceSweep fresh = SpaceSweep.newBuilder().setStartedAt(timestamp(clock.instant())).setSince(resume)
                    .build();
            try {
                if (goesOn == null) {
                    // What a sweep that goes on read before may have changed since, so it keeps no digests.
                    listAccess(space);
                }
                sweepSpace(space, runId, source, stopAt, changeCursor, goesOn == null ? fresh : goesOn);
            } catch (SweepProgress.ExpiredException e) {
                LOG.log(System.Logger.Level.WARNING, "space {0} is swept from the start: {1}", space.getKey(),
                        e.getMessage());
                sink.startedOver(space.getId());
                listAccess(space);
                sweepSpace(space, runId, source, stopAt, changeCursor, fresh);
            }
        } finally {
            usage.close();
            LOG.log(System.Logger.Level.INFO, "space {0} sweep: {1} requests, at most {2} in "
                    + "flight, {3} answered 429, {4} ms waited for the request budget",
                    space.getKey(), String.valueOf(usage.requests()),
                    String.valueOf(usage.peakInFlight()), String.valueOf(usage.throttled()),
                    String.valueOf(usage.waited().toMillis()));
        }
    }

    /** Lists the access of a space for the pass, when the passes compare it. */
    private void listAccess(Space space) throws IOException, InterruptedException {
        KnownAccess known = passState.knownAccess;
        if (known == null || !passState.security) {
            return;
        }
        AccessListing.read(client, space, config.pageSize(), known.salt(),
                known.digests().getOrDefault(space.getId(), ByteString.EMPTY)).ifPresent(access -> {
                    passState.access.put(space.getId(), access);
                    groupIds.addAll(access.groupIds());
                    accountIds.addAll(access.accountIds());
                });
    }

    /** Tells the sink what the next pass compares the access of a space with. */
    private void keepAccess(String spaceId) {
        AccessListing access = passState.access.remove(spaceId);
        if (access != null) {
            sink.accessRead(spaceId, access.digests());
        }
    }

    /** The sweep {@link #crawlSpace} measures. */
    private void sweepSpace(Space space, String runId, ChangeSource source, Timestamp stopAt,
            String changeCursor, SpaceSweep sweep) throws IOException, InterruptedException {
        SweepProgress progress = source != ChangeSource.CHANGE_SOURCE_CRAWL ? null
                : new SweepProgress(sweep, at -> sink.progress(space.getId(), at.toBuilder()
                        .clearGroupIds().addAllGroupIds(new TreeSet<>(groupIds))
                        .clearAccountIds().addAllAccountIds(new TreeSet<>(accountIds)).build()));
        groupIds.addAll(sweep.getGroupIdsList());
        accountIds.addAll(sweep.getAccountIdsList());
        Map<String, Long> counts = new ConcurrentHashMap<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        // The walk of the tree leaves out the unread items: those due are read on their own, the others later.
        Set<String> seenTree = ConcurrentHashMap.newKeySet();
        passState.unread.of(space.getId(), ContentCrawl.TREE_KINDS)
                .forEach(item -> seenTree.add(ContentCrawl.treeKey(item)));

        AclCompleteness spaceSecurity = securityCrawl.crawlSpaceSecurity(space, source, changeCursor, counts);
        emit(entity(space.getId()).setSpace(space).setSecurityCompleteness(spaceSecurity).build(),
                source, changeCursor);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            executor.submit(() -> {
                try {
                    contentCrawl.crawlContent(space, "page", source, stopAt, changeCursor, counts, seenTree,
                            progress == null ? null : progress.pages());
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            executor.submit(() -> {
                try {
                    contentCrawl.crawlContent(space, "blogpost", source, stopAt, changeCursor, counts,
                            seenTree, progress == null ? null : progress.blogPosts());
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            executor.submit(() -> {
                try {
                    contentCrawl.readChangedTree(space.getId(), source, stopAt, changeCursor, counts, seenTree);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            executor.submit(() -> {
                try {
                    contentCrawl.readUnreadTree(space.getId(), source, changeCursor, counts, seenTree);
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
                    .setCursor(rfc3339(sweep.getSince()))
                    .setStartedAt(sweep.getStartedAt())
                    .setCompletedAt(timestamp(clock.instant()))
                    .build();
            ConfluenceValidator.create().requireValid(snapshot);
            keepAccess(space.getId());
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
