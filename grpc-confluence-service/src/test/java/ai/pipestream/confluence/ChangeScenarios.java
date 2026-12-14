package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.sync.v1.AclCompleteness;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import com.google.protobuf.Timestamp;

/**
 * Every step of a {@code ConfluenceChangeService.WatchChanges} run fed by the
 * Forge event queue, shared by the live recording and the replay. Each step's
 * REST and queue exchanges are saved under its id.
 */
final class ChangeScenarios {

    /** How long a live step waits for Forge to queue an event. */
    static final Duration EVENT_WAIT = Duration.ofMinutes(6);
    /** How long a live step waits for an event whose delivery is not known; none ends the step as LOST. */
    static final Duration UNSURE_WAIT = Duration.ofMinutes(3);
    /** How long a step waits for a drain or a streamed change. */
    static final Duration STREAM_WAIT = Duration.ofMinutes(2);
    /** How long a step waits for one pass of a stream. */
    static final Duration PASS_WAIT = Duration.ofMinutes(5);
    /** Most passes a step runs while the site's search index or listings catch up. */
    private static final int MAX_PASSES = 12;
    private static final Duration PASS_PAUSE = Duration.ofSeconds(10);
    /** Page updates queued at once by the backlog step; more than one take answers. */
    static final int BACKLOG = 105;
    /** How long the Forge app keeps an uncollected event. */
    static final Duration EVENT_TTL = Duration.ofDays(7);
    /** How long after its expiry Forge may still answer an event. */
    static final Duration EXPIRY_LAG = Duration.ofHours(48);
    /** Set to {@code 1} for the live step that adds the caller to the throwaway group and removes it. */
    static final String ENV_GROUP_MEMBER = "CONFLUENCE_LIVE_CHANGES_GROUP_MEMBER";
    private static final long CALL_DEADLINE_SECONDS = 120;
    private static final int MAX_BACKLOG_DRAINS = 40;
    private static final String TREE_COPY_PREFIX = "Copy of ";
    /** How the name of every live run, and so of its throwaway group, starts. */
    static final String RUN_PREFIX = "pipestream-live-change-";
    /** Most reads of a group or its members while a write to it is not yet read back. */
    private static final int GROUP_READS = 60;
    private static final Duration GROUP_READ_PAUSE = Duration.ofSeconds(3);

    /** Where queued events come from: live waits for Forge, replay does nothing. */
    interface Events {
        /** Live: waits until an event matching {@code match} is queued, at most {@link #EVENT_WAIT}. */
        default void await(Predicate<ConfluenceEvent> match) throws Exception {
            await(match, EVENT_WAIT);
        }

        /** Live: waits until an event matching {@code match} is queued, at most {@code wait}. */
        void await(Predicate<ConfluenceEvent> match, Duration wait) throws Exception;

        /** Live: waits until at least {@code count} events are queued. */
        void awaitQueued(int count) throws Exception;

        /** Live: sleeps; replay: returns at once. */
        void pause(Duration time) throws InterruptedException;
    }

    /** One step body; answers the detail of a PASS. */
    @FunctionalInterface
    interface Body {
        String run() throws Exception;
    }

    /** One step. */
    record Scenario(String id, String label, Body body) {
    }

    /** Ends a step as LOST: Forge never delivered the event the step waits for. */
    static final class Lost extends Exception {
        private static final long serialVersionUID = 1L;

        Lost(String reason) {
            super(reason);
        }
    }

    /** One report row. */
    record Row(String id, String label, String outcome, String detail) {
    }

    /** Ends a step as SKIPPED with a reason. */
    static final class Skip extends Exception {
        private static final long serialVersionUID = 1L;

        Skip(String reason) {
            super(reason);
        }
    }

    /** What drains took and streamed. */
    private record Drained(List<ForgeEventQueue.Queued> taken, List<WatchChangesResponse> streamed) {
    }

    /** A content tree item whose restrictions the run changes. */
    private enum Item {
        FOLDER("folder", ContentType.CONTENT_TYPE_FOLDER,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_FOLDER),
        WHITEBOARD("whiteboard", ContentType.CONTENT_TYPE_WHITEBOARD,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_WHITEBOARD),
        DATABASE("database", ContentType.CONTENT_TYPE_DATABASE,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_DATABASE),
        SMART_LINK("Smart Link", ContentType.CONTENT_TYPE_SMART_LINK,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_EMBED);

        private final String kind;
        private final ContentType type;
        private final ConfluenceEventObject object;

        Item(String kind, ContentType type, ConfluenceEventObject object) {
            this.kind = kind;
            this.type = type;
            this.object = object;
        }
    }

    private final ManagedChannel channel;
    private final ConfluenceServiceGrpc.ConfluenceServiceBlockingStub confluence;
    private final ConfluenceChangeServiceGrpc.ConfluenceChangeServiceStub changes;
    private final ConfluenceChangeGrpcService service;
    private final String spaceKey;
    private final String ownSpaceKey;
    private final String run;
    private final Events events;
    private final WatchedChanges watched;
    private final ForgeEventQueue queue;
    private final ConfluenceChangeGrpcService second;
    private final WatchedChanges secondWatched;
    private final ConfluenceChangeGrpcService passes;
    private final ExchangeTape tape;
    private final List<Row> rows = new ArrayList<>();
    private final List<Runnable> cleanups = new ArrayList<>();
    private final Map<String, ForgeEventQueue.Queued> allTaken = new LinkedHashMap<>();
    private final Map<Item, String> items = new EnumMap<>(Item.class);
    private final Set<Item> restricted = EnumSet.noneOf(Item.class);
    private final Set<Item> unrestricted = EnumSet.noneOf(Item.class);
    private final boolean memberSteps;

    private Context.CancellableContext watch;
    private Context.CancellableContext secondWatch;
    private Space space;
    private Page page;
    private Page parent;
    private Page backlogPage;
    private Comment comment;
    private Attachment attachment;
    private BlogPost blog;
    private Space ownSpace;
    private Drained createdDrain;
    private boolean restored;
    private String copyId;
    private boolean archived;
    private String treeCopyId;
    private String groupId;
    private boolean groupDeleted;
    private final String groupName;
    private final String labelName;
    private Label label;
    private boolean labelRemoved;
    private int attachmentVersion;
    private boolean blogRestricted;
    private boolean blogUnrestricted;
    private boolean blogRestored;
    private Page liveDoc;
    private boolean rolesSet;
    private boolean roleChanged;
    private Page sibling;
    private Page keptPage;
    private Page purgedPage;
    private Page trashedPage;
    private Comment keptComment;
    private Comment removedComment;
    private Attachment keptAttachment;
    private Attachment removedAttachment;
    private String removedFolderId;
    private String passCursor;
    private boolean absenceChecked;
    private boolean absenceDeleted;

    /**
     * The steps of one run.
     *
     * @param channel the channel to the service under test
     * @param service the change service behind the channel
     * @param spaceKey the space the run writes in
     * @param run the name of the run, unique to it
     * @param memberSteps whether the run adds the caller to its throwaway group
     * @param events where queued events come from
     * @param queue the event queue of {@code service}
     * @param second a second change service that collects from the same queue
     * @param passes a change service without an event queue, for the steps that run passes
     * @param tape the tape the exchanges go through
     */
    ChangeScenarios(ManagedChannel channel, ConfluenceChangeGrpcService service, String spaceKey,
            String run, boolean memberSteps, Events events, ForgeEventQueue queue,
            ConfluenceChangeGrpcService second, ConfluenceChangeGrpcService passes,
            ExchangeTape tape) {
        this.channel = channel;
        this.memberSteps = memberSteps;
        this.groupName = run + "-group";
        this.labelName = "lc-" + run.substring(run.length() - 8).toLowerCase(Locale.ROOT);
        this.passes = passes;
        this.tape = tape;
        this.confluence = ConfluenceServiceGrpc.newBlockingStub(channel);
        this.changes = ConfluenceChangeServiceGrpc.newStub(channel);
        this.service = service;
        this.spaceKey = spaceKey;
        this.ownSpaceKey = "LC" + run.substring(run.length() - 8).toUpperCase(Locale.ROOT);
        this.run = run;
        this.events = events;
        this.watched = new WatchedChanges(service);
        this.queue = queue;
        this.second = second;
        this.secondWatched = new WatchedChanges(second);
    }

    /** Every step, in run order. */
    List<Scenario> all() {
        ConfluenceEventObject pageObject = ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE;
        ConfluenceEventObject blogObject = ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST;
        return List.of(
                new Scenario("01-watch-start", "WatchChanges (open, first drain)", this::watchStart),
                new Scenario("02-create-pages", "CreatePage (with a task, and a parent)",
                        this::createPages),
                new Scenario("03-created-event", "page created event resolved", () -> contentEvent(
                        pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, 1)),
                new Scenario("04-event-expiry", "queued event expires 7 days after it happened",
                        this::eventExpiry),
                new Scenario("05-update-page", "UpdatePage", this::updatePage),
                new Scenario("06-updated-event", "page updated event resolved", () -> contentEvent(
                        pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, 2)),
                new Scenario("06a-add-label", "AddLabels (page)", this::addLabel),
                new Scenario("06b-label-added-event", "label added event resolved",
                        this::labelAddedEvent),
                new Scenario("06c-remove-label", "RemoveLabel (page)", this::removeLabel),
                new Scenario("06d-label-removed-event", "label removed event resolved",
                        this::labelRemovedEvent),
                new Scenario("07-move-page", "UpdatePage (new parent)", this::movePage),
                new Scenario("08-moved-event", "page moved event resolved", this::movedEvent),
                new Scenario("08m-move-before", "MovePage (before a page, under its parent)",
                        this::moveBefore),
                new Scenario("08n-move-before-event", "page moved event resolved (move with a position)",
                        this::moveBeforeEvent),
                new Scenario("08o-move-after", "MovePage (after its sibling)", this::moveAfter),
                new Scenario("08p-reordered-event", "children reordered event resolved",
                        this::reorderedEvent),
                new Scenario("08a-copy-page", "CopyPage", this::copyPage),
                new Scenario("08b-copied-event", "page copied event resolved", this::copiedEvent),
                new Scenario("08c-archive-copy", "ArchivePages", this::archiveCopy),
                new Scenario("08d-archived-event", "page archived event resolved", this::archivedEvent),
                new Scenario("08e-update-archived", "UpdatePage (archived page) is refused",
                        this::updateArchived),
                new Scenario("08f-copy-hierarchy", "CopyPageHierarchy", this::copyHierarchy),
                new Scenario("08g-hierarchy-copied-event", "copied page tree event resolved",
                        this::hierarchyCopiedEvent),
                new Scenario("09-create-comment", "CreateFooterComment", this::createComment),
                new Scenario("10-comment-created-event", "comment created event resolved",
                        () -> commentEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, 1)),
                new Scenario("11-update-comment", "UpdateFooterComment", this::updateComment),
                new Scenario("12-comment-updated-event", "comment updated event resolved",
                        () -> commentEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, 2)),
                new Scenario("13-delete-comment", "DeleteFooterComment", this::deleteComment),
                new Scenario("14-comment-deleted-event", "comment deleted event resolved",
                        this::commentDeletedEvent),
                new Scenario("15-upload-attachment", "UploadAttachment", this::uploadAttachment),
                new Scenario("16-attachment-created-event", "attachment created event resolved",
                        this::attachmentCreatedEvent),
                new Scenario("16a-update-attachment", "UploadAttachment (new version of the file)",
                        this::updateAttachment),
                new Scenario("16b-attachment-updated-event", "attachment updated event resolved",
                        this::attachmentUpdatedEvent),
                new Scenario("17-trash-attachment", "DeleteAttachment (trash)",
                        () -> deleteAttachment(false)),
                new Scenario("18-attachment-trashed-event", "attachment trashed event resolved",
                        () -> attachmentGoneEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED)),
                new Scenario("19-purge-attachment", "DeleteAttachment (purge)",
                        () -> deleteAttachment(true)),
                new Scenario("20-attachment-deleted-event", "attachment deleted event resolved",
                        () -> attachmentGoneEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED)),
                new Scenario("21-restrict-page", "AddContentPermissions (page)", this::restrictPage),
                new Scenario("22-restricted-event", "page permissions event carries the permission",
                        this::restrictedEvent),
                new Scenario("23-unrestrict-page", "DeleteContentPermissions (page)",
                        this::unrestrictPage),
                new Scenario("24-unrestricted-event", "page permissions event drops the permission",
                        this::unrestrictedEvent),
                new Scenario("24a-create-folder", "CreateFolder", () -> createItem(Item.FOLDER)),
                new Scenario("24a1-folder-created-event", "folder created event resolved",
                        () -> itemCreatedEvent(Item.FOLDER)),
                new Scenario("24a2-restrict-folder", "AddContentPermissions (folder)",
                        () -> restrictItem(Item.FOLDER)),
                new Scenario("24b-folder-restricted-event", "folder permissions event carries the permission",
                        () -> itemRestrictedEvent(Item.FOLDER)),
                new Scenario("24c-unrestrict-folder", "DeleteContentPermissions (folder)",
                        () -> unrestrictItem(Item.FOLDER)),
                new Scenario("24d-folder-unrestricted-event",
                        "folder permissions event drops the permission",
                        () -> itemUnrestrictedEvent(Item.FOLDER)),
                new Scenario("24e-create-whiteboard", "CreateWhiteboard",
                        () -> createItem(Item.WHITEBOARD)),
                new Scenario("24e1-whiteboard-created-event", "whiteboard created event resolved",
                        () -> itemCreatedEvent(Item.WHITEBOARD)),
                new Scenario("24e2-restrict-whiteboard", "AddContentPermissions (whiteboard)",
                        () -> restrictItem(Item.WHITEBOARD)),
                new Scenario("24f-whiteboard-restricted-event",
                        "whiteboard permissions event carries the permission",
                        () -> itemRestrictedEvent(Item.WHITEBOARD)),
                new Scenario("24g-unrestrict-whiteboard", "DeleteContentPermissions (whiteboard)",
                        () -> unrestrictItem(Item.WHITEBOARD)),
                new Scenario("24h-whiteboard-unrestricted-event",
                        "whiteboard permissions event drops the permission",
                        () -> itemUnrestrictedEvent(Item.WHITEBOARD)),
                new Scenario("24i-create-database", "CreateDatabase", () -> createItem(Item.DATABASE)),
                new Scenario("24i1-database-created-event", "database created event resolved",
                        () -> itemCreatedEvent(Item.DATABASE)),
                new Scenario("24i2-restrict-database", "AddContentPermissions (database)",
                        () -> restrictItem(Item.DATABASE)),
                new Scenario("24j-database-restricted-event",
                        "database permissions event carries the permission",
                        () -> itemRestrictedEvent(Item.DATABASE)),
                new Scenario("24k-unrestrict-database", "DeleteContentPermissions (database)",
                        () -> unrestrictItem(Item.DATABASE)),
                new Scenario("24l-database-unrestricted-event",
                        "database permissions event drops the permission",
                        () -> itemUnrestrictedEvent(Item.DATABASE)),
                new Scenario("24m-create-smart-link", "CreateSmartLink",
                        () -> createItem(Item.SMART_LINK)),
                new Scenario("24n-smart-link-created-event", "Smart Link created event resolved",
                        () -> itemCreatedEvent(Item.SMART_LINK)),
                new Scenario("25-complete-task", "UpdateTask (complete)", this::completeTask),
                new Scenario("26-task-event", "task updated event resolved", this::taskEvent),
                new Scenario("27-create-blog", "CreateBlogPost", this::createBlog),
                new Scenario("28-blog-created-event", "blog post created event resolved",
                        () -> contentEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, 1)),
                new Scenario("29-update-blog", "UpdateBlogPost", this::updateBlog),
                new Scenario("30-blog-updated-event", "blog post updated event resolved",
                        () -> contentEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, 2)),
                new Scenario("30a-restrict-blog", "AddContentPermissions (blog post)",
                        this::restrictBlog),
                new Scenario("30b-blog-restricted-event",
                        "blog post permissions event carries the permission",
                        this::blogRestrictedEvent),
                new Scenario("30c-unrestrict-blog", "DeleteContentPermissions (blog post)",
                        this::unrestrictBlog),
                new Scenario("30d-blog-unrestricted-event",
                        "blog post permissions event drops the permission",
                        this::blogUnrestrictedEvent),
                new Scenario("31-blog-comment", "CreateFooterComment (blog post)", this::blogComment),
                new Scenario("32-blog-comment-event", "blog comment event re-reads the blog post",
                        this::blogCommentEvent),
                new Scenario("33-trash-blog", "DeleteBlogPost (trash)", () -> deleteBlog(false)),
                new Scenario("34-blog-trashed-event", "blog post trashed event resolved",
                        () -> goneEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED)),
                new Scenario("34a-restore-blog", "UpdateBlogPost (restore from trash)",
                        this::restoreBlog),
                new Scenario("34b-blog-restored-event", "blog post restored event resolved",
                        this::blogRestoredEvent),
                new Scenario("35-purge-blog", "DeleteBlogPost (purge)", this::purgeBlog),
                new Scenario("36-blog-deleted-event", "blog post deleted event resolved",
                        () -> goneEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED)),
                new Scenario("37-backlog", "backlog of " + BACKLOG + " page updates", this::backlog),
                new Scenario("38-trash-page", "DeletePage (trash)", this::trashPage),
                new Scenario("39-trashed-event", "page trashed event resolved",
                        () -> goneEvent(pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED)),
                new Scenario("40-restore-page", "UpdatePage (restore from trash)", this::restorePage),
                new Scenario("41-restored-event", "page restored event resolved", this::restoredEvent),
                new Scenario("42-purge-page", "DeletePage (purge)", this::purgePage),
                new Scenario("43-deleted-event", "page deleted event resolved",
                        () -> goneEvent(pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED)),
                new Scenario("43a-create-live-doc", "CreatePage (live doc)", this::createLiveDoc),
                new Scenario("43b-live-doc-event", "live doc created event resolved",
                        this::liveDocEvent),
                new Scenario("44-create-space", "CreateSpace (own throwaway space)", this::createSpace),
                new Scenario("45-space-created-event", "space created event resolved",
                        this::spaceCreatedEvent),
                new Scenario("45a-space-roles",
                        "SetSpaceRoleAssignments (own throwaway space, re-sets one assignment)",
                        this::setSpaceRoles),
                new Scenario("45b-space-permissions-event", "space permissions event resolved",
                        this::spacePermissionsEvent),
                new Scenario("45b1-space-role-change",
                        "SetSpaceRoleAssignments (own throwaway space, another role for one principal)",
                        this::changeSpaceRole),
                new Scenario("45b2-space-role-change-event",
                        "space permissions event resolved (after a role change)",
                        this::spaceRoleChangeEvent),
                new Scenario("45c-pass-setup",
                        "CreatePage, CreateFooterComment, UploadAttachment, CreateFolder (own space)",
                        this::passSetup),
                new Scenario("45d-cql-pass",
                        "WatchChanges pass without the event queue: the CQL step finds a new comment"
                                + " and attachment",
                        this::cqlPass),
                new Scenario("45e-absence-first-miss",
                        "pass after deletes: nothing is deleted on the first miss",
                        this::absenceFirstMiss),
                new Scenario("45f-absence-deletes",
                        "pass after the second miss: deletes by absence, each confirmed by a read",
                        this::absenceDeletes),
                new Scenario("45g-absence-repair",
                        "pass after a restore: the page deleted by absence is read again and sent",
                        this::absenceRepair),
                new Scenario("45h-search", "SearchContent, SearchUsers", this::search),
                new Scenario("46-delete-space", "DeleteSpace (own throwaway space)", this::deleteSpace),
                new Scenario("47-space-deleted-event", "space deleted event resolved",
                        this::spaceDeletedEvent),
                new Scenario("47a-create-group", "CreateGroup (throwaway), GetGroup, ListGroups",
                        this::createGroup),
                new Scenario("47b-group-created-event", "group created event resolved",
                        this::groupCreatedEvent),
                new Scenario("47c-group-members", "AddGroupMember, RemoveGroupMember (the caller)",
                        this::groupMembers),
                new Scenario("47d-delete-group", "DeleteGroup (throwaway)", this::deleteGroup),
                new Scenario("47e-group-deleted-event", "group deleted event resolved",
                        this::groupDeletedEvent),
                new Scenario("47f-two-collectors", "two collectors on one queue",
                        this::twoCollectors),
                new Scenario("48-watch-stop", "WatchChanges (cancel)", this::watchStop));
    }

    /** Runs one step and records its row; a failure is a FAIL row, not an exception. */
    void run(Scenario scenario) {
        try {
            rows.add(new Row(scenario.id(), scenario.label(), "PASS", scenario.body().run()));
        } catch (Skip s) {
            rows.add(new Row(scenario.id(), scenario.label(), "SKIPPED", s.getMessage()));
        } catch (Lost l) {
            rows.add(new Row(scenario.id(), scenario.label(), "LOST", l.getMessage()));
        } catch (Throwable t) {
            rows.add(new Row(scenario.id(), scenario.label(), "FAIL", String.valueOf(t)));
        }
    }

    List<Row> rows() {
        return rows;
    }

    /** Removes whatever the steps left behind, newest first, and stops the watch. */
    void cleanUp() {
        if (watch != null) {
            watch.cancel(null);
        }
        if (secondWatch != null) {
            secondWatch.cancel(null);
        }
        for (Runnable cleanup : cleanups.reversed()) {
            try {
                cleanup.run();
            } catch (RuntimeException e) {
                rows.add(new Row("cleanup", "clean up", "FAIL", String.valueOf(e)));
            }
        }
    }

    // --- steps -----------------------------------------------------------------------------

    private String watchStart() throws Exception {
        space = stub().getSpace(GetSpaceRequest.newBuilder().setKey(spaceKey).build()).getSpace();
        watch = Context.current().withCancellation();
        watch.run(() -> changes.watchChanges(watchRequest(), watched));
        return "first drain took " + awaitDrain().size() + " event(s)";
    }

    /** A watch that drains when it opens and after that only when told to. */
    private WatchChangesRequest watchRequest() {
        return WatchChangesRequest.newBuilder()
                .setSync(SyncRequest.newBuilder().addSpaceKeys(spaceKey).addSpaceKeys(ownSpaceKey))
                .setSkipInitialPass(true)
                .setPollInterval(com.google.protobuf.Duration.newBuilder().setSeconds(86_400))
                .setEventInterval(com.google.protobuf.Duration.newBuilder().setSeconds(86_400))
                .build();
    }

    private String createPages() {
        parent = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setTitle(run + " parent").setBody(storage("<p>Parent for " + run + ".</p>")).build())
                .getPage();
        String parentId = parent.getId();
        cleanups.add(() -> purgePage(parentId));
        page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setTitle(run).setBody(storage(pageBody(""))).build()).getPage();
        String pageId = page.getId();
        cleanups.add(() -> purgePage(pageId));
        return "page " + page.getId() + ", parent " + parent.getId();
    }

    private String eventExpiry() {
        check(createdDrain != null, "the created event was not drained");
        for (ForgeEventQueue.Queued queued : createdDrain.taken()) {
            ConfluenceEvent event = queued.event();
            if (!event.getContentId().equals(page.getId())
                    || event.getAction() != ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED) {
                continue;
            }
            check(queued.expiresAt() != null, "the queue answered no expiry time");
            check(event.hasOccurredAt(), "the event has no time");
            Instant occurred = Instant.ofEpochSecond(event.getOccurredAt().getSeconds());
            Duration kept = Duration.between(occurred, queued.expiresAt());
            check(kept.minus(EVENT_TTL).abs().compareTo(Duration.ofMinutes(15)) <= 0,
                    "kept for " + kept);
            return "expires " + kept.toHours() + " h after the event";
        }
        throw new AssertionError("the created event was not in its drain");
    }

    private String updatePage() throws InterruptedException {
        page = update(page, UpdatePageRequest.newBuilder().setTitle(run).setBody(storage(pageBody(
                ", edited"))));
        check(page.getVersion().getNumber() == 2, "version is " + page.getVersion().getNumber());
        return "version " + page.getVersion().getNumber();
    }

    private String movePage() throws InterruptedException {
        page = update(page, UpdatePageRequest.newBuilder().setTitle(run).setParentId(parent.getId())
                .setBody(storage(pageBody(", edited"))));
        return "parent " + parent.getId();
    }

    /** A move through the API arrives as a moved or an updated page event. */
    private String movedEvent() throws Exception {
        ConfluenceChange change = expect(event -> (isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED, page.getId())
                || isAbout(event, ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, page.getId())),
                c -> c.getEntity().hasPage() && c.getEntity().getEntityId().equals(page.getId())
                        && c.getEntity().getPage().getParentId().equals(parent.getId()));
        return event(change) + " -> page upsert under the new parent";
    }

    private String moveBefore() {
        sibling = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setParentId(page.getId()).setTitle(run + " sibling")
                .setBody(storage("<p>Moved by " + run + ".</p>")).build()).getPage();
        String id = sibling.getId();
        cleanups.add(() -> purgePage(id));
        stub().movePage(MovePageRequest.newBuilder().setPageId(id)
                .setPosition(MovePagePosition.MOVE_PAGE_POSITION_BEFORE).setTargetId(page.getId()).build());
        String readParent = stub().getPage(GetPageRequest.newBuilder().setId(id).build()).getPage()
                .getParentId();
        check(readParent.equals(parent.getId()), "the parent read back is " + readParent);
        return "page " + id + " moved from under the page to before it; parent read back";
    }

    private String moveBeforeEvent() throws Exception {
        if (sibling == null) {
            throw new Skip("no page was moved");
        }
        String id = sibling.getId();
        ConfluenceChange change = expectUnsure(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED, id)
                || isAbout(event, ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, id),
                "page moved",
                c -> c.getEntity().hasPage() && c.getEntity().getEntityId().equals(id)
                        && c.getEntity().getPage().getParentId().equals(parent.getId()));
        return event(change) + " -> page upsert under the new parent";
    }

    private String moveAfter() throws Skip {
        if (sibling == null) {
            throw new Skip("no page was moved");
        }
        stub().movePage(MovePageRequest.newBuilder().setPageId(sibling.getId())
                .setPosition(MovePagePosition.MOVE_PAGE_POSITION_AFTER).setTargetId(page.getId()).build());
        return "page " + sibling.getId() + " moved to after its sibling";
    }

    /** A new order of a page's children arrives as an event about the parent or the moved page. */
    private String reorderedEvent() throws Exception {
        if (sibling == null) {
            throw new Skip("no page was moved");
        }
        Set<String> ids = Set.of(parent.getId(), sibling.getId(), page.getId());
        ConfluenceChange change = expectUnsure(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE
                && ids.contains(event.getContentId())
                && (event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CHILDREN_REORDERED
                        || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED),
                "children reordered",
                c -> c.getEntity().hasPage() && ids.contains(c.getEntity().getEntityId()));
        return event(change) + " -> page upsert of "
                + (change.getEntity().getEntityId().equals(parent.getId()) ? "the parent"
                        : "the moved page or its sibling");
    }

    private String createComment() {
        comment = stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                .setPageId(page.getId()).setBody(storage("<p>comment " + run + "</p>")).build())
                .getComment();
        return "comment " + comment.getId();
    }

    private String updateComment() {
        stub().updateFooterComment(UpdateFooterCommentRequest.newBuilder().setId(comment.getId())
                .setBody(storage("<p>comment " + run + " edited</p>"))
                .setExpectedVersion(comment.getVersion().getNumber()).build());
        return "comment " + comment.getId() + " edited";
    }

    private String deleteComment() {
        stub().deleteFooterComment(DeleteFooterCommentRequest.newBuilder().setId(comment.getId())
                .build());
        return "comment " + comment.getId() + " deleted";
    }

    /** A comment event re-reads the page it is on; the comment comes back at {@code version}. */
    private String commentEvent(ConfluenceEventAction action, int version) throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT, action, null)
                && onContainer(event, page.getId(), comment.getId()),
                c -> c.getEntity().hasComment() && c.getEntity().getEntityId().equals(comment.getId()));
        int read = change.getEntity().getComment().getVersion().getNumber();
        check(read >= version, "re-read comment version " + read);
        return event(change) + " -> comment upsert from the page re-read, version " + read;
    }

    private String commentDeletedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED, null)
                && onContainer(event, page.getId(), comment.getId()),
                c -> c.getEntity().getEntityId().equals(comment.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> comment delete";
    }

    private String uploadAttachment() throws Exception {
        byte[] bytes = ("change feed attachment " + run + "\n").getBytes(StandardCharsets.UTF_8);
        attachment = upload(page.getId(), run + ".txt", bytes);
        return "attachment " + attachment.getId();
    }

    private String attachmentCreatedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, null)
                && onContainer(event, page.getId(), attachment.getId()),
                c -> c.getEntity().hasAttachment()
                        && c.getEntity().getEntityId().equals(attachment.getId()));
        return event(change) + " -> attachment upsert from the page re-read";
    }

    private String deleteAttachment(boolean purge) {
        stub().deleteAttachment(DeleteAttachmentRequest.newBuilder().setId(attachment.getId())
                .setPurge(purge).build());
        return purge ? "purged" : "trashed";
    }

    private String attachmentGoneEvent(ConfluenceEventAction action) throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT, action, attachment.getId()),
                c -> c.getEntity().getEntityId().equals(attachment.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> attachment delete";
    }

    private ContentRef pageRef() {
        return ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId(page.getId())
                .build();
    }

    private String restrictPage() {
        stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(pageRef())
                .addPermissions(ContentPermissionGrant.newBuilder()
                        .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                        .addPrincipals(self()))
                .build());
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(pageRef())
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED).build());
        return "update permission for the page author; edit restricted";
    }

    private Predicate<ConfluenceEvent> permissionsEvent() {
        return event -> isAbout(event, ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED, page.getId());
    }

    private String restrictedEvent() throws Exception {
        String owner = "page:" + page.getId() + "/permission/";
        ConfluenceChange change = expect(permissionsEvent(), c -> c.getEntity().hasContentPermission()
                && c.getEntity().getEntityId().startsWith(owner)
                && c.getEntity().getContentPermission().getPrincipal().getPrincipalId()
                        .equals(page.getAuthorId()));
        return event(change) + " -> " + change.getEntity().getContentPermission().getOperation()
                + " permission for the author";
    }

    private String unrestrictPage() {
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(pageRef())
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build());
        stub().deleteContentPermissions(DeleteContentPermissionsRequest.newBuilder()
                .setContent(pageRef()).setAllowSelfLockout(true).build());
        return "open; direct permissions removed";
    }

    private String unrestrictedEvent() throws Exception {
        String state = "page:" + page.getId() + "/restriction-state";
        String owner = "page:" + page.getId() + "/permission/";
        Predicate<ConfluenceChange> isState = c -> c.getEntity().getEntityId().equals(state);
        Drained drained = drainUntil(permissionsEvent(), isState);
        ConfluenceChange restriction = find(drained, permissionsEvent(), isState);
        String eventId = restriction.getEvent().getEventId();
        for (WatchChangesResponse message : drained.streamed()) {
            if (message.hasChange() && message.getChange().getEvent().getEventId().equals(eventId)) {
                check(!message.getChange().getEntity().getEntityId().startsWith(owner),
                        "a direct permission is still streamed: "
                                + message.getChange().getEntity().getEntityId());
            }
        }
        return event(restriction) + " -> restriction state "
                + restriction.getEntity().getRestrictionState().getState() + ", no direct permission";
    }

    private String completeTask() throws Exception {
        Task task = null;
        for (int attempt = 0; attempt < 15 && task == null; attempt++) {
            Iterator<ListTasksResponse> tasks = stub().listTasks(ListTasksRequest.newBuilder()
                    .addPageIds(page.getId()).build());
            if (tasks.hasNext()) {
                task = tasks.next().getTask();
            } else {
                events.pause(Duration.ofSeconds(2));
            }
        }
        check(task != null, "the page has no task");
        stub().updateTask(UpdateTaskRequest.newBuilder().setId(task.getId())
                .setStatus(TaskStatus.TASK_STATUS_COMPLETE).build());
        return "task " + task.getId() + " complete";
    }

    private String taskEvent() throws Exception {
        Predicate<ConfluenceEvent> match = event ->
                event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_TASK
                        && event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED;
        ConfluenceChange change = expect(match, c -> c.getEntity().hasPage()
                && c.getEntity().getEntityId().equals(page.getId()));
        return event(change) + " -> page upsert";
    }

    private String createBlog() {
        blog = stub().createBlogPost(CreateBlogPostRequest.newBuilder().setSpaceId(space.getId())
                .setTitle(run).setBody(storage("<p>Change feed blog " + run + ".</p>")).build())
                .getBlogPost();
        String blogId = blog.getId();
        cleanups.add(() -> purgeBlog(blogId));
        return "blog post " + blog.getId();
    }

    private String updateBlog() {
        blog = stub().updateBlogPost(UpdateBlogPostRequest.newBuilder().setId(blog.getId())
                .setTitle(run).setBody(storage("<p>Change feed blog " + run + ", edited.</p>"))
                .setExpectedVersion(blog.getVersion().getNumber()).build()).getBlogPost();
        return "version " + blog.getVersion().getNumber();
    }

    private String blogComment() {
        comment = stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                .setBlogPostId(blog.getId()).setBody(storage("<p>blog comment " + run + "</p>"))
                .build()).getComment();
        return "comment " + comment.getId();
    }

    private String blogCommentEvent() throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, null)
                && onContainer(event, blog.getId(), comment.getId()),
                c -> c.getEntity().hasComment() && c.getEntity().getEntityId().equals(comment.getId()));
        return event(change) + " -> comment upsert from the blog post re-read";
    }

    private String deleteBlog(boolean purge) {
        stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(blog.getId()).setPurge(purge)
                .build());
        return purge ? "purged" : "trashed";
    }

    /**
     * Queues {@link #BACKLOG} updates of one page, then drains until the
     * last is streamed: the first take answers the 100-event cap, later takes
     * the rest, and each drain re-reads the page once. Forge may send fewer
     * events than edits.
     */
    private String backlog() throws Exception {
        backlogPage = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setTitle(run + " backlog").setBody(storage("<p>backlog 0</p>")).build()).getPage();
        String id = backlogPage.getId();
        cleanups.add(() -> purgePage(id));
        for (int i = 1; i <= BACKLOG; i++) {
            backlogPage = update(backlogPage, UpdatePageRequest.newBuilder().setTitle(run + " backlog")
                    .setBody(storage("<p>backlog " + i + "</p>")));
        }
        int last = backlogPage.getVersion().getNumber();
        events.awaitQueued(ForgeEventQueue.DEFAULT_TAKE);
        List<Integer> sizes = new ArrayList<>();
        int updates = 0;
        int upserts = 0;
        boolean done = false;
        boolean drained = false;
        for (int round = 0; round < MAX_BACKLOG_DRAINS && !drained; round++) {
            service.drainNow();
            List<ForgeEventQueue.Queued> taken = awaitDrain();
            sizes.add(taken.size());
            int here = 0;
            for (ForgeEventQueue.Queued queued : taken) {
                ConfluenceEvent event = queued.event();
                if (event.getContentId().equals(id)
                        && event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED) {
                    here++;
                    done |= event.getVersionNumber() == last;
                }
            }
            updates += here;
            List<WatchChangesResponse> streamed = new ArrayList<>();
            watched.drainTo(streamed);
            long pageUpserts = streamed.stream().filter(m -> m.hasChange()
                    && m.getChange().getEntity().hasPage()
                    && m.getChange().getEntity().getEntityId().equals(id)
                    && m.getChange().getEvent().getAction()
                            == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED).count();
            check(pageUpserts == (here > 0 ? 1 : 0), "drain " + (round + 1) + " took " + here
                    + " update event(s) of the page but streamed " + pageUpserts + " page upsert(s)");
            upserts += (int) pageUpserts;
            drained = done && here == 0;
            if (!drained && taken.isEmpty()) {
                events.pause(Duration.ofSeconds(5));
            }
        }
        check(done, "the last update (version " + last + ") was not drained; takes " + sizes);
        check(sizes.getFirst() == ForgeEventQueue.DEFAULT_TAKE, "the first take answered "
                + sizes.getFirst() + " events");
        check(updates > ForgeEventQueue.DEFAULT_TAKE, "only " + updates
                + " update events were queued for " + BACKLOG + " edits; takes " + sizes);
        check(upserts >= 2, "the backlog was read in " + upserts + " drain(s); takes " + sizes);
        return updates + " update events for " + BACKLOG + " edits over takes " + sizes + ", "
                + upserts + " page re-read(s)";
    }

    private String trashPage() {
        stub().deletePage(DeletePageRequest.newBuilder().setId(page.getId()).build());
        return "trashed";
    }

    private String restorePage() throws Skip, InterruptedException {
        try {
            page = stub().getPage(GetPageRequest.newBuilder().setId(page.getId()).build()).getPage();
            page = update(page, UpdatePageRequest.newBuilder().setTitle(run)
                    .setStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                    .setBody(storage(pageBody(", restored"))));
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the restore: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        restored = true;
        return "restored at version " + page.getVersion().getNumber();
    }

    private String restoredEvent() throws Exception {
        if (!restored) {
            throw new Skip("the page was not restored");
        }
        return contentEvent(ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_RESTORED, 1);
    }

    private String purgePage() {
        if (restored) {
            stub().deletePage(DeletePageRequest.newBuilder().setId(page.getId()).build());
        }
        stub().deletePage(DeletePageRequest.newBuilder().setId(page.getId()).setPurge(true).build());
        return restored ? "trashed and purged" : "purged";
    }

    private String createSpace() {
        ownSpace = stub().createSpace(CreateSpaceRequest.newBuilder().setName(run).setKey(ownSpaceKey)
                .setDescription("Created by the live change run " + run).build()).getSpace();
        cleanups.add(() -> {
            if (ownSpace != null) {
                try {
                    stub().deleteSpace(DeleteSpaceRequest.newBuilder().setKey(ownSpaceKey).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                        throw e;
                    }
                }
            }
        });
        return "space " + ownSpace.getKey();
    }

    private String spaceCreatedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED),
                c -> c.getEntity().hasSpace() && c.getEntity().getEntityId().equals(ownSpace.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT);
        check(change.getEntity().getSpace().getKey().equals(ownSpaceKey),
                "re-read key " + change.getEntity().getSpace().getKey());
        return event(change) + " -> space upsert";
    }

    private String deleteSpace() {
        String task = stub().deleteSpace(DeleteSpaceRequest.newBuilder().setKey(ownSpaceKey).build())
                .getTaskId();
        return task.isEmpty() ? "deleted" : "delete task answered";
    }

    private String spaceDeletedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED),
                c -> c.getEntity().getEntityId().equals(ownSpace.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        ownSpace = null;
        return event(change) + " -> space delete";
    }

    private String watchStop() throws Exception {
        watch.cancel(null);
        Instant until = Instant.now().plus(Duration.ofSeconds(10));
        while (watched.error() == null && Instant.now().isBefore(until)) {
            TimeUnit.MILLISECONDS.sleep(50);
        }
        check(watched.error() != null, "the stream did not end on cancel");
        return "stream ended: " + Status.fromThrowable(watched.error()).getCode();
    }

    // --- two collectors --------------------------------------------------------------------

    /**
     * Two collectors that take before either acknowledges both get an event;
     * once one has acknowledged it, the other no longer gets it, and a late
     * acknowledgement of it is accepted.
     */
    private String twoCollectors() throws Exception {
        secondWatch = Context.current().withCancellation();
        Context.CancellableContext opened = secondWatch;
        Thread.ofVirtual().name("second-collector").start(
                () -> opened.run(() -> second.watchChanges(watchRequest(), secondWatched)));
        int opening = secondWatched.awaitDrain(STREAM_WAIT).size();

        Page made = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setParentId(parent.getId()).setTitle(run + " collectors")
                .setBody(storage("<p>Two collectors, " + run + ".</p>")).build()).getPage();
        String id = made.getId();
        cleanups.add(() -> purgePage(id));
        Predicate<ConfluenceEvent> created = event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, id);
        events.await(created);

        String key = null;
        for (int collector = 1; collector <= 2; collector++) {
            String taken = null;
            for (ForgeEventQueue.Queued queued : queue.take(ForgeEventQueue.DEFAULT_TAKE)) {
                if (created.test(queued.event())) {
                    taken = queued.key();
                }
            }
            check(taken != null, "take " + collector + " did not answer the event");
            check(key == null || key.equals(taken), "the two takes answered different keys");
            key = taken;
        }

        ConfluenceChange change = find(drain(created, c -> c.getEntity().getEntityId().equals(id)),
                created, c -> c.getEntity().getEntityId().equals(id));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());

        queue.ack(List.of(key));

        second.drainNow();
        List<ForgeEventQueue.Queued> later = secondWatched.awaitDrain(STREAM_WAIT);
        check(later.stream().noneMatch(queued -> created.test(queued.event())),
                "the second collector took the acknowledged event");
        List<WatchChangesResponse> streamed = new ArrayList<>();
        secondWatched.drainTo(streamed);
        check(streamed.stream().noneMatch(message -> message.hasChange()
                && message.getChange().getEntity().getEntityId().equals(id)),
                "the second collector streamed the acknowledged event");
        return "two takes answered the event; the first collector streamed and acknowledged it;"
                + " a second acknowledgement was accepted; the second collector then took "
                + later.size() + " event(s) and streamed nothing about it (its opening drain took "
                + opening + ")";
    }

    // --- copies and the archive ------------------------------------------------------------

    private String copyPage() {
        Page copy = stub().copyPage(CopyPageRequest.newBuilder().setId(page.getId())
                .setDestination(CopyPageDestination.newBuilder().setParentPageId(parent.getId()))
                .setPageTitle(run + " copy").build()).getPage();
        check(!copy.getId().isEmpty(), "the copy answered no id");
        copyId = copy.getId();
        String id = copyId;
        cleanups.add(() -> purgePage(id));
        check(!copyId.equals(page.getId()), "the copy has the id of its source");
        Page read = stub().getPage(GetPageRequest.newBuilder().setId(copyId).build()).getPage();
        check(read.getTitle().equals(run + " copy"), "the title read back is " + read.getTitle());
        check(read.getParentId().equals(parent.getId()), "the parent read back is " + read.getParentId());
        check(copy.getTitle().equals(read.getTitle()) && copy.getParentId().equals(read.getParentId())
                && copy.getSpaceId().equals(space.getId()), "the answer differs from the page read back");
        return "copy " + copyId + " under the parent";
    }

    private String copiedEvent() throws Exception {
        if (copyId == null) {
            throw new Skip("the page was not copied");
        }
        ConfluenceChange change = expect(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE
                && event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_COPIED
                && (event.getContentId().equals(copyId) || event.getOriginContentId().equals(page.getId())),
                c -> c.getEntity().hasPage() && c.getEntity().getEntityId().equals(copyId)
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT);
        return event(change) + " -> page upsert of the copy, origin "
                + (change.getEvent().getOriginContentId().equals(page.getId()) ? "the page" : "not named");
    }

    private String archiveCopy() throws Exception {
        if (copyId == null) {
            throw new Skip("the page was not copied");
        }
        String task;
        try {
            task = stub().archivePages(ArchivePagesRequest.newBuilder().addPageIds(copyId).build())
                    .getTaskId();
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the archive: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        awaitTask(task);
        archived = true;
        ContentStatus status = stub().getPage(GetPageRequest.newBuilder().setId(copyId).build())
                .getPage().getStatus();
        check(status == ContentStatus.CONTENT_STATUS_ARCHIVED, "the status read back is " + status);
        return "archive task finished; the copy reads back archived";
    }

    private String archivedEvent() throws Exception {
        if (!archived) {
            throw new Skip("the copy was not archived");
        }
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_ARCHIVED, copyId),
                c -> c.getEntity().getEntityId().equals(copyId)
                        && (c.getEntity().hasPage() || c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE));
        String state = change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE ? "delete"
                : "page upsert, status " + change.getEntity().getPage().getStatus();
        return event(change) + " -> " + state;
    }

    /** An archived page reads back, but an update of it answers not found. */
    private String updateArchived() throws Exception {
        if (!archived) {
            throw new Skip("the copy was not archived");
        }
        Page copy = stub().getPage(GetPageRequest.newBuilder().setId(copyId).build()).getPage();
        try {
            stub().updatePage(UpdatePageRequest.newBuilder().setId(copyId).setTitle(run + " copy")
                    .setStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                    .setBody(storage(pageBody(", out of the archive")))
                    .setExpectedVersion(copy.getVersion().getNumber()).build());
        } catch (StatusRuntimeException e) {
            check(e.getStatus().getCode() == Status.Code.NOT_FOUND,
                    "the update answered " + e.getStatus().getCode());
            return "NOT_FOUND";
        }
        throw new AssertionError("the update of an archived page was accepted");
    }

    private String copyHierarchy() throws Exception {
        Page root = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setParentId(parent.getId()).setTitle(run + " tree")
                .setBody(storage("<p>Tree of " + run + ".</p>")).build()).getPage();
        String rootId = root.getId();
        cleanups.add(() -> purgePage(rootId));
        Page leaf = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setParentId(rootId).setTitle(run + " tree leaf")
                .setBody(storage("<p>Leaf of " + run + ".</p>")).build()).getPage();
        String leafId = leaf.getId();
        cleanups.add(() -> purgePage(leafId));
        String task = stub().copyPageHierarchy(CopyPageHierarchyRequest.newBuilder().setId(rootId)
                .setDestinationPageId(parent.getId())
                .setTitleOptions(CopyPageTitleOptions.newBuilder().setPrefix(TREE_COPY_PREFIX)).build())
                .getTaskId();
        awaitTask(task);
        String leafCopy = null;
        for (int attempt = 0; attempt < 15 && (treeCopyId == null || leafCopy == null); attempt++) {
            if (attempt > 0) {
                events.pause(Duration.ofSeconds(2));
            }
            Iterator<ListDescendantsResponse> descendants = stub().listDescendants(
                    ListDescendantsRequest.newBuilder().setRoot(ContentRef.newBuilder()
                            .setType(ContentType.CONTENT_TYPE_PAGE).setId(parent.getId())).build());
            while (descendants.hasNext()) {
                ContentTreeEntry entry = descendants.next().getEntry();
                if (entry.getTitle().equals(TREE_COPY_PREFIX + run + " tree")) {
                    treeCopyId = entry.getId();
                } else if (entry.getTitle().equals(TREE_COPY_PREFIX + run + " tree leaf")) {
                    leafCopy = entry.getId();
                    check(treeCopyId == null || entry.getParentId().equals(treeCopyId),
                            "the copied leaf is under " + entry.getParentId());
                }
            }
        }
        for (String id : new String[] {treeCopyId, leafCopy}) {
            if (id != null) {
                cleanups.add(() -> purgePage(id));
            }
        }
        check(treeCopyId != null, "no copy of the tree is under the parent");
        check(leafCopy != null, "the leaf was not copied with the tree");
        return "copy task finished; tree copy " + treeCopyId + " with its leaf " + leafCopy;
    }

    /** A page copied with its tree arrives as a copied or a created page event. */
    private String hierarchyCopiedEvent() throws Exception {
        if (treeCopyId == null) {
            throw new Skip("the tree was not copied");
        }
        ConfluenceChange change = expect(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE
                && event.getContentId().equals(treeCopyId)
                && (event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_COPIED
                        || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED),
                c -> c.getEntity().hasPage() && c.getEntity().getEntityId().equals(treeCopyId)
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT);
        check(change.getEntity().getPage().getTitle().equals(TREE_COPY_PREFIX + run + " tree"),
                "re-read title differs");
        return event(change) + " -> page upsert of the tree copy";
    }

    /** Polls a long-running task until it ends without an error. */
    private void awaitTask(String taskId) throws InterruptedException {
        check(!taskId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 60; attempt++) {
            LongRunningTask task = stub().getLongRunningTask(GetLongRunningTaskRequest.newBuilder()
                    .setTaskId(taskId).build()).getTask();
            if (task.getFinished()) {
                check(task.getSuccessful(), "the task ended with errors " + task.getErrorsList());
                return;
            }
            events.pause(Duration.ofSeconds(2));
        }
        throw new AssertionError("the task did not finish in two minutes");
    }

    // --- restrictions on folders, whiteboards and databases --------------------------------

    private ContentRef ref(Item item) {
        return ContentRef.newBuilder().setType(item.type).setId(items.get(item)).build();
    }

    private String createItem(Item item) {
        String title = run + " " + item.kind;
        String id = switch (item) {
            case FOLDER -> stub().createFolder(CreateFolderRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(title).build()).getFolder().getId();
            case WHITEBOARD -> stub().createWhiteboard(CreateWhiteboardRequest.newBuilder()
                    .setSpaceId(space.getId()).setParentId(parent.getId()).setTitle(title).build())
                    .getWhiteboard().getId();
            case DATABASE -> stub().createDatabase(CreateDatabaseRequest.newBuilder()
                    .setSpaceId(space.getId()).setParentId(parent.getId()).setTitle(title).build())
                    .getDatabase().getId();
            case SMART_LINK -> stub().createSmartLink(CreateSmartLinkRequest.newBuilder()
                    .setSpaceId(space.getId()).setParentId(parent.getId()).setTitle(title)
                    .setEmbedUrl("https://www.atlassian.com/").build()).getSmartLink().getId();
        };
        check(!id.isEmpty(), "the " + item.kind + " answered no id");
        items.put(item, id);
        cleanups.add(() -> {
            try {
                switch (item) {
                    case FOLDER -> stub().deleteFolder(DeleteFolderRequest.newBuilder().setId(id).build());
                    case WHITEBOARD -> stub().deleteWhiteboard(DeleteWhiteboardRequest.newBuilder()
                            .setId(id).build());
                    case DATABASE -> stub().deleteDatabase(DeleteDatabaseRequest.newBuilder().setId(id)
                            .build());
                    case SMART_LINK -> stub().deleteSmartLink(DeleteSmartLinkRequest.newBuilder()
                            .setId(id).build());
                }
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    throw e;
                }
            }
        });
        return item.kind + " " + id;
    }

    /** A created folder, whiteboard, database or Smart Link is read and sent. */
    private String itemCreatedEvent(Item item) throws Exception {
        String id = items.get(item);
        if (id == null) {
            throw new Skip("the " + item.kind + " was not created");
        }
        ConfluenceChange change = expectUnsure(event -> isAbout(event, item.object,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, id), item.kind + " created",
                c -> c.getEntity().getEntityId().equals(id) && holds(c.getEntity(), item));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> " + item.kind + " upsert";
    }

    private static boolean holds(ConfluenceEntity entity, Item item) {
        return switch (item) {
            case FOLDER -> entity.hasFolder();
            case WHITEBOARD -> entity.hasWhiteboard();
            case DATABASE -> entity.hasDatabase();
            case SMART_LINK -> entity.hasSmartLink();
        };
    }

    private String restrictItem(Item item) throws Skip {
        String id = items.get(item);
        if (id == null) {
            throw new Skip("the " + item.kind + " was not created");
        }
        stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(ref(item))
                .addPermissions(ContentPermissionGrant.newBuilder()
                        .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                        .addPrincipals(self()))
                .build());
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref(item))
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED).build());
        restricted.add(item);
        return item.kind + " " + id + ", update permission for the author; edit restricted";
    }

    private Predicate<ConfluenceEvent> itemEvent(Item item) {
        return event -> isAbout(event, item.object,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED, items.get(item));
    }

    private String itemRestrictedEvent(Item item) throws Exception {
        if (!restricted.contains(item)) {
            throw new Skip("the " + item.kind + " was not restricted");
        }
        String owner = item.kind + ":" + items.get(item) + "/permission/";
        ConfluenceChange change = expect(itemEvent(item), c -> c.getEntity().hasContentPermission()
                && c.getEntity().getEntityId().startsWith(owner)
                && c.getEntity().getContentPermission().getPrincipal().getPrincipalId()
                        .equals(page.getAuthorId()));
        return event(change) + " -> " + change.getEntity().getContentPermission().getOperation()
                + " permission for the author";
    }

    private String unrestrictItem(Item item) throws Exception {
        if (!restricted.contains(item)) {
            throw new Skip("the " + item.kind + " was not restricted");
        }
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref(item))
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build());
        stub().deleteContentPermissions(DeleteContentPermissionsRequest.newBuilder()
                .setContent(ref(item)).setAllowSelfLockout(true).build());
        unrestricted.add(item);
        return "open; direct permissions removed";
    }

    private String itemUnrestrictedEvent(Item item) throws Exception {
        if (!unrestricted.contains(item)) {
            throw new Skip("the " + item.kind + " restrictions were not removed");
        }
        String state = item.kind + ":" + items.get(item) + "/restriction-state";
        String owner = item.kind + ":" + items.get(item) + "/permission/";
        Predicate<ConfluenceChange> isState = c -> c.getEntity().getEntityId().equals(state);
        Drained drained = drainUntil(itemEvent(item), isState);
        ConfluenceChange restriction = find(drained, itemEvent(item), isState);
        String eventId = restriction.getEvent().getEventId();
        for (WatchChangesResponse message : drained.streamed()) {
            if (message.hasChange() && message.getChange().getEvent().getEventId().equals(eventId)) {
                check(!message.getChange().getEntity().getEntityId().startsWith(owner),
                        "a direct permission is still streamed: "
                                + message.getChange().getEntity().getEntityId());
            }
        }
        return event(restriction) + " -> restriction state "
                + restriction.getEntity().getRestrictionState().getState() + ", no direct permission";
    }

    // --- groups ----------------------------------------------------------------------------

    /**
     * Creates the group and reads it back. The create does not always answer
     * who manages the group or its usage; what it does answer must be read
     * back the same. The directory can answer a write late, so each read is
     * retried.
     */
    private String createGroup() throws InterruptedException {
        Group group = stub().createGroup(CreateGroupRequest.newBuilder().setName(groupName).build())
                .getGroup();
        check(!group.getId().isEmpty(), "the group answered no id");
        groupId = group.getId();
        String id = groupId;
        cleanups.add(() -> {
            if (!groupDeleted) {
                try {
                    stub().deleteGroup(DeleteGroupRequest.newBuilder().setGroupId(id).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND
                            && e.getStatus().getCode() != Status.Code.INVALID_ARGUMENT) {
                        throw e;
                    }
                }
            }
        });
        check(group.getName().equals(groupName), "the group is named " + group.getName());
        String answered = "managed by " + group.getManagedBy() + ", usage " + group.getUsageType();
        String last = "nothing";
        int reads = 0;
        boolean same = false;
        while (!same && reads < GROUP_READS) {
            if (reads > 0) {
                events.pause(GROUP_READ_PAUSE);
            }
            reads++;
            try {
                Group read = stub().getGroup(GetGroupRequest.newBuilder().setGroupId(groupId).build())
                        .getGroup();
                last = "name " + (read.getName().equals(groupName) ? "as created" : "different")
                        + ", managed by " + read.getManagedBy() + ", usage " + read.getUsageType();
                same = read.getName().equals(groupName)
                        && read.getManagedBy() != GroupManagedBy.GROUP_MANAGED_BY_UNSPECIFIED
                        && (group.getManagedBy() == GroupManagedBy.GROUP_MANAGED_BY_UNSPECIFIED
                                || read.getManagedBy() == group.getManagedBy())
                        && (group.getUsageType() == GroupUsageType.GROUP_USAGE_TYPE_UNSPECIFIED
                                || read.getUsageType() == group.getUsageType());
            } catch (StatusRuntimeException e) {
                last = String.valueOf(e.getStatus().getCode());
            }
        }
        check(same, "CreateGroup answered " + answered + "; after " + reads + " read(s) GetGroup answers "
                + last);
        int listings = 0;
        int listed = 0;
        int older = 0;
        boolean found = false;
        while (!found && listings < GROUP_READS) {
            if (listings > 0) {
                events.pause(GROUP_READ_PAUSE);
            }
            listings++;
            listed = 0;
            older = 0;
            Iterator<ListGroupsResponse> groups = stub().listGroups(ListGroupsRequest.getDefaultInstance());
            while (groups.hasNext()) {
                Group next = groups.next().getGroup();
                listed++;
                found |= next.getId().equals(groupId);
                if (next.getName().startsWith(RUN_PREFIX) && !next.getId().equals(groupId)) {
                    older++;
                }
            }
        }
        check(found, "after " + listings + " listing(s) ListGroups answers " + listed
                + " group(s) without the new one");
        return "create answered " + answered + "; GetGroup answers " + last + " after " + reads
                + " read(s); listed among "
                + listed + " group(s) after " + listings + " listing(s); " + older
                + " group(s) of earlier runs listed";
    }

    private Predicate<ConfluenceEvent> groupEvent(ConfluenceEventAction action) {
        return event -> event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_GROUP
                && event.getAction() == action && event.getContentId().equals(groupId);
    }

    /** A created group is re-read; Forge does not always deliver the event. */
    private String groupCreatedEvent() throws Exception {
        Predicate<ConfluenceEvent> match = groupEvent(
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED);
        try {
            events.await(match);
        } catch (AssertionError e) {
            throw new Lost("Forge delivered no group created event: " + e.getMessage());
        }
        Predicate<ConfluenceChange> wanted = c -> c.getEntity().hasGroup()
                && c.getEntity().getEntityId().equals(groupId);
        ConfluenceChange change = find(drain(match, wanted), match, wanted);
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        check(change.getEntity().getGroup().getName().equals(groupName), "re-read name differs");
        check(change.getEntity().getSecurityCompleteness() == AclCompleteness.ACL_COMPLETENESS_COMPLETE,
                "members are " + change.getEntity().getSecurityCompleteness());
        return event(change) + " -> group upsert with its members read";
    }

    private List<String> members() {
        List<String> ids = new ArrayList<>();
        stub().listGroupMembers(ListGroupMembersRequest.newBuilder().setGroupId(groupId).build())
                .forEachRemaining(member -> ids.add(member.getUser().getAccountId()));
        return ids;
    }

    /** Reads the members until they are {@code wanted}; answers the reads it took. */
    private int awaitMembers(List<String> wanted, String when) throws InterruptedException {
        List<String> listed = List.of();
        for (int reads = 1; reads <= GROUP_READS; reads++) {
            if (reads > 1) {
                events.pause(GROUP_READ_PAUSE);
            }
            listed = members();
            if (listed.equals(wanted)) {
                return reads;
            }
        }
        throw new AssertionError(when + " the group has " + listed.size() + " member(s) after "
                + GROUP_READS + " reads, " + (listed.containsAll(wanted) ? "with" : "without")
                + " the caller");
    }

    /** Adds the caller to the group and removes it; the removal is sent even when the add is not read back. */
    private String groupMembers() throws Exception {
        if (!memberSteps) {
            throw new Skip("not enabled; set " + ENV_GROUP_MEMBER + "=1");
        }
        String account = page.getAuthorId();
        stub().addGroupMember(AddGroupMemberRequest.newBuilder().setGroupId(groupId)
                .setAccountId(account).build());
        int added;
        try {
            added = awaitMembers(List.of(account), "after the add");
        } finally {
            stub().removeGroupMember(RemoveGroupMemberRequest.newBuilder().setGroupId(groupId)
                    .setAccountId(account).build());
        }
        int removed = awaitMembers(List.of(), "after the remove");
        return "the caller added (listed after " + added + " read(s)) and removed (gone after "
                + removed + " read(s))";
    }

    /** Deletes the group; it can still read back for a while, so the read is retried. */
    private String deleteGroup() throws InterruptedException {
        stub().deleteGroup(DeleteGroupRequest.newBuilder().setGroupId(groupId).build());
        groupDeleted = true;
        for (int attempt = 0; attempt < GROUP_READS; attempt++) {
            if (attempt > 0) {
                events.pause(GROUP_READ_PAUSE);
            }
            try {
                stub().getGroup(GetGroupRequest.newBuilder().setGroupId(groupId).build());
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                check(code == Status.Code.NOT_FOUND || code == Status.Code.INVALID_ARGUMENT,
                        "GetGroup of the deleted group answered " + code);
                return "group deleted; GetGroup answers " + code + " after " + (attempt + 1)
                        + " read(s)";
            }
        }
        throw new AssertionError("the deleted group still reads back after " + GROUP_READS
                + " reads");
    }

    private String groupDeletedEvent() throws Exception {
        Predicate<ConfluenceEvent> match = groupEvent(
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED);
        Predicate<ConfluenceChange> wanted = c -> c.getEntity().hasGroup()
                && c.getEntity().getEntityId().equals(groupId)
                && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE;
        Drained drained = drainUntil(match, wanted);
        ConfluenceChange change = find(drained, match, wanted);
        check(change.getEntity().getGroup().getName().equals(groupName), "the delete names "
                + change.getEntity().getGroup().getName());
        String late = "";
        for (ForgeEventQueue.Queued queued : drained.taken()) {
            if (groupEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED).test(queued.event())) {
                late = "; the created event was queued with it, " + lag(queued) + " after it happened";
            }
        }
        return event(change) + " -> group delete" + late;
    }

    // --- labels ----------------------------------------------------------------------------

    private String addLabel() {
        AddLabelsResponse added = stub().addLabels(AddLabelsRequest.newBuilder()
                .setContentId(page.getId())
                .addLabels(LabelInput.newBuilder().setPrefix(LabelPrefix.LABEL_PREFIX_GLOBAL)
                        .setName(labelName))
                .build());
        for (Label next : added.getLabelsList()) {
            if (next.getName().equals(labelName)) {
                label = next;
            }
        }
        check(label != null && !label.getId().isEmpty(), "AddLabels did not answer the label "
                + labelName);
        return "label " + label.getId() + " " + labelName;
    }

    private Predicate<ConfluenceEvent> labelEvent(ConfluenceEventAction action) {
        return event -> event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_LABEL
                && event.getAction() == action
                && (event.getLabelName().equals(labelName) || event.getLabelId().equals(label.getId()));
    }

    /** An added label re-reads the page it is on; the label comes back as its own record. */
    private String labelAddedEvent() throws Exception {
        if (label == null) {
            throw new Skip("the label was not added");
        }
        String id = "page:" + page.getId() + "/label/" + label.getId();
        ConfluenceChange change = expectUnsure(
                labelEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_ADDED), "label added",
                c -> c.getEntity().hasLabel() && c.getEntity().getEntityId().equals(id));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        check(change.getEntity().getLabel().getName().equals(labelName),
                "re-read label " + change.getEntity().getLabel().getName());
        return event(change) + " -> label upsert from the page re-read";
    }

    private String removeLabel() throws Skip {
        if (label == null) {
            throw new Skip("the label was not added");
        }
        stub().removeLabel(RemoveLabelRequest.newBuilder().setContentId(page.getId())
                .setName(labelName).build());
        labelRemoved = true;
        return "label " + labelName + " removed";
    }

    /** A removed label is streamed as a delete of the page's label record. */
    private String labelRemovedEvent() throws Exception {
        if (!labelRemoved) {
            throw new Skip("the label was not removed");
        }
        String id = "page:" + page.getId() + "/label/" + label.getId();
        ConfluenceChange change = expectUnsure(
                labelEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_REMOVED), "label removed",
                c -> c.getEntity().getEntityId().equals(id)
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> label delete";
    }

    // --- a new version of an attachment ----------------------------------------------------

    private String updateAttachment() throws Exception {
        byte[] bytes = ("change feed attachment " + run + ", second version\n")
                .getBytes(StandardCharsets.UTF_8);
        Attachment updated = upload(page.getId(), run + ".txt", bytes, true);
        String first = attachment.getId();
        if (!updated.getId().isEmpty()) {
            attachment = updated;
        }
        attachmentVersion = updated.getVersion().getNumber();
        return "attachment " + attachment.getId() + (attachment.getId().equals(first) ? ""
                : " (the first upload answered " + first + ")") + ", version " + attachmentVersion;
    }

    /** A new version of an attachment arrives as an updated or a created attachment event. */
    private String attachmentUpdatedEvent() throws Exception {
        ConfluenceChange change = expectUnsure(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT
                && (event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED
                        || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED)
                && onContainer(event, page.getId(), attachment.getId()), "attachment updated",
                c -> c.getEntity().hasAttachment()
                        && c.getEntity().getEntityId().equals(attachment.getId()));
        int read = change.getEntity().getAttachment().getVersion().getNumber();
        check(read >= Math.max(2, attachmentVersion), "re-read attachment version " + read);
        return event(change) + " -> attachment upsert from the page re-read, version " + read;
    }

    // --- restrictions on a blog post -------------------------------------------------------

    private ContentRef blogRef() {
        return ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_BLOG_POST).setId(blog.getId())
                .build();
    }

    private String restrictBlog() {
        stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(blogRef())
                .addPermissions(ContentPermissionGrant.newBuilder()
                        .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                        .addPrincipals(self()))
                .build());
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(blogRef())
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED).build());
        blogRestricted = true;
        return "update permission for the author; edit restricted";
    }

    private Predicate<ConfluenceEvent> blogPermissionsEvent() {
        return event -> isAbout(event, ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED, blog.getId());
    }

    private String blogRestrictedEvent() throws Exception {
        if (!blogRestricted) {
            throw new Skip("the blog post was not restricted");
        }
        String owner = "blogpost:" + blog.getId() + "/permission/";
        ConfluenceChange change = expectUnsure(blogPermissionsEvent(), "blog post permissions",
                c -> c.getEntity().hasContentPermission()
                        && c.getEntity().getEntityId().startsWith(owner)
                        && c.getEntity().getContentPermission().getPrincipal().getPrincipalId()
                                .equals(page.getAuthorId()));
        return event(change) + " -> " + change.getEntity().getContentPermission().getOperation()
                + " permission for the author";
    }

    private String unrestrictBlog() throws Skip {
        if (!blogRestricted) {
            throw new Skip("the blog post was not restricted");
        }
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(blogRef())
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build());
        stub().deleteContentPermissions(DeleteContentPermissionsRequest.newBuilder()
                .setContent(blogRef()).setAllowSelfLockout(true).build());
        blogUnrestricted = true;
        return "open; direct permissions removed";
    }

    private String blogUnrestrictedEvent() throws Exception {
        if (!blogUnrestricted) {
            throw new Skip("the blog post restrictions were not removed");
        }
        String state = "blogpost:" + blog.getId() + "/restriction-state";
        String owner = "blogpost:" + blog.getId() + "/permission/";
        Predicate<ConfluenceChange> isState = c -> c.getEntity().getEntityId().equals(state);
        awaitUnsure(blogPermissionsEvent(), "blog post permissions");
        Drained drained = drain(blogPermissionsEvent(), isState);
        ConfluenceChange restriction = find(drained, blogPermissionsEvent(), isState);
        String eventId = restriction.getEvent().getEventId();
        for (WatchChangesResponse message : drained.streamed()) {
            if (message.hasChange() && message.getChange().getEvent().getEventId().equals(eventId)) {
                check(!message.getChange().getEntity().getEntityId().startsWith(owner),
                        "a direct permission is still streamed: "
                                + message.getChange().getEntity().getEntityId());
            }
        }
        return event(restriction) + " -> restriction state "
                + restriction.getEntity().getRestrictionState().getState() + ", no direct permission";
    }

    // --- a blog post back from the trash ---------------------------------------------------

    private String restoreBlog() throws Skip {
        try {
            blog = stub().getBlogPost(GetBlogPostRequest.newBuilder().setId(blog.getId()).build())
                    .getBlogPost();
            blog = stub().updateBlogPost(UpdateBlogPostRequest.newBuilder().setId(blog.getId())
                    .setTitle(run).setStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                    .setBody(storage("<p>Change feed blog " + run + ", restored.</p>"))
                    .setExpectedVersion(blog.getVersion().getNumber()).build()).getBlogPost();
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the restore: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        blogRestored = true;
        return "restored at version " + blog.getVersion().getNumber();
    }

    private String blogRestoredEvent() throws Exception {
        if (!blogRestored) {
            throw new Skip("the blog post was not restored");
        }
        ConfluenceChange change = expectUnsure(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_RESTORED, blog.getId()),
                "blog post restored",
                c -> c.getEntity().hasBlogPost() && c.getEntity().getEntityId().equals(blog.getId()));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> blog post upsert, version "
                + change.getEntity().getBlogPost().getVersion().getNumber();
    }

    private String purgeBlog() {
        if (blogRestored) {
            stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(blog.getId()).build());
        }
        stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(blog.getId()).setPurge(true)
                .build());
        return blogRestored ? "trashed and purged" : "purged";
    }

    // --- a live doc ------------------------------------------------------------------------

    private String createLiveDoc() throws Skip {
        try {
            liveDoc = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " live")
                    .setSubtype(PageSubtype.PAGE_SUBTYPE_LIVE)
                    .setBody(storage("<p>Live doc of " + run + ".</p>")).build()).getPage();
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the live doc: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        String id = liveDoc.getId();
        cleanups.add(() -> purgePage(id));
        return "live doc " + id + ", subtype "
                + (liveDoc.getSubtype().isEmpty() ? "not answered" : liveDoc.getSubtype());
    }

    /** A new live doc arrives as an initialized or a created page event and is read like a page. */
    private String liveDocEvent() throws Exception {
        if (liveDoc == null) {
            throw new Skip("no live doc was created");
        }
        String id = liveDoc.getId();
        ConfluenceChange change = expectUnsure(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE
                && event.getContentId().equals(id)
                && (event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_INITIALIZED
                        || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED),
                "live doc created",
                c -> c.getEntity().getEntityId().equals(id)
                        && (c.getEntity().hasPage()
                                || c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "the live doc was streamed as " + change.getOperation());
        String subtype = change.getEntity().getPage().getSubtype();
        return event(change) + " (event subtype "
                + (change.getEvent().getContentSubType().isEmpty() ? "none"
                        : change.getEvent().getContentSubType())
                + ") -> page upsert, subtype " + (subtype.isEmpty() ? "none" : subtype);
    }

    // --- space permissions -----------------------------------------------------------------

    private String setSpaceRoles() throws Skip {
        if (ownSpace == null) {
            throw new Skip("the own space was not created");
        }
        List<SpaceRoleAssignment> existing = new ArrayList<>();
        int answered;
        try {
            stub().listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(ownSpace.getId()).build())
                    .forEachRemaining(next -> existing.add(next.getAssignment()));
            if (existing.isEmpty()) {
                throw new Skip("the space has no role assignment to re-set");
            }
            answered = stub().setSpaceRoleAssignments(SetSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(ownSpace.getId()).addAssignments(existing.getFirst()).build())
                    .getAssignmentsCount();
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        rolesSet = true;
        return "one of " + existing.size() + " assignment(s) set again; " + answered + " answered";
    }

    /** Gives one principal of the own space, not the caller, another role. */
    private String changeSpaceRole() throws Skip {
        if (ownSpace == null) {
            throw new Skip("the own space was not created");
        }
        try {
            List<SpaceRoleAssignment> existing = new ArrayList<>();
            stub().listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(ownSpace.getId()).build())
                    .forEachRemaining(next -> existing.add(next.getAssignment()));
            SpaceRoleAssignment target = null;
            for (SpaceRoleAssignment assignment : existing) {
                if (!assignment.getPrincipal().getPrincipalId().equals(page.getAuthorId())) {
                    target = assignment;
                    break;
                }
            }
            if (target == null) {
                throw new Skip("the space has no role assignment of another principal");
            }
            String other = null;
            for (Iterator<ListSpaceRolesResponse> roles = stub().listSpaceRoles(
                    ListSpaceRolesRequest.getDefaultInstance()); roles.hasNext();) {
                String id = roles.next().getRole().getId();
                if (!id.equals(target.getRoleId())) {
                    other = id;
                    break;
                }
            }
            if (other == null) {
                throw new Skip("the site has no second space role");
            }
            stub().setSpaceRoleAssignments(SetSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(ownSpace.getId())
                    .addAssignments(target.toBuilder().setRoleId(other)).build());
            roleChanged = true;
            return "a " + target.getPrincipal().getPrincipalType() + " moved from role "
                    + target.getRoleId() + " to role " + other;
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
    }

    private String spaceRoleChangeEvent() throws Exception {
        if (!roleChanged) {
            throw new Skip("no role assignment was changed");
        }
        ConfluenceChange change = expectUnsure(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED),
                "space permissions",
                c -> c.getEntity().hasSpace() && c.getEntity().getEntityId().equals(ownSpace.getId()));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> space upsert with its permissions read again";
    }

    private String spacePermissionsEvent() throws Exception {
        if (!rolesSet) {
            throw new Skip("no role assignment was set");
        }
        ConfluenceChange change = expectUnsure(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED),
                "space permissions",
                c -> c.getEntity().hasSpace() && c.getEntity().getEntityId().equals(ownSpace.getId()));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> space upsert with its permissions read again";
    }

    // --- passes without the event queue ----------------------------------------------------

    /** What one pass sent. */
    private record PassResult(List<ConfluenceChange> changes, PassCompleted completed) {

        /** The first change about {@code entityId}, or {@code null}. */
        ConfluenceChange change(String entityId) {
            for (ConfluenceChange change : changes) {
                if (change.getEntity().getEntityId().equals(entityId)) {
                    return change;
                }
            }
            return null;
        }
    }

    /** The client end of a stream that is read until its first pass ends. */
    private static final class PassObserver implements StreamObserver<WatchChangesResponse> {
        private final List<ConfluenceChange> changes = new ArrayList<>();
        private final CompletableFuture<PassCompleted> done = new CompletableFuture<>();

        @Override
        public void onNext(WatchChangesResponse value) {
            if (value.hasChange() && !done.isDone()) {
                synchronized (changes) {
                    changes.add(value.getChange());
                }
            } else if (value.hasPassCompleted()) {
                done.complete(value.getPassCompleted());
            }
        }

        @Override
        public void onError(Throwable t) {
            done.completeExceptionally(t);
        }

        @Override
        public void onCompleted() {
            done.completeExceptionally(new IllegalStateException("the stream ended before its pass"));
        }

        List<ConfluenceChange> changes() {
            synchronized (changes) {
                return List.copyOf(changes);
            }
        }
    }

    /**
     * Runs one pass over the own space from {@code cursor}, on a new stream
     * of the service that has no event queue. The stream is ended after the
     * pass; the next one goes on with what this one learned to exist. The
     * pass reads concurrently, so its exchanges are one unordered group.
     */
    private PassResult pass(String cursor) throws Exception {
        PassObserver observer = new PassObserver();
        WatchChangesRequest request = WatchChangesRequest.newBuilder()
                .setSync(SyncRequest.newBuilder().addSpaceKeys(ownSpaceKey))
                .setResumeCursor(cursor)
                .setPollInterval(com.google.protobuf.Duration.newBuilder().setSeconds(86_400))
                .build();
        Context.CancellableContext context = Context.current().withCancellation();
        tape.unordered(true);
        Thread stream = Thread.ofVirtual().name("pass-stream").start(
                () -> context.run(() -> passes.watchChanges(request, observer)));
        try {
            PassCompleted completed = observer.done.get(PASS_WAIT.toSeconds(), TimeUnit.SECONDS);
            return new PassResult(observer.changes(), completed);
        } catch (ExecutionException e) {
            throw new AssertionError("the pass failed: " + Status.fromThrowable(e.getCause()));
        } catch (TimeoutException e) {
            throw new AssertionError("the pass did not end within " + PASS_WAIT);
        } finally {
            context.cancel(null);
            stream.interrupt();
            stream.join(Duration.ofSeconds(30));
            tape.unordered(false);
        }
    }

    private Page ownPage(String name) {
        return stub().createPage(CreatePageRequest.newBuilder().setSpaceId(ownSpace.getId())
                .setTitle(run + " " + name)
                .setBody(storage("<p>The " + name + " page of " + run + ".</p>")).build()).getPage();
    }

    private Comment ownComment(String text) {
        return stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                .setPageId(keptPage.getId()).setBody(storage("<p>" + text + " " + run + "</p>"))
                .build()).getComment();
    }

    private static Instant instant(Timestamp at) {
        return Instant.ofEpochSecond(at.getSeconds(), at.getNanos());
    }

    /**
     * Fills the own space: a page that stays, with a comment, an attachment
     * and a folder that will be removed, a page that will be purged and a
     * page that will be trashed. The passes start from a cursor one second
     * after the last of them was created, so none is crawled in full.
     */
    private String passSetup() throws Exception {
        if (ownSpace == null) {
            throw new Skip("the own space was not created");
        }
        keptPage = ownPage("kept");
        purgedPage = ownPage("purged");
        removedComment = ownComment("removed comment");
        removedAttachment = upload(keptPage.getId(), run + "-removed.txt",
                ("removed attachment " + run + "\n").getBytes(StandardCharsets.UTF_8));
        removedFolderId = stub().createFolder(CreateFolderRequest.newBuilder()
                .setSpaceId(ownSpace.getId()).setParentId(keptPage.getId())
                .setTitle(run + " removed folder").build()).getFolder().getId();
        trashedPage = ownPage("trashed");
        check(trashedPage.getVersion().hasCreatedAt(), "the last page answered no version time");
        passCursor = instant(trashedPage.getVersion().getCreatedAt()).plusSeconds(1).toString();
        return "pages " + keptPage.getId() + " (kept), " + purgedPage.getId() + ", "
                + trashedPage.getId() + "; comment " + removedComment.getId() + ", attachment "
                + removedAttachment.getId() + ", folder " + removedFolderId + "; cursor " + passCursor;
    }

    private void requirePassSetup() throws Skip {
        if (passCursor == null) {
            throw new Skip("the own space was not filled");
        }
    }

    /**
     * A comment and an attachment added to a page do not change its version.
     * A pass from a cursor after the page's last version sends them from its
     * CQL search and does not send the page again. The search index lags, so
     * the pass is run again until it does.
     */
    private String cqlPass() throws Exception {
        requirePassSetup();
        events.pause(Duration.ofSeconds(5));
        keptComment = ownComment("added comment");
        keptAttachment = upload(keptPage.getId(), run + "-added.txt",
                ("added attachment " + run + "\n").getBytes(StandardCharsets.UTF_8));
        String missing = "";
        for (int number = 1; number <= MAX_PASSES; number++) {
            if (number > 1) {
                events.pause(PASS_PAUSE);
            }
            PassResult result = pass(passCursor);
            ConfluenceChange comment = result.change(keptComment.getId());
            ConfluenceChange file = result.change(keptAttachment.getId());
            if (comment == null || file == null) {
                missing = (comment == null ? "the comment" : "") + (comment == null && file == null
                        ? " and " : "") + (file == null ? "the attachment" : "");
                continue;
            }
            for (ConfluenceChange change : List.of(comment, file)) {
                check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                        "operation " + change.getOperation());
                check(change.getSource() == ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL,
                        "source " + change.getSource());
                check(change.hasModifiedAt(), change.getEntity().getEntityId()
                        + " carries no modified_at, so it did not come from the CQL search");
            }
            check(comment.getEntity().hasComment(), "the comment change holds no comment");
            check(file.getEntity().hasAttachment(), "the attachment change holds no attachment");
            check(result.change(keptPage.getId()) == null,
                    "the page was sent again, so the pass crawled it in full");
            check(result.change(removedComment.getId()) == null,
                    "the comment from before the cursor was sent");
            check(!result.completed().getAbsenceDeletesOff(), "deletes by absence are off");
            return "pass " + number + " sent the comment and the attachment from the CQL search,"
                    + " not the page; " + result.changes().size() + " change(s) in the pass";
        }
        throw new AssertionError("after " + MAX_PASSES + " passes the CQL step had not sent "
                + missing);
    }

    private Map<String, String> removedItems() {
        Map<String, String> removed = new LinkedHashMap<>();
        removed.put(purgedPage.getId(), "the purged page");
        removed.put(trashedPage.getId(), "the trashed page");
        removed.put(removedComment.getId(), "the comment");
        removed.put(removedAttachment.getId(), "the attachment");
        removed.put(removedFolderId, "the folder");
        return removed;
    }

    /** Removes five items; the first pass that does not list them deletes nothing. */
    private String absenceFirstMiss() throws Exception {
        requirePassSetup();
        purgePage(purgedPage.getId());
        stub().deletePage(DeletePageRequest.newBuilder().setId(trashedPage.getId()).build());
        stub().deleteFooterComment(DeleteFooterCommentRequest.newBuilder()
                .setId(removedComment.getId()).build());
        stub().deleteAttachment(DeleteAttachmentRequest.newBuilder()
                .setId(removedAttachment.getId()).build());
        stub().deleteAttachment(DeleteAttachmentRequest.newBuilder()
                .setId(removedAttachment.getId()).setPurge(true).build());
        stub().deleteFolder(DeleteFolderRequest.newBuilder().setId(removedFolderId).build());
        absenceChecked = true;
        PassResult result = pass(passCursor);
        Map<String, String> removed = removedItems();
        List<String> early = new ArrayList<>();
        for (ConfluenceChange change : result.changes()) {
            if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
                early.add(removed.getOrDefault(change.getEntity().getEntityId(),
                        change.getEntity().getEntityId()));
            }
        }
        check(early.isEmpty(), "the first pass after the removal already deleted " + early);
        return "a page purged, a page trashed, a comment, an attachment and a folder removed; the"
                + " pass sent no delete (" + result.changes().size() + " change(s))";
    }

    /**
     * The passes after the first miss delete what is still not listed, once
     * a direct read confirms each; nothing else is deleted. A listing can
     * show a removed item a little longer, so the pass is run again until
     * all five deletes were sent.
     */
    private String absenceDeletes() throws Exception {
        if (!absenceChecked) {
            throw new Skip("nothing was removed");
        }
        Map<String, String> removed = removedItems();
        Set<String> deleted = new LinkedHashSet<>();
        PassResult result = null;
        int number = 0;
        while (deleted.size() < removed.size() && number < MAX_PASSES) {
            if (number > 0) {
                events.pause(PASS_PAUSE);
            }
            number++;
            result = pass(passCursor);
            for (ConfluenceChange change : result.changes()) {
                if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
                    String id = change.getEntity().getEntityId();
                    check(removed.containsKey(id), "pass " + number + " deleted " + id
                            + ", which was not removed");
                    deleted.add(id);
                }
            }
        }
        List<String> missing = new ArrayList<>();
        removed.forEach((id, name) -> {
            if (!deleted.contains(id)) {
                missing.add(name);
            }
        });
        check(missing.isEmpty(), "after " + number + " more pass(es) no delete was sent for "
                + missing);
        check(result.completed().getHeldDeleteCount() == 0, result.completed().getHeldDeleteCount()
                + " delete(s) are still held");
        absenceDeleted = true;
        return "after " + number + " more pass(es) deletes were sent for the purged page, the"
                + " trashed page, the comment, the attachment and the folder, and for nothing else";
    }

    /**
     * Restores the trashed page. A pass from a cursor after the restore does
     * not find it changed; it lists a page it no longer knows, reads it and
     * sends it.
     */
    private String absenceRepair() throws Exception {
        if (!absenceDeleted) {
            throw new Skip("the trashed page was not deleted by absence");
        }
        Page restoredPage;
        try {
            Page current = stub().getPage(GetPageRequest.newBuilder().setId(trashedPage.getId())
                    .build()).getPage();
            restoredPage = update(current, UpdatePageRequest.newBuilder()
                    .setTitle(trashedPage.getTitle()).setStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                    .setBody(storage("<p>The trashed page of " + run + ", restored.</p>")));
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the restore: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        check(restoredPage.getVersion().hasCreatedAt(), "the restored page answered no version time");
        String cursor = instant(restoredPage.getVersion().getCreatedAt()).plusSeconds(1).toString();
        for (int number = 1; number <= MAX_PASSES; number++) {
            if (number > 1) {
                events.pause(PASS_PAUSE);
            }
            PassResult result = pass(cursor);
            ConfluenceChange change = result.change(trashedPage.getId());
            if (change == null) {
                continue;
            }
            check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT
                    && change.getEntity().hasPage(), "the page was streamed as "
                    + change.getOperation());
            check(result.completed().getHeldRepairCount() == 0,
                    result.completed().getHeldRepairCount() + " repair(s) are still held");
            return "pass " + number + " from a cursor after the restore listed the page, read it"
                    + " and sent it at version "
                    + change.getEntity().getPage().getVersion().getNumber();
        }
        throw new AssertionError("after " + MAX_PASSES + " passes the restored page was not sent");
    }

    // --- CQL search ------------------------------------------------------------------------

    /** Searches the own space for its pages and the site's users for the caller; the index lags. */
    private String search() throws Exception {
        requirePassSetup();
        SearchResult found = null;
        SearchPage answered = null;
        int searches = 0;
        while (found == null && searches < MAX_PASSES) {
            if (searches > 0) {
                events.pause(PASS_PAUSE);
            }
            searches++;
            Iterator<SearchContentResponse> results = stub().searchContent(
                    SearchContentRequest.newBuilder()
                            .setCql("space = \"" + ownSpaceKey + "\" and type = page")
                            .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_SPACE)
                            .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_VERSION)
                            .build());
            while (results.hasNext()) {
                SearchContentResponse next = results.next();
                if (next.hasPage()) {
                    answered = next.getPage();
                } else if (next.getResult().getContent().getId().equals(keptPage.getId())) {
                    found = next.getResult();
                }
            }
        }
        check(found != null, "after " + searches + " search(es) SearchContent did not answer the"
                + " kept page");
        check(found.getContent().getTitle().equals(keptPage.getTitle()),
                "the title answered is " + found.getContent().getTitle());
        check(found.getContent().getSpaceKey().equals(ownSpaceKey),
                "the space key answered is " + found.getContent().getSpaceKey());
        check(found.getContent().getVersion().getNumber() == keptPage.getVersion().getNumber(),
                "the version answered is " + found.getContent().getVersion().getNumber());
        check(answered != null && answered.getTotalSize() >= 1, "no page of results was answered");
        String account = page.getAuthorId();
        int users = 0;
        boolean caller = false;
        Iterator<SearchUsersResponse> people = stub().searchUsers(SearchUsersRequest.newBuilder()
                .setCql("type = user").build());
        while (people.hasNext()) {
            SearchUsersResponse next = people.next();
            if (next.hasResult()) {
                users++;
                caller |= next.getResult().getUser().getAccountId().equals(account);
            }
        }
        check(caller, "SearchUsers answered " + users + " user(s) without the caller");
        return "SearchContent answered the kept page after " + searches + " search(es), "
                + answered.getTotalSize() + " result(s) in all; SearchUsers answered the caller among "
                + users + " user(s)";
    }

    // --- event checks ----------------------------------------------------------------------

    /** A page or blog post event streamed as a re-read upsert at {@code minVersion} or later. */
    private String contentEvent(ConfluenceEventObject object, ConfluenceEventAction action,
            int minVersion) throws Exception {
        boolean isBlog = object == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST;
        String id = isBlog ? blog.getId() : page.getId();
        Predicate<ConfluenceEvent> match = event -> isAbout(event, object, action, id);
        Predicate<ConfluenceChange> wanted = c -> (isBlog ? c.getEntity().hasBlogPost()
                : c.getEntity().hasPage()) && c.getEntity().getEntityId().equals(id);
        Drained drained = drainUntil(match, wanted);
        if (!isBlog && action == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED) {
            createdDrain = drained;
        }
        ConfluenceChange change = find(drained, match, wanted);
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        int version = isBlog ? change.getEntity().getBlogPost().getVersion().getNumber()
                : change.getEntity().getPage().getVersion().getNumber();
        String title = isBlog ? change.getEntity().getBlogPost().getTitle()
                : change.getEntity().getPage().getTitle();
        check(version >= minVersion, "re-read version " + version);
        check(title.equals(run), "re-read title differs");
        return event(change) + " -> " + (isBlog ? "blog post" : "page") + " upsert, version " + version;
    }

    /** A trashed or deleted page or blog post is streamed as a delete. */
    private String goneEvent(ConfluenceEventObject object, ConfluenceEventAction action)
            throws Exception {
        String id = object == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST
                ? blog.getId() : page.getId();
        ConfluenceChange change = expect(event -> isAbout(event, object, action, id),
                c -> c.getEntity().getEntityId().equals(id)
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> delete";
    }

    private static boolean isAbout(ConfluenceEvent event, ConfluenceEventObject object,
            ConfluenceEventAction action, String id) {
        return event.getObject() == object && event.getAction() == action
                && (id == null || event.getContentId().equals(id));
    }

    private static boolean onContainer(ConfluenceEvent event, String container, String id) {
        return event.getContainerId().equals(container) || event.getContentId().equals(id);
    }

    private boolean isSpace(ConfluenceEvent event, ConfluenceEventAction action) {
        return event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_SPACE
                && event.getAction() == action && event.getSpaceKey().equals(ownSpaceKey);
    }

    /** Waits for the event, drains, and answers the first matching change streamed. */
    private ConfluenceChange expect(Predicate<ConfluenceEvent> event,
            Predicate<ConfluenceChange> wanted) throws Exception {
        return find(drainUntil(event, wanted), event, wanted);
    }

    /**
     * Waits for an event Forge is not known to send for the change just
     * made; none within {@link #UNSURE_WAIT} ends the step as LOST.
     */
    private void awaitUnsure(Predicate<ConfluenceEvent> event, String what) throws Exception {
        try {
            events.await(event, UNSURE_WAIT);
        } catch (AssertionError e) {
            throw new Lost("Forge delivered no " + what + " event: " + e.getMessage());
        }
    }

    /** As {@link #expect}, for an event Forge is not known to send. */
    private ConfluenceChange expectUnsure(Predicate<ConfluenceEvent> event, String what,
            Predicate<ConfluenceChange> wanted) throws Exception {
        awaitUnsure(event, what);
        return find(drain(event, wanted), event, wanted);
    }

    /** One line about an event, for a failure message. */
    private static String brief(ConfluenceEvent event) {
        return event.getEventType() + " content=" + event.getContentId() + "/" + event.getContentType()
                + (event.getContentSubType().isEmpty() ? "" : "/" + event.getContentSubType())
                + (event.getContainerId().isEmpty() ? "" : " container=" + event.getContainerId() + "/"
                        + event.getContainerType())
                + (event.getLabelId().isEmpty() && event.getLabelName().isEmpty() ? ""
                        : " label=" + event.getLabelId() + "/" + event.getLabelName());
    }

    /**
     * Waits for the event, then drains until a change matching {@code wanted}
     * and stamped with a matching event is streamed, at most three drains.
     */
    private Drained drainUntil(Predicate<ConfluenceEvent> event, Predicate<ConfluenceChange> wanted)
            throws Exception {
        events.await(event);
        return drain(event, wanted);
    }

    /**
     * Drains until a change matching {@code wanted} and stamped with a
     * matching event is streamed, at most three drains.
     */
    private Drained drain(Predicate<ConfluenceEvent> event, Predicate<ConfluenceChange> wanted)
            throws Exception {
        List<ForgeEventQueue.Queued> taken = new ArrayList<>();
        List<WatchChangesResponse> streamed = new ArrayList<>();
        for (int round = 0; round < 3; round++) {
            service.drainNow();
            taken.addAll(awaitDrain());
            watched.drainTo(streamed);
            Drained drained = new Drained(taken, streamed);
            if (findOrNull(drained, event, wanted) != null) {
                return drained;
            }
        }
        List<String> seen = new ArrayList<>();
        for (WatchChangesResponse message : streamed) {
            if (message.hasChange()) {
                seen.add(message.getChange().getEntity().getEntityId() + " "
                        + message.getChange().getEvent().getEventType());
            } else if (message.hasUnresolvedEvent()) {
                ConfluenceEvent unresolved = message.getUnresolvedEvent();
                seen.add("unresolved " + unresolved.getEventType() + " content="
                        + unresolved.getContentId() + " type=" + unresolved.getContentType()
                        + " container=" + unresolved.getContainerId() + "/"
                        + unresolved.getContainerType());
            }
        }
        List<String> events = new ArrayList<>();
        for (ForgeEventQueue.Queued queued : taken) {
            if (events.size() < 30) {
                events.add(brief(queued.event()));
            }
        }
        throw new AssertionError("the drains took " + taken.size() + " event(s) " + events
                + " but streamed no matching change; streamed: " + seen);
    }

    private static ConfluenceChange find(Drained drained, Predicate<ConfluenceEvent> event,
            Predicate<ConfluenceChange> wanted) {
        ConfluenceChange change = findOrNull(drained, event, wanted);
        check(change != null, "no matching change was streamed");
        check(change.getSource() == ChangeSource.CHANGE_SOURCE_WEBHOOK, "source " + change.getSource());
        return change;
    }

    private static ConfluenceChange findOrNull(Drained drained, Predicate<ConfluenceEvent> event,
            Predicate<ConfluenceChange> wanted) {
        for (WatchChangesResponse message : drained.streamed()) {
            if (message.hasChange() && wanted.test(message.getChange())
                    && event.test(message.getChange().getEvent())) {
                return message.getChange();
            }
        }
        return null;
    }

    private List<ForgeEventQueue.Queued> awaitDrain() throws Exception {
        List<ForgeEventQueue.Queued> drained = watched.awaitDrain(STREAM_WAIT);
        drained.forEach(queued -> allTaken.putIfAbsent(queued.key(), queued));
        return drained;
    }

    // --- delivery --------------------------------------------------------------------------

    /**
     * How long Forge took to queue the events the run drained, one line per
     * event type: the count and the shortest, median and longest delay.
     */
    List<String> deliveries() {
        Map<String, List<Duration>> byType = new TreeMap<>();
        for (ForgeEventQueue.Queued queued : allTaken.values()) {
            Duration delay = delay(queued);
            if (delay != null) {
                byType.computeIfAbsent(queued.event().getEventType(), type -> new ArrayList<>())
                        .add(delay);
            }
        }
        List<String> lines = new ArrayList<>();
        byType.forEach((type, delays) -> {
            delays.sort(null);
            lines.add(type + ": " + delays.size() + " event(s), queued " + seconds(delays.getFirst())
                    + " / " + seconds(delays.get(delays.size() / 2)) + " / " + seconds(delays.getLast())
                    + " after they happened (shortest / median / longest)");
        });
        return lines;
    }

    /** When the Forge app stored an event, read from its queue key; null when the key holds no time. */
    static Instant stored(ForgeEventQueue.Queued queued) {
        String key = queued.key();
        int start = key.indexOf(':');
        int end = key.indexOf(':', start + 1);
        if (start < 0 || end < 0) {
            return null;
        }
        try {
            return Instant.ofEpochMilli(Long.parseLong(key.substring(start + 1, end)));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** The time between an event and the moment the Forge app queued it; null when either is unknown. */
    static Duration delay(ForgeEventQueue.Queued queued) {
        Instant stored = stored(queued);
        if (stored == null || !queued.event().hasOccurredAt()) {
            return null;
        }
        Instant occurred = Instant.ofEpochSecond(queued.event().getOccurredAt().getSeconds(),
                queued.event().getOccurredAt().getNanos());
        return Duration.between(occurred, stored);
    }

    private static String lag(ForgeEventQueue.Queued queued) {
        Duration delay = delay(queued);
        return delay == null ? "an unknown time" : seconds(delay);
    }

    private static String seconds(Duration delay) {
        return String.format(Locale.ROOT, "%.1f s", delay.toMillis() / 1000.0);
    }

    // --- helpers ---------------------------------------------------------------------------

    /** Updates a page; a conflict re-reads the version and retries, at most five times. */
    private Page update(Page current, UpdatePageRequest.Builder request) throws InterruptedException {
        int version = current.getVersion().getNumber();
        for (int attempt = 1; ; attempt++) {
            try {
                return stub().updatePage(request.setId(current.getId()).setExpectedVersion(version)
                        .build()).getPage();
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.ABORTED || attempt == 5) {
                    throw e;
                }
                events.pause(Duration.ofSeconds(attempt));
                version = stub().getPage(GetPageRequest.newBuilder().setId(current.getId()).build())
                        .getPage().getVersion().getNumber();
            }
        }
    }

    private ContentPermissionPrincipal self() {
        return ContentPermissionPrincipal.newBuilder()
                .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                .setPrincipalId(page.getAuthorId()).build();
    }

    private String pageBody(String suffix) {
        return "<p>Change feed run " + run + suffix + ".</p><ac:task-list><ac:task><ac:task-id>1"
                + "</ac:task-id><ac:task-status>incomplete</ac:task-status><ac:task-body>check the"
                + " change feed</ac:task-body></ac:task></ac:task-list>";
    }

    private void purgePage(String id) {
        try {
            stub().deletePage(DeletePageRequest.newBuilder().setId(id).build());
        } catch (StatusRuntimeException e) {
            // Already trashed or gone.
        }
        try {
            stub().deletePage(DeletePageRequest.newBuilder().setId(id).setPurge(true).build());
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw e;
            }
        }
    }

    private void purgeBlog(String id) {
        try {
            stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(id).build());
        } catch (StatusRuntimeException e) {
            // Already trashed or gone.
        }
        try {
            stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(id).setPurge(true).build());
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw e;
            }
        }
    }

    private Attachment upload(String contentId, String fileName, byte[] bytes) throws Exception {
        return upload(contentId, fileName, bytes, false);
    }

    /** Uploads a file; with {@code replace} a file of that name gets a new version. */
    private Attachment upload(String contentId, String fileName, byte[] bytes, boolean replace)
            throws Exception {
        List<UploadAttachmentResponse> answers = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<UploadAttachmentRequest> frames = ConfluenceServiceGrpc.newStub(channel)
                .uploadAttachment(new StreamObserver<>() {
                    @Override
                    public void onNext(UploadAttachmentResponse value) {
                        synchronized (answers) {
                            answers.add(value);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        failure.set(t);
                        done.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        done.countDown();
                    }
                });
        frames.onNext(UploadAttachmentRequest.newBuilder().setHeader(UploadAttachmentHeader.newBuilder()
                .setContentId(contentId).setFileName(fileName).setMediaType("text/plain")
                .setComment("live change run").setMinorEdit(true).setReplaceExisting(replace))
                .build());
        frames.onNext(UploadAttachmentRequest.newBuilder().setChunk(ByteString.copyFrom(bytes)).build());
        frames.onNext(UploadAttachmentRequest.newBuilder()
                .setEnd(UploadAttachmentEnd.getDefaultInstance()).build());
        frames.onCompleted();
        check(done.await(2, TimeUnit.MINUTES), "the upload did not finish in time");
        if (failure.get() != null) {
            throw Status.fromThrowable(failure.get()).asRuntimeException();
        }
        synchronized (answers) {
            check(!answers.isEmpty() && answers.getLast().hasAttachment(),
                    "the upload did not end with the attachment");
            return answers.getLast().getAttachment();
        }
    }

    private static String event(ConfluenceChange change) {
        return change.getEvent().getEventType();
    }

    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub() {
        return confluence.withDeadlineAfter(CALL_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    private static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
