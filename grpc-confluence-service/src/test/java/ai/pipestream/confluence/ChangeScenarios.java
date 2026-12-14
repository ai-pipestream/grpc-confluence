package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.ManagedChannel;
import java.util.List;

/**
 * Every step of a {@code ConfluenceChangeService.WatchChanges} run fed by the
 * Forge event queue, shared by the live recording and the replay. Each step's
 * REST and queue exchanges are saved under its id.
 *
 * <p>This class lists the steps in run order, runs each one and cleans up. The steps live in
 * classes by subject over the state {@link ChangeSteps} shares.</p>
 */
final class ChangeScenarios extends ChangeSteps {
    private final WatchChangeSteps watchSteps;
    private final PageChangeSteps pages;
    private final CommentAttachmentChangeSteps commentsAndAttachments;
    private final BlogChangeSteps blogs;
    private final ItemChangeSteps items;
    private final GroupChangeSteps groups;
    private final LabelChangeSteps labels;
    private final SpaceChangeSteps spaces;
    private final PassChangeSteps passSteps;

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
        super(channel, service, spaceKey, run, memberSteps, events, queue, second, passes, tape);
        this.watchSteps = new WatchChangeSteps(this);
        this.pages = new PageChangeSteps(this);
        this.commentsAndAttachments = new CommentAttachmentChangeSteps(this);
        this.blogs = new BlogChangeSteps(this);
        this.items = new ItemChangeSteps(this);
        this.groups = new GroupChangeSteps(this);
        this.labels = new LabelChangeSteps(this);
        this.spaces = new SpaceChangeSteps(this);
        this.passSteps = new PassChangeSteps(this);
    }

    /** Every step, in run order. */
    List<Scenario> all() {
        ConfluenceEventObject pageObject = ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE;
        ConfluenceEventObject blogObject = ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST;
        return List.of(
                new Scenario("01-watch-start", "WatchChanges (open, first drain)", watchSteps::watchStart),
                new Scenario("02-create-pages", "CreatePage (with a task, and a parent)",
                        pages::createPages),
                new Scenario("03-created-event", "page created event resolved", () -> contentEvent(
                        pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, 1)),
                new Scenario("04-event-expiry", "queued event expires 7 days after it happened",
                        watchSteps::eventExpiry),
                new Scenario("05-update-page", "UpdatePage", pages::updatePage),
                new Scenario("06-updated-event", "page updated event resolved", () -> contentEvent(
                        pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, 2)),
                new Scenario("06a-add-label", "AddLabels (page)", labels::addLabel),
                new Scenario("06b-label-added-event", "label added event resolved",
                        labels::labelAddedEvent),
                new Scenario("06c-remove-label", "RemoveLabel (page)", labels::removeLabel),
                new Scenario("06d-label-removed-event", "label removed event resolved",
                        labels::labelRemovedEvent),
                new Scenario("07-move-page", "UpdatePage (new parent)", pages::movePage),
                new Scenario("08-moved-event", "page moved event resolved", pages::movedEvent),
                new Scenario("08m-move-before", "MovePage (before a page, under its parent)",
                        pages::moveBefore),
                new Scenario("08n-move-before-event", "page moved event resolved (move with a position)",
                        pages::moveBeforeEvent),
                new Scenario("08o-move-after", "MovePage (after its sibling)", pages::moveAfter),
                new Scenario("08p-reordered-event", "children reordered event resolved",
                        pages::reorderedEvent),
                new Scenario("08a-copy-page", "CopyPage", pages::copyPage),
                new Scenario("08b-copied-event", "page copied event resolved", pages::copiedEvent),
                new Scenario("08c-archive-copy", "ArchivePages", pages::archiveCopy),
                new Scenario("08d-archived-event", "page archived event resolved", pages::archivedEvent),
                new Scenario("08e-update-archived", "UpdatePage (archived page) is refused",
                        pages::updateArchived),
                new Scenario("08f-copy-hierarchy", "CopyPageHierarchy", pages::copyHierarchy),
                new Scenario("08g-hierarchy-copied-event", "copied page tree event resolved",
                        pages::hierarchyCopiedEvent),
                new Scenario("09-create-comment", "CreateFooterComment", commentsAndAttachments::createComment),
                new Scenario("10-comment-created-event", "comment created event resolved",
                        () -> commentsAndAttachments.commentEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, 1)),
                new Scenario("11-update-comment", "UpdateFooterComment", commentsAndAttachments::updateComment),
                new Scenario("12-comment-updated-event", "comment updated event resolved",
                        () -> commentsAndAttachments.commentEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, 2)),
                new Scenario("13-delete-comment", "DeleteFooterComment", commentsAndAttachments::deleteComment),
                new Scenario("14-comment-deleted-event", "comment deleted event resolved",
                        commentsAndAttachments::commentDeletedEvent),
                new Scenario("15-upload-attachment", "UploadAttachment", commentsAndAttachments::uploadAttachment),
                new Scenario("16-attachment-created-event", "attachment created event resolved",
                        commentsAndAttachments::attachmentCreatedEvent),
                new Scenario("16a-update-attachment", "UploadAttachment (new version of the file)",
                        commentsAndAttachments::updateAttachment),
                new Scenario("16b-attachment-updated-event", "attachment updated event resolved",
                        commentsAndAttachments::attachmentUpdatedEvent),
                new Scenario("17-trash-attachment", "DeleteAttachment (trash)",
                        () -> commentsAndAttachments.deleteAttachment(false)),
                new Scenario("18-attachment-trashed-event", "attachment trashed event resolved",
                        () -> commentsAndAttachments.attachmentGoneEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED)),
                new Scenario("19-purge-attachment", "DeleteAttachment (purge)",
                        () -> commentsAndAttachments.deleteAttachment(true)),
                new Scenario("20-attachment-deleted-event", "attachment deleted event resolved",
                        () -> commentsAndAttachments.attachmentGoneEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED)),
                new Scenario("21-restrict-page", "AddContentPermissions (page)", pages::restrictPage),
                new Scenario("22-restricted-event", "page permissions event carries the permission",
                        pages::restrictedEvent),
                new Scenario("23-unrestrict-page", "DeleteContentPermissions (page)",
                        pages::unrestrictPage),
                new Scenario("24-unrestricted-event", "page permissions event drops the permission",
                        pages::unrestrictedEvent),
                new Scenario("24a-create-folder", "CreateFolder", () -> items.createItem(Item.FOLDER)),
                new Scenario("24a1-folder-created-event", "folder created event resolved",
                        () -> items.itemCreatedEvent(Item.FOLDER)),
                new Scenario("24a2-restrict-folder", "AddContentPermissions (folder)",
                        () -> items.restrictItem(Item.FOLDER)),
                new Scenario("24b-folder-restricted-event", "folder permissions event carries the permission",
                        () -> items.itemRestrictedEvent(Item.FOLDER)),
                new Scenario("24c-unrestrict-folder", "DeleteContentPermissions (folder)",
                        () -> items.unrestrictItem(Item.FOLDER)),
                new Scenario("24d-folder-unrestricted-event",
                        "folder permissions event drops the permission",
                        () -> items.itemUnrestrictedEvent(Item.FOLDER)),
                new Scenario("24e-create-whiteboard", "CreateWhiteboard",
                        () -> items.createItem(Item.WHITEBOARD)),
                new Scenario("24e1-whiteboard-created-event", "whiteboard created event resolved",
                        () -> items.itemCreatedEvent(Item.WHITEBOARD)),
                new Scenario("24e2-restrict-whiteboard", "AddContentPermissions (whiteboard)",
                        () -> items.restrictItem(Item.WHITEBOARD)),
                new Scenario("24f-whiteboard-restricted-event",
                        "whiteboard permissions event carries the permission",
                        () -> items.itemRestrictedEvent(Item.WHITEBOARD)),
                new Scenario("24g-unrestrict-whiteboard", "DeleteContentPermissions (whiteboard)",
                        () -> items.unrestrictItem(Item.WHITEBOARD)),
                new Scenario("24h-whiteboard-unrestricted-event",
                        "whiteboard permissions event drops the permission",
                        () -> items.itemUnrestrictedEvent(Item.WHITEBOARD)),
                new Scenario("24i-create-database", "CreateDatabase", () -> items.createItem(Item.DATABASE)),
                new Scenario("24i1-database-created-event", "database created event resolved",
                        () -> items.itemCreatedEvent(Item.DATABASE)),
                new Scenario("24i2-restrict-database", "AddContentPermissions (database)",
                        () -> items.restrictItem(Item.DATABASE)),
                new Scenario("24j-database-restricted-event",
                        "database permissions event carries the permission",
                        () -> items.itemRestrictedEvent(Item.DATABASE)),
                new Scenario("24k-unrestrict-database", "DeleteContentPermissions (database)",
                        () -> items.unrestrictItem(Item.DATABASE)),
                new Scenario("24l-database-unrestricted-event",
                        "database permissions event drops the permission",
                        () -> items.itemUnrestrictedEvent(Item.DATABASE)),
                new Scenario("24m-create-smart-link", "CreateSmartLink",
                        () -> items.createItem(Item.SMART_LINK)),
                new Scenario("24n-smart-link-created-event", "Smart Link created event resolved",
                        () -> items.itemCreatedEvent(Item.SMART_LINK)),
                new Scenario("25-complete-task", "UpdateTask (complete)", pages::completeTask),
                new Scenario("26-task-event", "task updated event resolved", pages::taskEvent),
                new Scenario("27-create-blog", "CreateBlogPost", blogs::createBlog),
                new Scenario("28-blog-created-event", "blog post created event resolved",
                        () -> contentEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, 1)),
                new Scenario("29-update-blog", "UpdateBlogPost", blogs::updateBlog),
                new Scenario("30-blog-updated-event", "blog post updated event resolved",
                        () -> contentEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, 2)),
                new Scenario("30a-restrict-blog", "AddContentPermissions (blog post)",
                        blogs::restrictBlog),
                new Scenario("30b-blog-restricted-event",
                        "blog post permissions event carries the permission",
                        blogs::blogRestrictedEvent),
                new Scenario("30c-unrestrict-blog", "DeleteContentPermissions (blog post)",
                        blogs::unrestrictBlog),
                new Scenario("30d-blog-unrestricted-event",
                        "blog post permissions event drops the permission",
                        blogs::blogUnrestrictedEvent),
                new Scenario("31-blog-comment", "CreateFooterComment (blog post)", blogs::blogComment),
                new Scenario("32-blog-comment-event", "blog comment event re-reads the blog post",
                        blogs::blogCommentEvent),
                new Scenario("33-trash-blog", "DeleteBlogPost (trash)", () -> blogs.deleteBlog(false)),
                new Scenario("34-blog-trashed-event", "blog post trashed event resolved",
                        () -> goneEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED)),
                new Scenario("34a-restore-blog", "UpdateBlogPost (restore from trash)",
                        blogs::restoreBlog),
                new Scenario("34b-blog-restored-event", "blog post restored event resolved",
                        blogs::blogRestoredEvent),
                new Scenario("35-purge-blog", "DeleteBlogPost (purge)", this::purgeBlog),
                new Scenario("36-blog-deleted-event", "blog post deleted event resolved",
                        () -> goneEvent(blogObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED)),
                new Scenario("37-backlog", "backlog of " + BACKLOG + " page updates", watchSteps::backlog),
                new Scenario("38-trash-page", "DeletePage (trash)", pages::trashPage),
                new Scenario("39-trashed-event", "page trashed event resolved",
                        () -> goneEvent(pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED)),
                new Scenario("40-restore-page", "UpdatePage (restore from trash)", pages::restorePage),
                new Scenario("41-restored-event", "page restored event resolved", pages::restoredEvent),
                new Scenario("42-purge-page", "DeletePage (purge)", this::purgePage),
                new Scenario("43-deleted-event", "page deleted event resolved",
                        () -> goneEvent(pageObject, ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED)),
                new Scenario("43a-create-live-doc", "CreatePage (live doc)", pages::createLiveDoc),
                new Scenario("43b-live-doc-event", "live doc created event resolved",
                        pages::liveDocEvent),
                new Scenario("44-create-space", "CreateSpace (own throwaway space)", spaces::createSpace),
                new Scenario("45-space-created-event", "space created event resolved",
                        spaces::spaceCreatedEvent),
                new Scenario("45a-space-roles",
                        "SetSpaceRoleAssignments (own throwaway space, re-sets one assignment)",
                        spaces::setSpaceRoles),
                new Scenario("45b-space-permissions-event", "space permissions event resolved",
                        spaces::spacePermissionsEvent),
                new Scenario("45b1-space-role-change",
                        "SetSpaceRoleAssignments (own throwaway space, another role for one principal)",
                        spaces::changeSpaceRole),
                new Scenario("45b2-space-role-change-event",
                        "space permissions event resolved (after a role change)",
                        spaces::spaceRoleChangeEvent),
                new Scenario("45c-pass-setup",
                        "CreatePage, CreateFooterComment, UploadAttachment, CreateFolder (own space)",
                        passSteps::passSetup),
                new Scenario("45d-cql-pass",
                        "WatchChanges pass without the event queue: the CQL step finds a new comment"
                                + " and attachment",
                        passSteps::cqlPass),
                new Scenario("45e-absence-first-miss",
                        "pass after deletes: nothing is deleted on the first miss",
                        passSteps::absenceFirstMiss),
                new Scenario("45f-absence-deletes",
                        "pass after the second miss: deletes by absence, each confirmed by a read",
                        passSteps::absenceDeletes),
                new Scenario("45g-absence-repair",
                        "pass after a restore: the page deleted by absence is read again and sent",
                        passSteps::absenceRepair),
                new Scenario("45h-search", "SearchContent, SearchUsers", passSteps::search),
                new Scenario("46-delete-space", "DeleteSpace (own throwaway space)", spaces::deleteSpace),
                new Scenario("47-space-deleted-event", "space deleted event resolved",
                        spaces::spaceDeletedEvent),
                new Scenario("47a-create-group", "CreateGroup (throwaway), GetGroup, ListGroups",
                        groups::createGroup),
                new Scenario("47b-group-created-event", "group created event resolved",
                        groups::groupCreatedEvent),
                new Scenario("47c-group-members", "AddGroupMember, RemoveGroupMember (the caller)",
                        groups::groupMembers),
                new Scenario("47d-delete-group", "DeleteGroup (throwaway)", groups::deleteGroup),
                new Scenario("47e-group-deleted-event", "group deleted event resolved",
                        groups::groupDeletedEvent),
                new Scenario("47f-two-collectors", "two collectors on one queue",
                        watchSteps::twoCollectors),
                new Scenario("48-watch-stop", "WatchChanges (cancel)", watchSteps::watchStop));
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
        if (fixture.watch != null) {
            fixture.watch.cancel(null);
        }
        if (fixture.secondWatch != null) {
            fixture.secondWatch.cancel(null);
        }
        for (Runnable cleanup : cleanups.reversed()) {
            try {
                cleanup.run();
            } catch (RuntimeException e) {
                rows.add(new Row("cleanup", "clean up", "FAIL", String.valueOf(e)));
            }
        }
    }
}
