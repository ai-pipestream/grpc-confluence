package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.Iterator;
import java.util.Set;
import java.util.function.Predicate;

/**
 * The change steps of pages: create, update, move, reorder, restrictions, tasks, trash and
 * restore, copies, archive and live docs.
 */
final class PageChangeSteps extends ChangeSteps {

    PageChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    private static final String TREE_COPY_PREFIX = "Copy of ";
    private String copyId;
    private boolean archived;
    private String treeCopyId;
    private Page liveDoc;
    private Page sibling;

    String createPages() {
        fixture.parent = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setTitle(run + " parent").setBody(storage("<p>Parent for " + run + ".</p>")).build())
                .getPage();
        String parentId = fixture.parent.getId();
        cleanups.add(() -> purgePage(parentId));
        fixture.page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setTitle(run).setBody(storage(pageBody(""))).build()).getPage();
        String pageId = fixture.page.getId();
        cleanups.add(() -> purgePage(pageId));
        return "page " + fixture.page.getId() + ", parent " + fixture.parent.getId();
    }

    String updatePage() throws InterruptedException {
        fixture.page = update(fixture.page, UpdatePageRequest.newBuilder().setTitle(run).setBody(storage(pageBody(
                ", edited"))));
        check(fixture.page.getVersion().getNumber() == 2, "version is " + fixture.page.getVersion().getNumber());
        return "version " + fixture.page.getVersion().getNumber();
    }

    String movePage() throws InterruptedException {
        fixture.page = update(fixture.page, UpdatePageRequest.newBuilder().setTitle(run).setParentId(fixture.parent.getId())
                .setBody(storage(pageBody(", edited"))));
        return "parent " + fixture.parent.getId();
    }

    /** A move through the API arrives as a moved or an updated page event. */
    String movedEvent() throws Exception {
        ConfluenceChange change = expect(event -> (isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED, fixture.page.getId())
                || isAbout(event, ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED, fixture.page.getId())),
                c -> c.getEntity().hasPage() && c.getEntity().getEntityId().equals(fixture.page.getId())
                        && c.getEntity().getPage().getParentId().equals(fixture.parent.getId()));
        return event(change) + " -> page upsert under the new parent";
    }

    String moveBefore() {
        sibling = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setParentId(fixture.page.getId()).setTitle(run + " sibling")
                .setBody(storage("<p>Moved by " + run + ".</p>")).build()).getPage();
        String id = sibling.getId();
        cleanups.add(() -> purgePage(id));
        stub().movePage(MovePageRequest.newBuilder().setPageId(id)
                .setPosition(MovePagePosition.MOVE_PAGE_POSITION_BEFORE).setTargetId(fixture.page.getId()).build());
        String readParent = stub().getPage(GetPageRequest.newBuilder().setId(id).build()).getPage()
                .getParentId();
        check(readParent.equals(fixture.parent.getId()), "the parent read back is " + readParent);
        return "page " + id + " moved from under the page to before it; parent read back";
    }

    String moveBeforeEvent() throws Exception {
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
                        && c.getEntity().getPage().getParentId().equals(fixture.parent.getId()));
        return event(change) + " -> page upsert under the new parent";
    }

    String moveAfter() throws Skip {
        if (sibling == null) {
            throw new Skip("no page was moved");
        }
        stub().movePage(MovePageRequest.newBuilder().setPageId(sibling.getId())
                .setPosition(MovePagePosition.MOVE_PAGE_POSITION_AFTER).setTargetId(fixture.page.getId()).build());
        return "page " + sibling.getId() + " moved to after its sibling";
    }

    /** A new order of a page's children arrives as an event about the parent or the moved page. */
    String reorderedEvent() throws Exception {
        if (sibling == null) {
            throw new Skip("no page was moved");
        }
        Set<String> ids = Set.of(fixture.parent.getId(), sibling.getId(), fixture.page.getId());
        ConfluenceChange change = expectUnsure(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE
                && ids.contains(event.getContentId())
                && (event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CHILDREN_REORDERED
                        || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED),
                "children reordered",
                c -> c.getEntity().hasPage() && ids.contains(c.getEntity().getEntityId()));
        return event(change) + " -> page upsert of "
                + (change.getEntity().getEntityId().equals(fixture.parent.getId()) ? "the parent"
                        : "the moved page or its sibling");
    }

    private ContentRef pageRef() {
        return ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId(fixture.page.getId())
                .build();
    }

    String restrictPage() {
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
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED, fixture.page.getId());
    }

    String restrictedEvent() throws Exception {
        String owner = "page:" + fixture.page.getId() + "/permission/";
        ConfluenceChange change = expect(permissionsEvent(), c -> c.getEntity().hasContentPermission()
                && c.getEntity().getEntityId().startsWith(owner)
                && c.getEntity().getContentPermission().getPrincipal().getPrincipalId()
                        .equals(fixture.page.getAuthorId()));
        return event(change) + " -> " + change.getEntity().getContentPermission().getOperation()
                + " permission for the author";
    }

    String unrestrictPage() {
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(pageRef())
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build());
        stub().deleteContentPermissions(DeleteContentPermissionsRequest.newBuilder()
                .setContent(pageRef()).setAllowSelfLockout(true).build());
        return "open; direct permissions removed";
    }

    String unrestrictedEvent() throws Exception {
        String state = "page:" + fixture.page.getId() + "/restriction-state";
        String owner = "page:" + fixture.page.getId() + "/permission/";
        Predicate<ConfluenceChange> isState = c -> c.getEntity().getEntityId().equals(state);
        Drained drained = drainUntil(permissionsEvent(), isState);
        ConfluenceChange restriction = find(drained, permissionsEvent(), isState);
        String eventId = restriction.getEvent().getEventId();
        for (WatchedChanges.Streamed message : drained.streamed()) {
            if (message.hasChange() && message.getChange().getEvent().getEventId().equals(eventId)) {
                check(!message.getChange().getEntity().getEntityId().startsWith(owner),
                        "a direct permission is still streamed: "
                                + message.getChange().getEntity().getEntityId());
            }
        }
        return event(restriction) + " -> restriction state "
                + restriction.getEntity().getRestrictionState().getState() + ", no direct permission";
    }

    String completeTask() throws Exception {
        Task task = null;
        for (int attempt = 0; attempt < 15 && task == null; attempt++) {
            Iterator<ListTasksResponse> tasks = stub().listTasks(ListTasksRequest.newBuilder()
                    .addPageIds(fixture.page.getId()).build());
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

    String taskEvent() throws Exception {
        Predicate<ConfluenceEvent> match = event ->
                event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_TASK
                        && event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED;
        ConfluenceChange change = expect(match, c -> c.getEntity().hasPage()
                && c.getEntity().getEntityId().equals(fixture.page.getId()));
        return event(change) + " -> page upsert";
    }

    String trashPage() {
        stub().deletePage(DeletePageRequest.newBuilder().setId(fixture.page.getId()).build());
        return "trashed";
    }

    String restorePage() throws Skip, InterruptedException {
        try {
            fixture.page = stub().getPage(GetPageRequest.newBuilder().setId(fixture.page.getId()).build()).getPage();
            fixture.page = update(fixture.page, UpdatePageRequest.newBuilder().setTitle(run)
                    .setStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                    .setBody(storage(pageBody(", restored"))));
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the restore: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        fixture.restored = true;
        return "restored at version " + fixture.page.getVersion().getNumber();
    }

    String restoredEvent() throws Exception {
        if (!fixture.restored) {
            throw new Skip("the page was not restored");
        }
        return contentEvent(ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_RESTORED, 1);
    }

    // --- copies and the archive ------------------------------------------------------------

    String copyPage() {
        Page copy = stub().copyPage(CopyPageRequest.newBuilder().setId(fixture.page.getId())
                .setDestination(CopyPageDestination.newBuilder().setParentPageId(fixture.parent.getId()))
                .setPageTitle(run + " copy").build()).getPage();
        check(!copy.getId().isEmpty(), "the copy answered no id");
        copyId = copy.getId();
        String id = copyId;
        cleanups.add(() -> purgePage(id));
        check(!copyId.equals(fixture.page.getId()), "the copy has the id of its source");
        Page read = stub().getPage(GetPageRequest.newBuilder().setId(copyId).build()).getPage();
        check(read.getTitle().equals(run + " copy"), "the title read back is " + read.getTitle());
        check(read.getParentId().equals(fixture.parent.getId()), "the parent read back is " + read.getParentId());
        check(copy.getTitle().equals(read.getTitle()) && copy.getParentId().equals(read.getParentId())
                && copy.getSpaceId().equals(fixture.space.getId()), "the answer differs from the page read back");
        return "copy " + copyId + " under the parent";
    }

    String copiedEvent() throws Exception {
        if (copyId == null) {
            throw new Skip("the page was not copied");
        }
        ConfluenceChange change = expect(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE
                && event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_COPIED
                && (event.getContentId().equals(copyId) || event.getOriginContentId().equals(fixture.page.getId())),
                c -> c.getEntity().hasPage() && c.getEntity().getEntityId().equals(copyId)
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT);
        return event(change) + " -> page upsert of the copy, origin "
                + (change.getEvent().getOriginContentId().equals(fixture.page.getId()) ? "the page" : "not named");
    }

    String archiveCopy() throws Exception {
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

    String archivedEvent() throws Exception {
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
    String updateArchived() throws Exception {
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

    String copyHierarchy() throws Exception {
        Page root = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setParentId(fixture.parent.getId()).setTitle(run + " tree")
                .setBody(storage("<p>Tree of " + run + ".</p>")).build()).getPage();
        String rootId = root.getId();
        cleanups.add(() -> purgePage(rootId));
        Page leaf = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setParentId(rootId).setTitle(run + " tree leaf")
                .setBody(storage("<p>Leaf of " + run + ".</p>")).build()).getPage();
        String leafId = leaf.getId();
        cleanups.add(() -> purgePage(leafId));
        String task = stub().copyPageHierarchy(CopyPageHierarchyRequest.newBuilder().setId(rootId)
                .setDestinationPageId(fixture.parent.getId())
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
                            .setType(ContentType.CONTENT_TYPE_PAGE).setId(fixture.parent.getId())).build());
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
    String hierarchyCopiedEvent() throws Exception {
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

    // --- a live doc ------------------------------------------------------------------------

    String createLiveDoc() throws Skip {
        try {
            liveDoc = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                    .setParentId(fixture.parent.getId()).setTitle(run + " live")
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
    String liveDocEvent() throws Exception {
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
}
