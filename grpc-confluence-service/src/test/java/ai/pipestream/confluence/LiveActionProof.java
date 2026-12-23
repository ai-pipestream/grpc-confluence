package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.CopyPageDestination;
import ai.pipestream.confluence.v1.CopyPageRequest;
import ai.pipestream.confluence.v1.CopyPageResponse;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.MovePagePosition;
import ai.pipestream.confluence.v1.MovePageRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleResponse;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.WriteReceipt;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BinaryOperator;

/**
 * The steps that prove the custom actions that change Confluence against a
 * site: one item of each kind is made, changed and deleted through
 * InvokeAction alone (an attachment is made through Write, which has no
 * action), every receipt is checked against a read of the entity right
 * after, and one pass of the space must send each written entity with the
 * revision of its last receipt. A page tree is copied, archived and deleted
 * through the actions that wait for a background task. A step never throws:
 * its outcome is a code.
 * The run deletes what it made.
 *
 * <p>This class runs the steps in order and deletes what the run made. The steps live in
 * classes by subject over the state {@link ActionProofSteps} shares.</p>
 */
final class LiveActionProof extends ActionProofSteps {    private final AccessActionSteps access;
    private final TenantActionSteps tenant;
    private final ContentActionSteps content;
    private final TreeActionSteps tree;

    /**
     * Creates the proof.
     *
     * @param platform the platform the connector is registered in
     * @param connectionId the connection to act through
     * @param space the space the run stays in
     * @param run the prefix of every title the run makes; at most 40 characters
     */
    LiveActionProof(PlatformStack platform, String connectionId, EntityRef space, String run) {
        this(platform, connectionId, space, run, null);
    }

    /**
     * Creates the proof with the steps that make a space of their own.
     *
     * @param platform the platform the connector is registered in
     * @param connectionId the connection to act through
     * @param space the space the run stays in
     * @param run the prefix of every title the run makes; at most 40 characters
     * @param spaceDeleter deletes a space by its key and id (empty when the create
     *        answered none) and answers {@code OK}, {@code NOT_FOUND} or another
     *        outcome code; null leaves the steps on a space of the run's own out
     */
    LiveActionProof(PlatformStack platform, String connectionId, EntityRef space, String run,
            BinaryOperator<String> spaceDeleter) {
        super(platform, connectionId, space, run, spaceDeleter);
        this.access = new AccessActionSteps(this);
        this.tenant = new TenantActionSteps(this, access);
        this.content = new ContentActionSteps(this);
        this.tree = new TreeActionSteps(this);
    }

    /**
     * Makes the run create, change and delete custom content.
     *
     * @param type the type of custom content the site knows; null or empty leaves the steps out
     * @return this proof
     */
    LiveActionProof withCustomContent(String type) {
        fixture.customContentType = type == null ? "" : type;
        return this;
    }

    /**
     * Names the account the connection signs in with.
     *
     * @param nonAdmin whether it is no admin, so that each {@link AdminOnly} action must be refused
     * @return this proof
     */
    LiveActionProof withNonAdmin(boolean nonAdmin) {
        fixture.nonAdmin = nonAdmin;
        return this;
    }

    /**
     * Runs every step and deletes what the run made.
     *
     * @return the outcome of each step, by its label
     */
    Map<String, String> run() {
        try {
            steps();
        } catch (Exception e) {
            outcomes.put("the run", "ABORTED_" + (e instanceof StatusRuntimeException status
                    ? status.getStatus().getCode().name() : e.getClass().getSimpleName()));
        } finally {
            cleanUp();
        }
        return outcomes;
    }

    /**
     * How many actions the run invoked.
     *
     * @return the count
     */
    int actions() {
        return fixture.actions;
    }

    /**
     * What the run saw that no step judges.
     *
     * @return the notes, in the order they were made
     */
    List<String> notes() {
        return notes;
    }

    private void steps() throws Exception {
        String spaceId = space.getNativeId();
        // Pages: create, rename, rewrite, move, copy.
        Acted created = act("create_page", CreatePageRequest.newBuilder().setSpaceId(spaceId)
                .setTitle(run + " page").setBody(storage("<p>Made by " + run + " inlinetarget</p>")).build(), "");
        EntityRef page = written("create_page makes a page", created, null);
        if (page == null) {
            return;
        }
        String pageId = page.getNativeId();
        remember(page, del("delete_page", DeletePageRequest.newBuilder().setId(pageId).build()),
                del("delete_page", DeletePageRequest.newBuilder().setId(pageId).setPurge(true).build()));
        String first = revisions.get(page);
        Acted renamed = act("update_page_title", UpdatePageTitleRequest.newBuilder().setId(pageId)
                .setTitle(run + " page v2").build(), "");
        written("update_page_title renames the page", renamed, page);
        another("update_page_title renames the page", first, page);
        UpdatePageTitleResponse renamedPage = renamed.result(UpdatePageTitleResponse.class);
        int version = renamedPage == null ? 0 : renamedPage.getPage().getVersion().getNumber();
        String second = revisions.get(page);
        written("update_page rewrites the body with the version the last answer named",
                act("update_page", UpdatePageRequest.newBuilder().setId(pageId).setTitle(run + " page v2")
                        .setBody(storage("<p>Rewritten by " + run + " inlinetarget</p>"))
                        .setExpectedVersion(version).build(), ""), page);
        another("update_page rewrites the body with the version the last answer named", second, page);
        EntityRef parent = written("create_page makes a second page", act("create_page",
                CreatePageRequest.newBuilder().setSpaceId(spaceId).setTitle(run + " parent")
                        .setBody(storage("<p>parent</p>")).build(), ""), null);
        if (parent != null) {
            String parentId = parent.getNativeId();
            // Deleted last: the pages under it go first.
            made.addLast(Map.entry(parent, List.of(
                    del("delete_page", DeletePageRequest.newBuilder().setId(parentId).build()),
                    del("delete_page", DeletePageRequest.newBuilder().setId(parentId).setPurge(true).build()))));
            String moved = "move_page puts the first page under the second";
            written(moved, act("move_page", MovePageRequest.newBuilder().setPageId(pageId)
                    .setPosition(MovePagePosition.MOVE_PAGE_POSITION_APPEND).setTargetId(parentId).build(), ""),
                    page);
            if (OK.equals(outcomes.get(moved)) && !read(page).getParentsList().contains(parent)) {
                outcomes.put(moved, "PARENT");
            }
            Acted copied = act("copy_page", CopyPageRequest.newBuilder().setId(pageId)
                    .setDestination(CopyPageDestination.newBuilder().setParentPageId(parentId))
                    .setPageTitle(run + " copy").build(), "");
            EntityRef copy = written("copy_page copies the first page under the second", copied, null);
            if (copy != null) {
                String copyId = copy.getNativeId();
                remember(copy, del("delete_page", DeletePageRequest.newBuilder().setId(copyId).build()),
                        del("delete_page", DeletePageRequest.newBuilder().setId(copyId).setPurge(true).build()));
                if (copyId.equals(pageId) || copied.result(CopyPageResponse.class) == null) {
                    outcomes.put("copy_page copies the first page under the second", "NOT_A_COPY");
                }
            }
        }
        content.commentSteps(page, pageId);
        content.blogPostSteps(spaceId);
        content.treeItemSteps(spaceId, pageId);
        content.attachmentSteps(page, pageId);
        content.idempotencySteps(spaceId);
        content.contentStateSteps(page, pageId);
        content.favouriteSteps(pageId);
        content.labelAndPropertySteps(spaceId, pageId);
        content.resultOnlySteps(pageId);
        String me = content.userPropertySteps(created);
        access.accessSteps(pageId, me);
        // A task: the update of one sends the receipt of its page.
        tree.task(spaceId);
        tree.tree(spaceId);
        // Custom content: results and no receipts.
        if (fixture.customContentType.isEmpty()) {
            notes.add("the custom content steps were not run: no custom content type was given");
        } else {
            tree.customContent(pageId);
        }
        // A space, a group and a space role of the run's own.
        if (spaceDeleter == null) {
            notes.add("the steps on a space, a group and a space role of the run's own were not run: tenant-level");
        } else {
            tenant.ownSpace(me);
            tenant.ownGroup(me);
            tenant.ownRole();
        }
        content.draftSteps(spaceId, pageId);
        refusedSteps();
        deleteSteps();
    }

    /** An action Confluence refuses: no frame, the rpc's status. */
    private void refusedSteps() throws Exception {
        Acted refused = act("update_page_title", UpdatePageTitleRequest.newBuilder().setId("999999999999")
                .setTitle(run + " nothing").build(), "");
        outcomes.put("an action Confluence refuses sends no frame and ends NOT_FOUND",
                refused.failure() == null ? "FRAMES_" + refused.frames().size()
                        : refused.failure().equals("NOT_FOUND") ? OK : refused.failure());

        drift();
        outcomes.put("one pass sends every written entity with the revision Fetch sends", pass());
    }

    /** Deletes, the newest first, each with its receipt. */
    void deleteSteps() throws Exception {
        while (!made.isEmpty()) {
            Map.Entry<EntityRef, List<Delete>> item = made.pop();
            EntityRef ref = item.getKey();
            revisions.remove(ref);
            envelopes.remove(ref);
            List<Delete> deletes = item.getValue();
            String label = deletes.getFirst().actionId() + " deletes the " + what(ref);
            String outcome = OK;
            for (Delete delete : deletes) {
                Acted deleted = act(delete.actionId(), delete.request(), "");
                WriteReceipt receipt = deleted.receipt();
                String got = fixture.nonAdmin && delete.purges() ? purgeRefused(deleted, what(ref))
                        : deleted.failure() != null ? "FAILED_" + deleted.failure()
                        : receipt == null ? "FRAMES_" + deleted.frames().size()
                        : !receipt.getEntity().equals(ref) ? "OTHER_ENTITY"
                        : !receipt.getRevisionId().isEmpty() ? "HAS_REVISION" : OK;
                if (!got.equals(OK)) {
                    outcome = got;
                    break;
                }
            }
            // Several items share a label (pages): the first failure of a label stays.
            outcomes.merge(label, outcome, (before, now) -> before.equals(OK) ? now : before);
        }
        drift();
        outcomes.put("no action changes a page or a blog post that its receipts do not name",
                drifted.isEmpty() ? OK : "CHANGED " + drifted);
    }

    /** Deletes what a failed step left, through the actions. */
    private void cleanUp() {
        List<String> left = new ArrayList<>();
        revisions.clear();
        if (fixture.property != null && act(fixture.property.actionId(), fixture.property.request(), "").failure() != null) {
            left.add("user property");
        }
        if (fixture.spaceLabel != null && act(fixture.spaceLabel.actionId(), fixture.spaceLabel.request(), "").failure() != null) {
            left.add("space label");
        }
        while (!made.isEmpty()) {
            Map.Entry<EntityRef, List<Delete>> item = made.pop();
            for (Delete delete : item.getValue()) {
                Acted deleted = act(delete.actionId(), delete.request(), "");
                if (fixture.nonAdmin && delete.purges()) {
                    String refused = purgeRefused(deleted, what(item.getKey()));
                    if (!refused.equals(OK)) {
                        left.add(item.getKey().getKind() + ":" + refused);
                    }
                } else if (deleted.failure() != null) {
                    left.add(item.getKey().getKind() + ":" + deleted.failure());
                    break;
                }
            }
        }
        outcomes.put("everything the run made is deleted through the actions", left.isEmpty() ? OK
                : "LEFT_BEHIND " + left);
    }
}
