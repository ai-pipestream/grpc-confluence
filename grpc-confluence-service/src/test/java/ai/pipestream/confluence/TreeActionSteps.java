package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ArchivePagesRequest;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.CopyPageHierarchyRequest;
import ai.pipestream.confluence.v1.CopyPageHierarchyResponse;
import ai.pipestream.confluence.v1.CopyPageTitleOptions;
import ai.pipestream.confluence.v1.CreateCustomContentRequest;
import ai.pipestream.confluence.v1.CreateCustomContentResponse;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.DeleteCustomContentRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeletePageTreeRequest;
import ai.pipestream.confluence.v1.GetCustomContentRequest;
import ai.pipestream.confluence.v1.GetCustomContentResponse;
import ai.pipestream.confluence.v1.GetLongRunningTaskRequest;
import ai.pipestream.confluence.v1.GetLongRunningTaskResponse;
import ai.pipestream.confluence.v1.ListTasksRequest;
import ai.pipestream.confluence.v1.ListTasksResponse;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.TaskStatus;
import ai.pipestream.confluence.v1.UpdateCustomContentRequest;
import ai.pipestream.confluence.v1.UpdateTaskRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * The action steps on tasks, on a page tree copied, archived and deleted through background tasks,
 * and on custom content.
 */
final class TreeActionSteps extends ActionProofSteps {

    TreeActionSteps(ActionProofSteps shared) {
        super(shared);
    }

    /** Makes a page with a task in its body and completes the task through its action. */
    void task(String spaceId) throws InterruptedException {
        EntityRef page = written("create_page makes a page with a task", act("create_page",
                CreatePageRequest.newBuilder().setSpaceId(spaceId).setTitle(run + " tasks").setBody(storage(
                        "<ac:task-list><ac:task><ac:task-id>1</ac:task-id><ac:task-status>incomplete</ac:task-status>"
                                + "<ac:task-body>review "
                                + run + "</ac:task-body></ac:task></ac:task-list>")).build(), ""), null);
        if (page == null) {
            return;
        }
        String pageId = page.getNativeId();
        remember(page, del("delete_page", DeletePageRequest.newBuilder().setId(pageId).build()),
                del("delete_page", DeletePageRequest.newBuilder().setId(pageId).setPurge(true).build()));
        String label = "update_task sends the receipt of the page the task is on";
        String taskId = "";
        for (int attempt = 0; attempt < 10 && taskId.isEmpty(); attempt++) {
            taskId = results("list_tasks", ListTasksRequest.newBuilder().addPageIds(pageId).build(),
                    ListTasksResponse.class).stream().map(listed -> listed.getTask().getId()).findFirst().orElse("");
            if (taskId.isEmpty()) {
                TimeUnit.SECONDS.sleep(2);
            }
        }
        if (taskId.isEmpty()) {
            outcomes.put(label, "NO_TASK");
            return;
        }
        String before = revisions.get(page);
        written(label, act("update_task", UpdateTaskRequest.newBuilder().setId(taskId)
                .setStatus(TaskStatus.TASK_STATUS_COMPLETE).build(), ""), page);
        notes.add("the update of a task " + (before.equals(revisions.get(page)) ? "left" : "changed")
                + " the page's revision");
    }

    /**
     * Makes a page with a page under it and a page under that, copies the
     * three under another page, archives the top of the copy and deletes
     * the tree, each through the action of a background task. Then deletes
     * a page that has a page under it and a page under that one.
     */
    void tree(String spaceId) throws InterruptedException {
        List<EntityRef> mine = new ArrayList<>();
        try {
            List<EntityRef> tree = new ArrayList<>();
            for (String part : List.of("tree", "tree child", "tree leaf")) {
                CreatePageRequest.Builder request = CreatePageRequest.newBuilder().setSpaceId(spaceId)
                        .setTitle(run + " " + part).setBody(storage("<p>" + part + " of " + run + "</p>"));
                if (!tree.isEmpty()) {
                    request.setParentId(tree.getLast().getNativeId());
                }
                EntityRef made = written("create_page makes the " + part + " page",
                        act("create_page", request.build(), ""), null);
                if (made == null) {
                    return;
                }
                tree.add(made);
                mine.add(made);
            }
            EntityRef target = written("create_page makes the page a tree is copied under", act("create_page",
                    CreatePageRequest.newBuilder().setSpaceId(spaceId).setTitle(run + " tree target")
                            .setBody(storage("<p>target</p>")).build(), ""), null);
            if (target == null) {
                return;
            }
            mine.add(target);

            // The copy: one receipt for each of the three copies, the top one under the target.
            String copies = "copy_page_hierarchy waits for its task and sends the receipt of each copy";
            Acted copied = act("copy_page_hierarchy", CopyPageHierarchyRequest.newBuilder()
                    .setId(tree.getFirst().getNativeId()).setDestinationPageId(target.getNativeId())
                    .setTitleOptions(CopyPageTitleOptions.newBuilder().setPrefix("copy of ")).build(), "");
            List<WriteReceipt> receipts = receipts(copied);
            EntityRef top = null;
            String outcome = copied.failure() != null ? "FAILED_" + copied.failure()
                    : receipts == null ? "FRAMES_" + copied.frames().size()
                    : receipts.size() != tree.size() ? "RECEIPTS_" + receipts.size() : OK;
            if (receipts != null) {
                for (WriteReceipt receipt : receipts) {
                    EntityRef copy = receipt.getEntity();
                    mine.add(copy);
                    String read = !copy.getKind().equals("page") ? "OTHER_KIND"
                            : receipt.getRevisionId().isEmpty() ? "NO_REVISION" : fetched(receipt);
                    if (outcome.equals(OK) && !read.equals(OK)) {
                        outcome = read;
                    }
                    if (read.equals(OK)) {
                        revisions.put(copy, receipt.getRevisionId());
                        roles.putIfAbsent(copy, copies);
                        if (envelopes.get(copy).getParentsList().contains(target)) {
                            top = copy;
                        }
                    }
                }
                if (outcome.equals(OK) && top == null) {
                    outcome = "NO_COPY_UNDER_THE_TARGET";
                }
                CopyPageHierarchyResponse started = copied.result(CopyPageHierarchyResponse.class);
                if (started != null) {
                    results("get_long_running_task", GetLongRunningTaskRequest.newBuilder()
                            .setTaskId(started.getTaskId()).build(), GetLongRunningTaskResponse.class)
                            .forEach(read -> notes.add("the copy task named " + read.getTask()
                                    .getAdditionalDetails().getTotalPageNeedToCopy() + " pages to copy and the"
                                    + " action sent " + receipts.size() + " receipts"));
                }
            }
            outcomes.put(copies, outcome);

            // The archive of the top copy: its receipt, and one for each page under it that changed.
            if (top != null) {
                String archives = "archive_pages waits for its task and sends the receipt of the archived page";
                Acted archived = act("archive_pages", ArchivePagesRequest.newBuilder()
                        .addPageIds(top.getNativeId()).build(), "");
                List<WriteReceipt> sent = receipts(archived);
                String result = archived.failure() != null ? "FAILED_" + archived.failure()
                        : sent == null || sent.isEmpty() ? "FRAMES_" + archived.frames().size()
                        : !sent.getFirst().getEntity().equals(top) ? "OTHER_ENTITY"
                        : sent.getFirst().getRevisionId().isEmpty() ? "NO_REVISION" : fetched(sent.getFirst());
                if (result.equals(OK) && envelopes.get(top).getPayload().unpack(Page.class).getStatus()
                        != ContentStatus.CONTENT_STATUS_ARCHIVED) {
                    result = "NOT_ARCHIVED";
                }
                if (sent != null) {
                    for (WriteReceipt receipt : sent) {
                        if (receipt.getRevisionId().isEmpty()) {
                            revisions.remove(receipt.getEntity());
                        } else {
                            String read = fetched(receipt);
                            if (result.equals(OK) && !read.equals(OK)) {
                                result = read + "_OF_ANOTHER";
                            }
                            revisions.put(receipt.getEntity(), receipt.getRevisionId());
                        }
                    }
                    for (EntityRef copy : mine.subList(tree.size() + 1, mine.size())) {
                        if (copy.equals(top)) {
                            continue;
                        }
                        boolean named = sent.stream().anyMatch(receipt -> receipt.getEntity().equals(copy));
                        String now;
                        try {
                            Entity read = read(copy);
                            now = read.getPayload().unpack(Page.class).getStatus().name()
                                    .substring("CONTENT_STATUS_".length()).toLowerCase(Locale.ROOT)
                                    + (read.getParentsList().contains(top) ? ", under the archived page"
                                            : read.getParentsList().contains(target) ? ", under the target"
                                                    : ", under another page");
                        } catch (StatusRuntimeException e) {
                            now = "READ_" + e.getStatus().getCode().name();
                        }
                        notes.add("after the archive a page under the archived page is " + now + "; the action "
                                + (named ? "sent" : "sent no") + " receipt for it");
                    }
                }
                outcomes.put(archives, result);
            }

            // The delete of the tree: a receipt with no revision for each of its three pages, all in the trash.
            Acted deleted = act("delete_page_tree", DeletePageTreeRequest.newBuilder()
                    .setPageId(tree.getFirst().getNativeId()).build(), "");
            tree.forEach(revisions::remove);
            outcomes.put("delete_page_tree waits for its task and sends the receipt of each page of the tree",
                    trashed(deleted, tree));

            // A page with pages under it, deleted on its own: Confluence moves the page right under it up.
            List<EntityRef> stack = new ArrayList<>();
            for (String part : List.of("upper", "lower", "lowest")) {
                EntityRef made = written("create_page makes the " + part + " page of a stack", act("create_page",
                        CreatePageRequest.newBuilder().setSpaceId(spaceId)
                                .setParentId((stack.isEmpty() ? target : stack.getLast()).getNativeId())
                                .setTitle(run + " " + part).setBody(storage("<p>" + part + "</p>")).build(), ""),
                        null);
                if (made == null) {
                    return;
                }
                stack.add(made);
                mine.add(made);
            }
            EntityRef upper = stack.get(0);
            EntityRef lower = stack.get(1);
            EntityRef lowest = stack.get(2);
            String kept = revisions.get(lowest);
            revisions.remove(upper);
            Acted alone = act("delete_page", DeletePageRequest.newBuilder().setId(upper.getNativeId()).build(), "");
            List<WriteReceipt> sent = receipts(alone);
            String moved;
            if (alone.failure() != null) {
                moved = "FAILED_" + alone.failure();
            } else if (sent == null) {
                moved = "FRAMES_" + alone.frames().size();
            } else {
                moved = stacked(sent, upper, lower, lowest, target, kept);
            }
            outcomes.put("delete_page sends the receipt of the page that moves up from under the deleted page",
                    moved);
        } catch (InvalidProtocolBufferException e) {
            outcomes.put("the pages of a tree are read", "UNREADABLE_PAYLOAD");
        } finally {
            List<String> left = new ArrayList<>();
            mine.forEach(revisions::remove);
            mine.forEach(envelopes::remove);
            for (EntityRef page : mine.reversed()) {
                String id = page.getNativeId();
                act("delete_page", DeletePageRequest.newBuilder().setId(id).build(), "");
                Acted purged = act("delete_page", DeletePageRequest.newBuilder().setId(id).setPurge(true).build(),
                        "");
                if (fixture.nonAdmin) {
                    String refused = purgeRefused(purged, what(page));
                    if (!refused.equals(OK)) {
                        left.add(refused);
                    }
                } else if (purged.failure() != null && !purged.failure().equals("NOT_FOUND")) {
                    left.add(purged.failure());
                }
            }
            outcomes.put("the pages of the tree steps are purged", left.isEmpty() ? OK : "LEFT_BEHIND " + left);
        }
    }

    /**
     * Judges the receipts of the delete of a page that had a page under it
     * and one under that: the deleted page's with no revision, then the
     * receipt of the page that moved up, with the revision Fetch sends,
     * and none for the page under that one, which did not change.
     */
    private String stacked(List<WriteReceipt> sent, EntityRef upper, EntityRef lower, EntityRef lowest,
            EntityRef target, String kept) {
        try {
            Entity now = read(lower);
            boolean up = now.getParentsList().contains(target);
            notes.add("after delete_page of a page with a page under it that page is "
                    + (now.getParentsList().contains(upper) ? "under the deleted page"
                            : up ? "under the page above it" : "under another parent")
                    + "; the action sent " + sent.size() + " receipt(s)");
            if (sent.isEmpty() || !sent.getFirst().getEntity().equals(upper)
                    || !sent.getFirst().getRevisionId().isEmpty()) {
                return "OTHER_FIRST_RECEIPT";
            }
            if (sent.size() != 2) {
                return "RECEIPTS_" + sent.size();
            }
            WriteReceipt second = sent.get(1);
            if (!second.getEntity().equals(lower)) {
                return "OTHER_ENTITY";
            }
            if (second.getRevisionId().isEmpty()) {
                return "NO_REVISION";
            }
            revisions.put(lower, second.getRevisionId());
            return !up ? "NOT_MOVED_UP"
                    : !read(lowest).getRevisionId().equals(kept) ? "LOWEST_CHANGED" : fetched(second);
        } catch (StatusRuntimeException e) {
            return "READ_" + e.getStatus().getCode().name();
        }
    }

    /** Makes, changes and deletes custom content on a page: each action answers its result alone. */
    void customContent(String pageId) {
        Acted created = act("create_custom_content", CreateCustomContentRequest.newBuilder()
                .setType(fixture.customContentType).setPageId(pageId).setTitle(run + " custom")
                .setBody(storage("<p>custom " + run + "</p>")).build(), "");
        outcomes.put("create_custom_content answers its result and no receipt", resultOnly(created));
        CreateCustomContentResponse made = created.result(CreateCustomContentResponse.class);
        if (made == null || made.getCustomContent().getId().isEmpty()) {
            return;
        }
        String id = made.getCustomContent().getId();
        outcomes.put("update_custom_content answers its result and no receipt", resultOnly(act(
                "update_custom_content", UpdateCustomContentRequest.newBuilder().setId(id).setType(fixture.customContentType)
                        .setPageId(pageId).setTitle(run + " custom edited")
                        .setBody(storage("<p>custom edited " + run + "</p>"))
                        .setExpectedVersion(made.getCustomContent().getVersion().getNumber()).build(), "")));
        String title = results("get_custom_content", GetCustomContentRequest.newBuilder().setId(id).build(),
                GetCustomContentResponse.class).stream().map(read -> read.getCustomContent().getTitle()).findFirst()
                .orElse("");
        outcomes.put("the custom content is read with the title the update set",
                title.equals(run + " custom edited") ? OK : "OTHER_TITLE");
        String deleted = resultOnly(act("delete_custom_content",
                DeleteCustomContentRequest.newBuilder().setId(id).build(), ""));
        Acted purge = act("delete_custom_content",
                DeleteCustomContentRequest.newBuilder().setId(id).setPurge(true).build(), "");
        String purged = fixture.nonAdmin ? purgeRefused(purge, "custom content") : resultOnly(purge);
        outcomes.put("delete_custom_content answers its result and no receipt",
                deleted.equals(OK) ? purged : deleted);
    }

    /**
     * Judges an action that moved pages to the trash: a result, then one
     * receipt with no revision for each of them and for nothing else, and
     * each page is one Fetch reads as in the trash or no longer finds.
     */
    private String trashed(Acted acted, List<EntityRef> expected) throws InvalidProtocolBufferException {
        String receipts = deletes(acted, expected);
        if (!receipts.equals(OK)) {
            return receipts;
        }
        for (EntityRef ref : expected) {
            try {
                ContentStatus status = read(ref).getPayload().unpack(Page.class).getStatus();
                if (status != ContentStatus.CONTENT_STATUS_TRASHED) {
                    return "READ_AS_" + status.name().substring("CONTENT_STATUS_".length());
                }
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    return "READ_" + e.getStatus().getCode().name();
                }
            }
        }
        return OK;
    }
}
