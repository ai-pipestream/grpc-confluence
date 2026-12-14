package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * The write steps of custom content, whiteboards, databases, folders, smart links and the page
 * tree.
 */
final class ContentTreeWriteSteps extends WriteSteps {

    ContentTreeWriteSteps(WriteSteps shared) {
        super(shared);
    }

    void customContent(Space space, Page parent) {
        String type = backend.customContentType();
        if (type == null) {
            skipAll("no custom content type available (set CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE)",
                    "CreateCustomContent", "UpdateCustomContent", "DeleteCustomContent");
            return;
        }
        AtomicReference<CustomContent> created = new AtomicReference<>();
        step("CreateCustomContent", "CreateCustomContent", () -> {
            CustomContent content = stub().createCustomContent(CreateCustomContentRequest.newBuilder()
                    .setType(type).setPageId(parent.getId()).setTitle(run + " custom")
                    .setBody(storage("<p>custom " + run + "</p>")).build()).getCustomContent();
            created.set(content);
            cleanups.add(() -> purge("custom content " + content.getId(),
                    () -> stub().deleteCustomContent(DeleteCustomContentRequest.newBuilder()
                            .setId(content.getId()).build()),
                    () -> stub().deleteCustomContent(DeleteCustomContentRequest.newBuilder()
                            .setId(content.getId()).setPurge(true).build())));
            CustomContent read = stub().getCustomContent(GetCustomContentRequest.newBuilder()
                    .setId(content.getId()).build()).getCustomContent();
            check(read.getTitle().equals(run + " custom"), "the title read back is " + read.getTitle());
            return "custom content " + content.getId();
        });
        step("ListCustomContent", "ListCustomContent [type, page]", () -> {
            CustomContent content = require(created.get(), "no custom content was created");
            List<String> listed = new ArrayList<>();
            stub().listCustomContent(ListCustomContentRequest.newBuilder().setType(type)
                    .setContainer(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE)
                            .setId(parent.getId())).build())
                    .forEachRemaining(response -> listed.add(response.getCustomContent().getId()));
            check(listed.contains(content.getId()), "the custom content is not listed under its page");
            return "listed among " + listed.size();
        });
        step("UpdateCustomContent", "UpdateCustomContent", () -> {
            CustomContent content = require(created.get(), "no custom content was created");
            stub().updateCustomContent(UpdateCustomContentRequest.newBuilder().setId(content.getId())
                    .setType(type).setPageId(parent.getId()).setTitle(run + " custom edited")
                    .setBody(storage("<p>custom edited " + run + "</p>"))
                    .setExpectedVersion(content.getVersion().getNumber()).build());
            CustomContent read = stub().getCustomContent(GetCustomContentRequest.newBuilder()
                    .setId(content.getId()).build()).getCustomContent();
            check(read.getTitle().equals(run + " custom edited"), "the title read back is "
                    + read.getTitle());
            return "title read back";
        });
        step("DeleteCustomContent", "DeleteCustomContent (trash, then purge)", () -> {
            CustomContent content = require(created.get(), "no custom content was created");
            stub().deleteCustomContent(DeleteCustomContentRequest.newBuilder()
                    .setId(content.getId()).build());
            purgeTrashed("custom content " + content.getId(), () -> stub().deleteCustomContent(
                    DeleteCustomContentRequest.newBuilder().setId(content.getId()).setPurge(true).build()));
            return "custom content gone";
        });
    }

    void treeNodes(Space space, Page parent) {
        AtomicReference<String> folder = new AtomicReference<>();
        step("CreateFolder", "CreateFolder", () -> {
            Folder created = stub().createFolder(CreateFolderRequest.newBuilder()
                    .setSpaceId(space.getId()).setParentId(parent.getId()).setTitle(run + " folder")
                    .build()).getFolder();
            folder.set(created.getId());
            cleanups.add(() -> remove("folder " + created.getId(), () -> stub().deleteFolder(
                    DeleteFolderRequest.newBuilder().setId(created.getId()).build())));
            Folder read = stub().getFolder(GetFolderRequest.newBuilder().setId(created.getId()).build())
                    .getFolder();
            check(read.getTitle().equals(run + " folder"), "the title read back is " + read.getTitle());
            return "folder " + created.getId();
        });
        step("DeleteFolder", "DeleteFolder", () -> {
            String id = require(folder.get(), "no folder was created");
            stub().deleteFolder(DeleteFolderRequest.newBuilder().setId(id).build());
            return "folder deleted";
        });

        AtomicReference<String> whiteboard = new AtomicReference<>();
        step("CreateWhiteboard", "CreateWhiteboard", () -> {
            Whiteboard created = stub().createWhiteboard(CreateWhiteboardRequest.newBuilder()
                    .setSpaceId(space.getId()).setParentId(parent.getId())
                    .setTitle(run + " whiteboard").build()).getWhiteboard();
            whiteboard.set(created.getId());
            cleanups.add(() -> remove("whiteboard " + created.getId(), () -> stub().deleteWhiteboard(
                    DeleteWhiteboardRequest.newBuilder().setId(created.getId()).build())));
            Whiteboard read = stub().getWhiteboard(GetWhiteboardRequest.newBuilder()
                    .setId(created.getId()).build()).getWhiteboard();
            check(read.getTitle().equals(run + " whiteboard"), "the title read back is " + read.getTitle());
            return "whiteboard " + created.getId();
        });
        step("DeleteWhiteboard", "DeleteWhiteboard", () -> {
            String id = require(whiteboard.get(), "no whiteboard was created");
            stub().deleteWhiteboard(DeleteWhiteboardRequest.newBuilder().setId(id).build());
            return "whiteboard deleted";
        });

        AtomicReference<String> database = new AtomicReference<>();
        step("CreateDatabase", "CreateDatabase", () -> {
            Database created = stub().createDatabase(CreateDatabaseRequest.newBuilder()
                    .setSpaceId(space.getId()).setParentId(parent.getId())
                    .setTitle(run + " database").build()).getDatabase();
            database.set(created.getId());
            cleanups.add(() -> remove("database " + created.getId(), () -> stub().deleteDatabase(
                    DeleteDatabaseRequest.newBuilder().setId(created.getId()).build())));
            Database read = stub().getDatabase(GetDatabaseRequest.newBuilder()
                    .setId(created.getId()).build()).getDatabase();
            check(read.getTitle().equals(run + " database"), "the title read back is " + read.getTitle());
            return "database " + created.getId();
        });
        step("ListDatabaseFields", "ListDatabaseFields [new database]", () -> {
            String id = require(database.get(), "no database was created");
            return newDatabaseRows("field(s)", () -> stub().listDatabaseFields(
                    ListDatabaseFieldsRequest.newBuilder().setDatabaseId(id).build()));
        });
        step("ListDatabaseEntries", "ListDatabaseEntries [new database]", () -> {
            String id = require(database.get(), "no database was created");
            return newDatabaseRows("entry(ies)", () -> stub().listDatabaseEntries(
                    ListDatabaseEntriesRequest.newBuilder().setDatabaseId(id).build()));
        });
        step("ListDatabaseViews", "ListDatabaseViews [new database]", () -> {
            String id = require(database.get(), "no database was created");
            return newDatabaseRows("view(s)", () -> stub().listDatabaseViews(
                    ListDatabaseViewsRequest.newBuilder().setDatabaseId(id).build()));
        });
        step("DeleteDatabase", "DeleteDatabase", () -> {
            String id = require(database.get(), "no database was created");
            stub().deleteDatabase(DeleteDatabaseRequest.newBuilder().setId(id).build());
            return "database deleted";
        });

        AtomicReference<String> smartLink = new AtomicReference<>();
        step("CreateSmartLink", "CreateSmartLink", () -> {
            SmartLink created = stub().createSmartLink(CreateSmartLinkRequest.newBuilder()
                    .setSpaceId(space.getId()).setParentId(parent.getId())
                    .setTitle(run + " smart link").setEmbedUrl("https://www.atlassian.com/").build())
                    .getSmartLink();
            smartLink.set(created.getId());
            cleanups.add(() -> remove("smart link " + created.getId(), () -> stub().deleteSmartLink(
                    DeleteSmartLinkRequest.newBuilder().setId(created.getId()).build())));
            SmartLink read = stub().getSmartLink(GetSmartLinkRequest.newBuilder()
                    .setId(created.getId()).build()).getSmartLink();
            check(read.getTitle().equals(run + " smart link"), "the title read back is " + read.getTitle());
            return "smart link " + created.getId();
        });
        step("DeleteSmartLink", "DeleteSmartLink", () -> {
            String id = require(smartLink.get(), "no smart link was created");
            stub().deleteSmartLink(DeleteSmartLinkRequest.newBuilder().setId(id).build());
            return "smart link deleted";
        });
    }

    void pageTree(Space space, Page parent) {
        AtomicReference<String> root = new AtomicReference<>();
        String[] children = new String[2];
        step("MovePage", "MovePage (before a sibling)", () -> {
            String[] ids = new String[3];
            String[] titles = {run + " tree", run + " tree a", run + " tree b"};
            for (int i = 0; i < ids.length; i++) {
                ids[i] = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                        .setParentId(i == 0 ? parent.getId() : ids[0]).setTitle(titles[i])
                        .setBody(storage("<p>page tree</p>")).build()).getPage().getId();
                trackPage(ids[i]);
            }
            children[0] = ids[1];
            children[1] = ids[2];
            root.set(ids[0]);
            MovePageResponse moved = stub().movePage(MovePageRequest.newBuilder().setPageId(ids[2])
                    .setPosition(MovePagePosition.MOVE_PAGE_POSITION_BEFORE).setTargetId(ids[1]).build());
            check(moved.getPageId().equals(ids[2]), "the page answered is " + moved.getPageId());
            List<String> order = childIds(ids[0]);
            check(order.equals(List.of(ids[2], ids[1])), "the children read back as " + order);
            return "the children read back in the new order";
        });
        step("MovePage", "MovePage (append under another page)", () -> {
            require(root.get(), "no page tree was created");
            stub().movePage(MovePageRequest.newBuilder().setPageId(children[0])
                    .setPosition(MovePagePosition.MOVE_PAGE_POSITION_APPEND)
                    .setTargetId(parent.getId()).build());
            String readParent = stub().getPage(GetPageRequest.newBuilder().setId(children[0]).build())
                    .getPage().getParentId();
            check(readParent.equals(parent.getId()), "the parent read back is " + readParent);
            List<String> left = childIds(root.get());
            check(left.equals(List.of(children[1])), "the children left behind read back as " + left);
            return "the new parent read back";
        });
        AtomicReference<String> task = new AtomicReference<>();
        step("DeletePageTree", "DeletePageTree", () -> {
            require(root.get(), "no page tree was created");
            String taskId = stub().deletePageTree(DeletePageTreeRequest.newBuilder()
                    .setPageId(root.get()).build()).getTaskId();
            task.set(taskId);
            String state = awaitTask(taskId);
            for (String id : List.of(root.get(), children[1])) {
                ContentStatus status = trashedStatus(id);
                check(status == ContentStatus.CONTENT_STATUS_TRASHED,
                        "the status of page " + id + " after the delete is " + status);
            }
            return state + "; the page and its child are in the trash";
        });
        step("ListLongRunningTasks", "ListLongRunningTasks", () -> {
            List<String> ids = new ArrayList<>();
            stub().listLongRunningTasks(ListLongRunningTasksRequest.getDefaultInstance())
                    .forEachRemaining(row -> ids.add(row.getTask().getId()));
            return ids.size() + " task(s) listed" + (task.get() != null && ids.contains(task.get())
                    ? ", the page tree delete among them" : "");
        });
    }

    private List<String> childIds(String pageId) {
        TreeMap<Integer, String> byPosition = new TreeMap<>();
        List<String> unplaced = new ArrayList<>();
        stub().listChildren(ListChildrenRequest.newBuilder()
                .setParent(ref(ContentType.CONTENT_TYPE_PAGE, pageId)).build())
                .forEachRemaining(row -> {
                    if (row.getEntry().hasChildPosition()) {
                        byPosition.put(row.getEntry().getChildPosition(), row.getEntry().getId());
                    } else {
                        unplaced.add(row.getEntry().getId());
                    }
                });
        List<String> ids = new ArrayList<>(byPosition.values());
        ids.addAll(unplaced);
        return ids;
    }

    /**
     * Counts the rows of a database read. Confluence does not serve these routes for a database
     * that was only just created through the API; the step is then SKIPPED.
     */
    private String newDatabaseRows(String what, Supplier<Iterator<?>> read) throws InterruptedException {
        for (int waits = 0;; waits++) {
            try {
                int rows = 0;
                for (Iterator<?> answers = read.get(); answers.hasNext(); answers.next()) {
                    rows++;
                }
                return rows + " " + what + " after " + waits + " wait(s)";
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    throw e;
                }
                if (waits == 3) {
                    throw new Skip("Confluence answers NOT_FOUND for a database created through the API");
                }
                backend.tape().pause(Duration.ofSeconds(2));
            }
        }
    }
}
