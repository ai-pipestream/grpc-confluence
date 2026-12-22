package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The write steps of pages and blog posts: bodies, labels, content properties, tasks, content
 * states, versions, Mutate and delete and purge.
 */
final class PageWriteSteps extends WriteSteps {

    PageWriteSteps(WriteSteps shared) {
        super(shared);
    }

    private static final String STATE_NAME = "pipestream-live";
    private static final String STATE_COLOR = "#2684ff";

    Page pagesWithAdf(Space space, Page parent) {
        AtomicReference<Page> created = new AtomicReference<>();
        step("CreatePage", "CreatePage (ADF body)", () -> {
            AdfDocument document = AdfDocument.newBuilder()
                    .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_HEADING)
                            .setHeading(AdfHeadingAttrs.newBuilder().setLevel(2))
                            .addContent(text("Typed heading")))
                    .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH)
                            .addContent(text("alpha REDACTME omega")))
                    .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TASK_LIST)
                            .setTaskList(AdfLocalIdAttrs.newBuilder()
                                    .setLocalId(localId()))
                            .addContent(AdfNode.newBuilder()
                                    .setType(AdfNodeType.ADF_NODE_TYPE_TASK_ITEM)
                                    .setTaskItem(AdfTaskItemAttrs.newBuilder()
                                            .setLocalId(localId())
                                            .setState(AdfTaskState.ADF_TASK_STATE_TODO))
                                    .addContent(text("ship it"))))
                    .build();
            Page page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " adf")
                    .setBody(ContentBody.newBuilder().setAdf(document)).build()).getPage();
            trackPage(page.getId());
            created.set(page);
            Page read = stub().getPage(GetPageRequest.newBuilder().setId(page.getId())
                    .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build()).getPage();
            AdfDocument back = read.getBody().getAtlasDocFormat();
            List<String> texts = new ArrayList<>();
            Set<AdfNodeType> types = new LinkedHashSet<>();
            collect(back.getContentList(), texts, types);
            check(texts.containsAll(List.of("Typed heading", "alpha REDACTME omega", "ship it")),
                    "the ADF read back lacks the written text: " + texts);
            check(types.containsAll(Set.of(AdfNodeType.ADF_NODE_TYPE_HEADING,
                    AdfNodeType.ADF_NODE_TYPE_PARAGRAPH, AdfNodeType.ADF_NODE_TYPE_TASK_LIST,
                    AdfNodeType.ADF_NODE_TYPE_TASK_ITEM)), "the ADF read back lacks node types: " + types);
            check(read.getParentId().equals(parent.getId()), "the page is not under the parent page");
            return "page " + page.getId() + "; ADF read back with " + types.size() + " node types";
        });
        return created.get();
    }

    Page pageLifecycle(Space space, Page parent) {
        AtomicReference<Page> current = new AtomicReference<>();
        String first = "<p>Storage body <strong>bold</strong> " + run + " inlinetarget</p>";
        step("CreatePage", "CreatePage (storage body)", () -> {
            Page page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " storage").setBody(storage(first))
                    .build()).getPage();
            trackPage(page.getId());
            current.set(page);
            String read = readStorage(page.getId());
            check(read.contains("<strong>bold</strong>") && read.contains(run),
                    "the storage body read back differs: " + read);
            return "page " + page.getId() + (read.equals(first) ? "; body identical" : "; body normalised");
        });
        if (current.get() == null) {
            skipAll("the test page could not be created", "UpdatePage", "UpdatePageTitle");
            return null;
        }
        String id = current.get().getId();
        int version = current.get().getVersion().getNumber();
        String second = "<p>Updated body " + run + " inlinetarget</p>";
        boolean updated = step("UpdatePage", "UpdatePage (expected_version)", () -> {
            Page page = stub().updatePage(UpdatePageRequest.newBuilder().setId(id)
                    .setTitle(run + " storage").setBody(storage(second))
                    .setExpectedVersion(version).setVersionMessage("live write update").build()).getPage();
            check(page.getVersion().getNumber() == version + 1,
                    "version is " + page.getVersion().getNumber() + ", expected " + (version + 1));
            check(readStorage(id).contains("Updated body"), "the updated body was not read back");
            return "version " + version + " -> " + page.getVersion().getNumber();
        });
        step("UpdatePage", "UpdatePage (stale expected_version is ABORTED)", () -> {
            if (!updated) {
                throw new Skip("the update before it failed");
            }
            try {
                stub().updatePage(UpdatePageRequest.newBuilder().setId(id).setTitle(run + " storage")
                        .setBody(storage("<p>stale</p>")).setExpectedVersion(version).build());
            } catch (StatusRuntimeException e) {
                check(e.getStatus().getCode() == Status.Code.ABORTED,
                        "a stale version answered " + describe(e) + ", expected ABORTED");
                check(readStorage(id).contains("Updated body"), "the stale update changed the page");
                return "ABORTED";
            }
            throw new AssertionError("a stale version was accepted");
        });
        step("UpdatePageTitle", "UpdatePageTitle", () -> {
            String title = run + " retitled";
            stub().updatePageTitle(UpdatePageTitleRequest.newBuilder().setId(id).setTitle(title).build());
            Page read = stub().getPage(GetPageRequest.newBuilder().setId(id).build()).getPage();
            check(read.getTitle().equals(title), "the title read back is " + read.getTitle());
            return "title read back";
        });
        try {
            return stub().getPage(GetPageRequest.newBuilder().setId(id).build()).getPage();
        } catch (StatusRuntimeException e) {
            return current.get();
        }
    }

    void labels(Page page) {
        ContentRef ref = ref(ContentType.CONTENT_TYPE_PAGE, page.getId());
        String label = "live-write-" + run.substring(run.length() - 8);
        boolean added = step("AddLabels", "AddLabels", () -> {
            AddLabelsResponse response = stub().addLabels(AddLabelsRequest.newBuilder()
                    .setContentId(page.getId())
                    .addLabels(LabelInput.newBuilder().setName(label))
                    .addLabels(LabelInput.newBuilder().setPrefix(LabelPrefix.LABEL_PREFIX_GLOBAL)
                            .setName(label + "-b")).build());
            check(labelNames(ref).containsAll(List.of(label, label + "-b")),
                    "the labels were not read back: " + labelNames(ref));
            return response.getLabelsCount() + " labels on the page";
        });
        step("RemoveLabel", "RemoveLabel", () -> {
            if (!added) {
                throw new Skip("no label was added");
            }
            stub().removeLabel(RemoveLabelRequest.newBuilder().setContentId(page.getId())
                    .setName(label).build());
            List<String> names = labelNames(ref);
            check(!names.contains(label) && names.contains(label + "-b"),
                    "labels after the removal: " + names);
            return "label gone, the other kept";
        });
    }

    void contentProperties(Page page) {
        ContentRef ref = ref(ContentType.CONTENT_TYPE_PAGE, page.getId());
        AtomicReference<ContentProperty> created = new AtomicReference<>();
        step("CreateContentProperty", "CreateContentProperty (every plain value arm)", () -> {
            ContentProperty property = stub().createContentProperty(
                    CreateContentPropertyRequest.newBuilder().setContent(ref)
                            .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run + "-plain")
                            .setValue(plainValue("one")).build()).getProperty();
            created.set(property);
            ContentProperty read = stub().getContentProperty(GetContentPropertyRequest.newBuilder()
                    .setContent(ref).setPropertyId(property.getId()).build()).getProperty();
            check(read.getValue().equals(plainValue("one")), "the value read back differs: " + read.getValue());
            return "property " + property.getId() + "; value identical";
        });
        step("CreateContentProperty", "CreateContentProperty (big integer)", () -> {
            PropertyValue exact = PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                    .addEntries(entry("big", PropertyValue.newBuilder()
                            .setBigIntegerValue("123456789012345678901234567890")))).build();
            ContentProperty property = stub().createContentProperty(
                    CreateContentPropertyRequest.newBuilder().setContent(ref)
                            .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run + "-exact")
                            .setValue(exact).build()).getProperty();
            ContentProperty read = stub().getContentProperty(GetContentPropertyRequest.newBuilder()
                    .setContent(ref).setPropertyId(property.getId()).build()).getProperty();
            check(read.getValue().equals(exact), "the value read back differs: " + read.getValue());
            return "value identical";
        });
        step("CreateContentProperty", "CreateContentProperty (exact decimal is INVALID_ARGUMENT)", () -> {
            expectCode(Status.Code.INVALID_ARGUMENT, () -> stub().createContentProperty(
                    CreateContentPropertyRequest.newBuilder().setContent(ref)
                            .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run + "-decimal")
                            .setValue(PropertyValue.newBuilder()
                                    .setDecimalValue("1.00000000000000000001")).build()));
            return "INVALID_ARGUMENT, nothing sent";
        });
        step("CreateContentProperty", "CreateContentProperty (value over the size limit is INVALID_ARGUMENT)", () -> {
            expectCode(Status.Code.INVALID_ARGUMENT, () -> stub().createContentProperty(
                    CreateContentPropertyRequest.newBuilder().setContent(ref)
                            .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run + "-oversize")
                            .setValue(PropertyValue.newBuilder()
                                    .setStringValue("x".repeat(40_000))).build()));
            return "INVALID_ARGUMENT";
        });
        step("CreateContentProperty", "CreateContentProperty (leaves the page version alone)", () -> {
            int before = stub().getPage(GetPageRequest.newBuilder().setId(page.getId()).build())
                    .getPage().getVersion().getNumber();
            ContentProperty property = stub().createContentProperty(
                    CreateContentPropertyRequest.newBuilder().setContent(ref)
                            .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run + "-version")
                            .setValue(plainValue("v")).build()).getProperty();
            int after = stub().getPage(GetPageRequest.newBuilder().setId(page.getId()).build())
                    .getPage().getVersion().getNumber();
            stub().deleteContentProperty(DeleteContentPropertyRequest.newBuilder().setContent(ref)
                    .setPropertyId(property.getId()).build());
            check(before == after, "the page version moved from " + before + " to " + after);
            return "page version stayed " + after;
        });
        step("UpdateContentProperty", "UpdateContentProperty", () -> {
            ContentProperty property = require(created.get(), "no property was created");
            ContentProperty updated = stub().updateContentProperty(
                    UpdateContentPropertyRequest.newBuilder().setContent(ref)
                            .setPropertyId(property.getId())
                            .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run + "-plain")
                            .setValue(plainValue("two"))
                            .setExpectedVersion(property.getVersion().getNumber()).build()).getProperty();
            ContentProperty read = stub().getContentProperty(GetContentPropertyRequest.newBuilder()
                    .setContent(ref).setPropertyId(property.getId()).build()).getProperty();
            check(read.getValue().equals(plainValue("two")), "the value read back differs: " + read.getValue());
            return "version " + updated.getVersion().getNumber();
        });
        step("DeleteContentProperty", "DeleteContentProperty", () -> {
            ContentProperty property = require(created.get(), "no property was created");
            stub().deleteContentProperty(DeleteContentPropertyRequest.newBuilder().setContent(ref)
                    .setPropertyId(property.getId()).build());
            expectNotFound(() -> stub().getContentProperty(GetContentPropertyRequest.newBuilder()
                    .setContent(ref).setPropertyId(property.getId()).build()));
            return "property gone";
        });
    }

    void tasksAndRedaction(Page adfPage) {
        step("UpdateTask", "UpdateTask", () -> {
            Page page = require(adfPage, "the ADF page could not be created");
            Task task = null;
            for (int attempt = 0; attempt < 10 && task == null; attempt++) {
                Iterator<ListTasksResponse> tasks = stub().listTasks(ListTasksRequest.newBuilder()
                        .addPageIds(page.getId()).build());
                if (tasks.hasNext()) {
                    task = tasks.next().getTask();
                } else {
                    backend.tape().pause(Duration.ofSeconds(2));
                }
            }
            if (task == null) {
                throw new Skip("no task exists in the test page");
            }
            stub().updateTask(UpdateTaskRequest.newBuilder().setId(task.getId())
                    .setStatus(TaskStatus.TASK_STATUS_COMPLETE).build());
            Task read = stub().getTask(GetTaskRequest.newBuilder().setId(task.getId()).build()).getTask();
            check(read.getStatus() == TaskStatus.TASK_STATUS_COMPLETE, "the status read back is "
                    + read.getStatus());
            return "task " + task.getId() + " complete";
        });
        optional("RedactPage", "RedactPage", () -> {
            Page page = require(adfPage, "the ADF page could not be created");
            Page read = stub().getPage(GetPageRequest.newBuilder().setId(page.getId()).build()).getPage();
            RedactionResponse redactions = stub().redactPage(RedactPageRequest.newBuilder()
                    .setId(page.getId()).setCreatedAt(read.getVersion().getCreatedAt())
                    .addBodyRedactions(RedactionPointer.newBuilder().setPointer("/content/1/content/0")
                            .setFrom(6).setTo(14).setReason("live write test")).build()).getRedactions();
            AdfDocument body = stub().getPage(GetPageRequest.newBuilder().setId(page.getId())
                    .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build()).getPage()
                    .getBody().getAtlasDocFormat();
            List<String> texts = new ArrayList<>();
            collect(body.getContentList(), texts, new LinkedHashSet<>());
            check(texts.stream().noneMatch(text -> text.contains("REDACTME")),
                    "the redacted text is still in the body");
            return redactions.getBody().getRedactionsCount() + " redaction(s) applied";
        });
    }

    void blogPosts(Space space) {
        AtomicReference<BlogPost> created = new AtomicReference<>();
        step("CreateBlogPost", "CreateBlogPost", () -> {
            BlogPost post = stub().createBlogPost(CreateBlogPostRequest.newBuilder()
                    .setSpaceId(space.getId()).setTitle(run + " blog")
                    .setBody(storage("<p>blog REDACTME " + run + "</p>")).build()).getBlogPost();
            created.set(post);
            cleanups.add(() -> purge("blog post " + post.getId(),
                    () -> stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder()
                            .setId(post.getId()).build()),
                    () -> stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder()
                            .setId(post.getId()).setPurge(true).build())));
            BlogPost read = stub().getBlogPost(GetBlogPostRequest.newBuilder().setId(post.getId())
                    .build()).getBlogPost();
            check(read.getBody().getStorage().getValue().contains(run), "the body was not read back");
            return "blog post " + post.getId();
        });
        step("UpdateBlogPost", "UpdateBlogPost", () -> {
            BlogPost post = require(created.get(), "no blog post was created");
            BlogPost updated = stub().updateBlogPost(UpdateBlogPostRequest.newBuilder()
                    .setId(post.getId()).setTitle(run + " blog edited")
                    .setBody(storage("<p>blog edited REDACTME " + run + "</p>"))
                    .setExpectedVersion(post.getVersion().getNumber()).build()).getBlogPost();
            BlogPost read = stub().getBlogPost(GetBlogPostRequest.newBuilder().setId(post.getId())
                    .build()).getBlogPost();
            check(read.getTitle().equals(run + " blog edited"), "the title read back is " + read.getTitle());
            check(read.getBody().getStorage().getValue().contains("blog edited"),
                    "the edited body was not read back");
            return "version " + updated.getVersion().getNumber();
        });
        optional("RedactBlogPost", "RedactBlogPost", () -> {
            BlogPost post = require(created.get(), "no blog post was created");
            BlogPost read = stub().getBlogPost(GetBlogPostRequest.newBuilder().setId(post.getId())
                    .build()).getBlogPost();
            RedactionResponse redactions = stub().redactBlogPost(RedactBlogPostRequest.newBuilder()
                    .setId(post.getId()).setCreatedAt(read.getVersion().getCreatedAt())
                    .addBodyRedactions(RedactionPointer.newBuilder().setPointer("/content/0/content/0")
                            .setFrom(12).setTo(20).setReason("live write test")).build()).getRedactions();
            return redactions.getBody().getRedactionsCount() + " redaction(s) applied";
        });
        step("DeleteBlogPost", "DeleteBlogPost (trash, then purge)", () -> {
            BlogPost post = require(created.get(), "no blog post was created");
            stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(post.getId()).build());
            String purged = purgeTrashed("blog post " + post.getId(), () -> stub().deleteBlogPost(
                    DeleteBlogPostRequest.newBuilder().setId(post.getId()).setPurge(true).build()));
            expectNotFound(() -> stub().getBlogPost(GetBlogPostRequest.newBuilder()
                    .setId(post.getId()).build()));
            return backend.nonAdmin() ? purged : "blog post gone";
        });
    }

    void mutate(Space space, Page parent, Page page) {
        step("Mutate", "Mutate (several operations)", () -> {
            Page target = require(page, "the test page could not be created");
            ContentRef ref = ref(ContentType.CONTENT_TYPE_PAGE, target.getId());
            List<MutateRequest> operations = List.of(
                    MutateRequest.newBuilder().setOpId("page-a").setCreatePage(
                            CreatePageRequest.newBuilder().setSpaceId(space.getId())
                                    .setParentId(parent.getId()).setTitle(run + " mutate a")
                                    .setBody(storage("<p>mutate a</p>"))).build(),
                    MutateRequest.newBuilder().setOpId("page-b").setCreatePage(
                            CreatePageRequest.newBuilder().setSpaceId(space.getId())
                                    .setParentId(parent.getId()).setTitle(run + " mutate b")
                                    .setBody(storage("<p>mutate b</p>"))).build(),
                    MutateRequest.newBuilder().setOpId("label").setAddLabels(
                            AddLabelsRequest.newBuilder().setContentId(target.getId())
                                    .addLabels(LabelInput.newBuilder().setName("live-write-mutate")))
                            .build(),
                    MutateRequest.newBuilder().setOpId("property").setCreateContentProperty(
                            CreateContentPropertyRequest.newBuilder().setContent(ref)
                                    .setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                                    .setCustomKey(run + "-mutate").setValue(plainValue("m"))).build(),
                    MutateRequest.newBuilder().setOpId("stale").setUpdatePage(
                            UpdatePageRequest.newBuilder().setId(target.getId())
                                    .setTitle(target.getTitle()).setBody(storage("<p>stale</p>"))
                                    .setExpectedVersion(0)).build());
            Map<String, MutateResponse> answers = new HashMap<>();
            List<MutateResponse> all;
            backend.tape().unordered(true);
            try {
                all = mutateAll(operations);
            } finally {
                backend.tape().unordered(false);
            }
            for (MutateResponse answer : all) {
                check(answers.put(answer.getOpId(), answer) == null,
                        "operation " + answer.getOpId() + " was answered twice");
            }
            check(answers.keySet().equals(Set.of("page-a", "page-b", "label", "property", "stale")),
                    "answered operations: " + answers.keySet());
            for (String op : List.of("page-a", "page-b")) {
                MutateResponse answer = answers.get(op);
                check(answer.hasCreatePage(), op + " answered " + answer.getError());
                String id = answer.getCreatePage().getPage().getId();
                trackPage(id);
                check(stub().getPage(GetPageRequest.newBuilder().setId(id).build()).getPage()
                        .getParentId().equals(parent.getId()), op + " is not under the parent page");
            }
            check(answers.get("label").hasAddLabels(), "label answered " + answers.get("label").getError());
            check(labelNames(ref).contains("live-write-mutate"), "the label was not read back");
            check(answers.get("property").hasCreateContentProperty(),
                    "property answered " + answers.get("property").getError());
            check(answers.get("stale").getError().getCode() == MutateErrorCode.MUTATE_ERROR_CODE_CONFLICT,
                    "the stale update answered " + answers.get("stale").getOutcomeCase() + " "
                            + answers.get("stale").getError());
            return "5 operations answered once each: 4 succeeded, the stale update answered CONFLICT";
        });
    }

    /** Deletes one page of the run through DeletePage and checks trash and purge. */
    void deleteAndPurge(Space space, Page parent) {
        step("DeletePage", "DeletePage (trash, then purge)", () -> {
            Page page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " to delete")
                    .setBody(storage("<p>delete me</p>")).build()).getPage();
            trackPage(page.getId());
            stub().deletePage(DeletePageRequest.newBuilder().setId(page.getId()).build());
            checkTrashed(page.getId());
            String purged = purgeTrashed("page " + page.getId(), () -> stub().deletePage(
                    DeletePageRequest.newBuilder().setId(page.getId()).setPurge(true).build()));
            expectNotFound(() -> stub().getPage(GetPageRequest.newBuilder().setId(page.getId())
                    .addStatuses(ContentStatus.CONTENT_STATUS_TRASHED).build()));
            return purged;
        });
    }

    void contentStates(Space space, Page parent) {
        AtomicReference<String> pageId = new AtomicReference<>();
        AtomicReference<ContentState> assigned = new AtomicReference<>();
        step("GetContentStateSettings", "GetContentStateSettings", () -> {
            if (backend.nonAdmin()) {
                return AdminOnly.CONTENT_STATE_SETTINGS.refused(() -> stub().getContentStateSettings(
                        GetContentStateSettingsRequest.newBuilder().setSpaceKey(space.getKey()).build()));
            }
            ContentStateSettings settings = stub().getContentStateSettings(
                    GetContentStateSettingsRequest.newBuilder().setSpaceKey(space.getKey()).build())
                    .getSettings();
            return "states allowed: " + settings.getContentStatesAllowed() + "; custom states allowed: "
                    + settings.getCustomContentStatesAllowed() + "; " + settings.getSpaceContentStatesCount()
                    + " space state(s)";
        });
        step("SetContentState", "SetContentState (a new state by name and color)", () -> {
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " states")
                    .setBody(storage("<p>content states</p>")).build()).getPage();
            trackPage(created.getId());
            pageId.set(created.getId());
            ContentState state = stub().setContentState(SetContentStateRequest.newBuilder()
                    .setContentId(created.getId()).setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT)
                    .setNewState(ContentStateInput.newBuilder().setName(STATE_NAME).setColor(STATE_COLOR))
                    .build()).getAssignment().getState();
            check(state.getName().equals(STATE_NAME), "the state answered is " + state.getName());
            assigned.set(state);
            int version = stub().getPage(GetPageRequest.newBuilder().setId(created.getId()).build())
                    .getPage().getVersion().getNumber();
            return "state " + state.getId() + "; the page is at version " + version;
        });
        step("GetContentState", "GetContentState", () -> {
            ContentState set = require(assigned.get(), "no state was set");
            ContentStateAssignment read = stub().getContentState(GetContentStateRequest.newBuilder()
                    .setContentId(pageId.get()).build()).getAssignment();
            check(read.getState().getId() == set.getId() && read.getState().getName().equals(STATE_NAME),
                    "the state read back is " + read.getState().getId() + " " + read.getState().getName());
            check(!read.getLastUpdated().isEmpty(), "no time of the last change was read");
            return "state " + set.getId() + " read back";
        });
        AtomicReference<ContentState> suggested = new AtomicReference<>();
        step("GetAvailableContentStates", "GetAvailableContentStates", () -> {
            GetAvailableContentStatesResponse available = stub().getAvailableContentStates(
                    GetAvailableContentStatesRequest.newBuilder()
                            .setContentId(require(pageId.get(), "no page was created")).build());
            if (available.getSpaceContentStatesCount() > 0) {
                suggested.set(available.getSpaceContentStates(0));
            }
            return available.getSpaceContentStatesCount() + " space state(s), "
                    + available.getCustomContentStatesCount() + " custom state(s)";
        });
        step("ListCustomContentStates", "ListCustomContentStates", () -> {
            int states = 0;
            for (Iterator<ListCustomContentStatesResponse> rows = stub().listCustomContentStates(
                    ListCustomContentStatesRequest.getDefaultInstance()); rows.hasNext(); rows.next()) {
                states++;
            }
            return states + " custom state(s) of the caller";
        });
        step("ListSpaceContentStates", "ListSpaceContentStates", () -> {
            int states = 0;
            for (Iterator<ListSpaceContentStatesResponse> rows = stub().listSpaceContentStates(
                    ListSpaceContentStatesRequest.newBuilder().setSpaceKey(space.getKey()).build());
                    rows.hasNext(); rows.next()) {
                states++;
            }
            return states + " state(s) the space suggests";
        });
        step("SetContentState", "SetContentState (a state the space suggests, by id)", () -> {
            require(pageId.get(), "no page was created");
            ContentState wanted = require(suggested.get(), "the space suggests no state");
            ContentState state = stub().setContentState(SetContentStateRequest.newBuilder()
                    .setContentId(pageId.get()).setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT)
                    .setStateId(wanted.getId()).build())
                    .getAssignment().getState();
            check(state.getId() == wanted.getId(), "the state answered is " + state.getId());
            assigned.set(state);
            return "state " + state.getId() + " (" + state.getName() + ")";
        });
        step("ListContentWithState", "ListContentWithState", () -> {
            ContentState set = require(assigned.get(), "no state was set");
            for (int attempt = 0;; attempt++) {
                List<String> ids = new ArrayList<>();
                stub().listContentWithState(ListContentWithStateRequest.newBuilder()
                        .setSpaceKey(space.getKey()).setStateId(set.getId()).build())
                        .forEachRemaining(row -> ids.add(row.getContent().getId()));
                if (ids.contains(pageId.get())) {
                    return "the page is listed among " + ids.size() + " after " + attempt + " wait(s)";
                }
                check(attempt < 15, "the page is not listed with its state after 30 seconds: " + ids);
                backend.tape().pause(Duration.ofSeconds(2));
            }
        });
        step("RemoveContentState", "RemoveContentState", () -> {
            require(assigned.get(), "no state was set");
            // Confluence answers 409 while it still writes the state change before this one.
            ContentStateAssignment removed = null;
            int conflicts = 0;
            while (removed == null) {
                try {
                    removed = stub().removeContentState(RemoveContentStateRequest.newBuilder()
                            .setContentId(pageId.get())
                            .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT).build())
                            .getAssignment();
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.ABORTED || ++conflicts > 4) {
                        throw e;
                    }
                    backend.tape().pause(Duration.ofSeconds(2));
                }
            }
            check(!removed.hasState(), "a state was answered: " + removed.getState().getName());
            check(!stub().getContentState(GetContentStateRequest.newBuilder().setContentId(pageId.get())
                    .build()).getAssignment().hasState(), "the page still has a state");
            return "no state read back" + (conflicts == 0 ? "" : " (after " + conflicts
                    + " answer(s) of ABORTED)");
        });
    }

    void versions(Space space, Page parent) {
        AtomicReference<String> pageId = new AtomicReference<>();
        ContentRef[] ref = new ContentRef[1];
        step("RestoreContentVersion", "RestoreContentVersion (version 1 becomes the latest)", () -> {
            String title = run + " versions";
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(title)
                    .setBody(storage("<p>first body " + run + "</p>")).build()).getPage();
            trackPage(created.getId());
            int number = created.getVersion().getNumber();
            for (String body : List.of("second body", "third body")) {
                number = stub().updatePage(UpdatePageRequest.newBuilder().setId(created.getId())
                        .setTitle(title).setBody(storage("<p>" + body + "</p>"))
                        .setExpectedVersion(number).build()).getPage().getVersion().getNumber();
            }
            pageId.set(created.getId());
            ref[0] = ref(ContentType.CONTENT_TYPE_PAGE, created.getId());
            DetailedVersion restored = stub().restoreContentVersion(RestoreContentVersionRequest
                    .newBuilder().setContentId(created.getId()).setVersionNumber(1)
                    .setMessage("live write restore").build()).getVersion();
            check(restored.getNumber() == number + 1, "the restore answered version "
                    + restored.getNumber() + ", expected " + (number + 1));
            String read = readStorage(created.getId());
            check(read.contains("first body"), "the body after the restore is " + read);
            return "version 1 restored as version " + restored.getNumber();
        });
        step("DeleteContentVersion", "DeleteContentVersion (a historical version)", () -> {
            require(pageId.get(), "no page with versions was created");
            int before = versionCount(ref[0]);
            Runnable delete = () -> stub().deleteContentVersion(DeleteContentVersionRequest.newBuilder()
                    .setContentId(pageId.get()).setVersionNumber(2).build());
            if (backend.nonAdmin()) {
                String refused = AdminOnly.DELETE_CONTENT_VERSION.refused(delete);
                check(versionCount(ref[0]) == before, "the refused delete changed the versions listed");
                return refused;
            }
            delete.run();
            int after = versionCount(ref[0]);
            check(after == before - 1, "versions listed after the delete: " + after + ", before: " + before);
            check(readStorage(pageId.get()).contains("first body"), "the delete changed the current body");
            return before + " versions -> " + after;
        });
    }

    private int versionCount(ContentRef ref) {
        int versions = 0;
        for (Iterator<ListVersionsResponse> rows = stub().listVersions(
                ListVersionsRequest.newBuilder().setContent(ref).build()); rows.hasNext(); rows.next()) {
            versions++;
        }
        return versions;
    }

    private static AdfNode text(String text) {
        return AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText(text).build();
    }

    private static void collect(List<AdfNode> nodes, List<String> texts, Set<AdfNodeType> types) {
        for (AdfNode node : nodes) {
            types.add(node.getType());
            if (!node.getText().isEmpty()) {
                texts.add(node.getText());
            }
            collect(node.getContentList(), texts, types);
        }
    }

    private String readStorage(String pageId) {
        return stub().getPage(GetPageRequest.newBuilder().setId(pageId)
                .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML).build()).getPage()
                .getBody().getStorage().getValue();
    }

    private List<String> labelNames(ContentRef ref) {
        List<String> names = new ArrayList<>();
        stub().listLabels(ListLabelsRequest.newBuilder().setContent(ref).build())
                .forEachRemaining(row -> names.add(row.getLabel().getName()));
        return names;
    }

    private List<MutateResponse> mutateAll(List<MutateRequest> operations) throws Exception {
        List<MutateResponse> answers = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<MutateRequest> requests = ConfluenceServiceGrpc.newStub(channel)
                .mutate(collector(answers, failure, done));
        operations.forEach(requests::onNext);
        requests.onCompleted();
        check(done.await(5, TimeUnit.MINUTES), "Mutate did not finish in time");
        if (failure.get() != null) {
            throw Status.fromThrowable(failure.get()).asRuntimeException();
        }
        synchronized (answers) {
            return List.copyOf(answers);
        }
    }
}
