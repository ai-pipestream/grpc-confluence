package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import com.google.protobuf.Timestamp;
import java.io.Serial;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;


/**
 * The write rpc steps: each write is made through the gRPC service and read
 * back through the read rpcs, and every step leaves one {@link Row}. The same
 * steps run against the real workspace and against a recording of it; only
 * the {@link Backend} differs.
 */
final class WriteScenarios {

    /** The scenario that deletes what the run created. */
    static final String CLEANUP = "cleanup";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long CALL_DEADLINE_SECONDS = 120;
    private static final int LARGE_UPLOAD_BYTES = 5 * 1024 * 1024;
    private static final int UPLOAD_CHUNK_BYTES = 256 * 1024;
    /** The label of the step that is run live only and never recorded. */
    static final String OVERSIZE_STEP = "UploadAttachment (over the site's size limit)";
    private static final String STATE_NAME = "pipestream-live";
    private static final String STATE_COLOR = "#2684ff";
    /** Space permissions the run's own space can lose for a moment. */
    private static final Set<SpacePermissionOperationKey> SPARE_SPACE_OPERATIONS = Set.of(
            SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_EXPORT,
            SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_ARCHIVE,
            SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_RESTRICT_CONTENT);

    /**
     * What the steps run against.
     *
     * @param spaceKey the space everything is created in
     * @param run the title of the parent page, and the prefix of every name the run creates
     * @param admin whether the tenant-level writes run
     * @param customContentType a custom content type of the tenant, or null
     * @param inviteEmail the address InviteByEmail invites, or null
     * @param secrets values that must never reach a row
     * @param tape the HTTP transport of the service under test
     * @param oversizeBytes size of an upload the site must refuse as too large; 0 = no such step
     */
    record Backend(String spaceKey, String run, boolean admin, String customContentType,
            String inviteEmail, List<String> secrets, ExchangeTape tape, long oversizeBytes) {
    }

    /** The scenario of the app property rpcs, which needs a Forge app. */
    static final String APP_PROPERTIES = "app-properties";

    /** One report row. */
    record Row(String rpc, String label, String outcome, String detail) {
    }

    /** One named group of steps. */
    record Scenario(String name, Runnable body) {
    }

    /** One step of the run; answers the detail of a PASS. */
    @FunctionalInterface
    private interface Step {
        String run() throws Exception;
    }

    /** Ends a step as SKIPPED. */
    private static final class Skip extends RuntimeException {
        @Serial
        private static final long serialVersionUID = 1L;

        Skip(String reason) {
            super(reason);
        }
    }

    private final List<Row> rows = new ArrayList<>();
    private final List<String> leftBehind = new ArrayList<>();
    /** Items already listed as left in the trash. */
    private final Set<String> inTrash = new LinkedHashSet<>();
    /** Items that answered NOT_FOUND to the trash and to the purge: gone, or trashed by a step. */
    private final List<String> goneOrInTrash = new ArrayList<>();
    /** Cleanup actions, run last-created first. */
    private final List<Runnable> cleanups = new ArrayList<>();
    private final Channel channel;
    private final Backend backend;
    private final String run;
    private final boolean appProperties;
    private int localIds;
    private Space space;
    private Page parent;
    private Page adfPage;
    private Page page;

    WriteScenarios(Channel channel, Backend backend) {
        this(channel, backend, false);
    }

    private WriteScenarios(Channel channel, Backend backend, boolean appProperties) {
        this.channel = channel;
        this.backend = backend;
        this.run = backend.run();
        this.appProperties = appProperties;
    }

    /** The suite of the app property rpcs alone; its service must reach a Forge app. */
    static WriteScenarios appProperties(Channel channel, Backend backend) {
        return new WriteScenarios(channel, backend, true);
    }

    /** The scenario names of {@link #appProperties}, in the order they run. */
    static List<String> appPropertyNames() {
        return List.of(APP_PROPERTIES, CLEANUP);
    }

    /** The scenario names, in the order they run; {@link #CLEANUP} is last. */
    static List<String> names() {
        return List.of("setup", "pages-adf", "page-lifecycle", "labels", "content-properties",
                "comments", "attachments", "permissions", "classification", "tasks-redaction",
                "space-properties", "blog-posts", "custom-content", "tree-nodes", "mutate",
                "delete-purge", "content-states", "versions", "attachment-properties", "page-tree",
                "people", "conversions", "tenant", CLEANUP);
    }

    /** The scenarios in the order of {@link #names()}; each one needs those before it. */
    List<Scenario> scenarios() {
        if (appProperties) {
            return List.of(new Scenario(APP_PROPERTIES, this::appProperties),
                    new Scenario(CLEANUP, this::cleanUp));
        }
        return List.of(
                new Scenario("setup", this::setup),
                new Scenario("pages-adf", () -> inRun(() -> adfPage = pagesWithAdf(space, parent))),
                new Scenario("page-lifecycle", () -> inRun(() -> page = pageLifecycle(space, parent))),
                new Scenario("labels", () -> onPage(() -> labels(page), "AddLabels", "RemoveLabel")),
                new Scenario("content-properties", () -> onPage(() -> contentProperties(page),
                        "CreateContentProperty", "UpdateContentProperty", "DeleteContentProperty")),
                new Scenario("comments", () -> onPage(() -> comments(page),
                        "CreateFooterComment", "UpdateFooterComment", "DeleteFooterComment",
                        "CreateInlineComment", "UpdateInlineComment", "DeleteInlineComment")),
                new Scenario("attachments", () -> onPage(() -> attachments(page),
                        "UploadAttachment", "DeleteAttachment")),
                new Scenario("permissions", () -> onPage(() -> permissions(page, parent.getAuthorId()),
                        "AddContentPermissions", "SetContentPermissions", "DeleteContentPermissions",
                        "SetRestrictionState")),
                new Scenario("classification", () -> onPage(
                        () -> classification(page, space, backend.admin()),
                        "SetContentClassificationLevel", "ResetContentClassificationLevel",
                        "UpdateSpaceDefaultClassificationLevel",
                        "DeleteSpaceDefaultClassificationLevel")),
                new Scenario("tasks-redaction", () -> inRun(() -> tasksAndRedaction(adfPage))),
                new Scenario("space-properties", () -> inRun(() -> spaceProperties(space))),
                new Scenario("blog-posts", () -> inRun(() -> blogPosts(space))),
                new Scenario("custom-content", () -> inRun(() -> customContent(space, parent))),
                new Scenario("tree-nodes", () -> inRun(() -> treeNodes(space, parent))),
                new Scenario("mutate", () -> inRun(() -> mutate(space, parent, page))),
                new Scenario("delete-purge", () -> inRun(() -> deleteAndPurge(space, parent))),
                new Scenario("content-states", () -> inRun(() -> contentStates(space, parent))),
                new Scenario("versions", () -> inRun(() -> versions(space, parent))),
                new Scenario("attachment-properties", () -> onPage(() -> attachmentProperties(page),
                        "UpdateAttachmentProperties")),
                new Scenario("page-tree", () -> inRun(() -> pageTree(space, parent))),
                new Scenario("people", () -> inRun(() -> people(space, parent))),
                new Scenario("conversions", () -> inRun(() -> conversions(space, parent))),
                new Scenario("tenant", () -> inRun(() -> {
                    tenantLevel(space, backend.admin());
                    skipAll("needs a Forge app; run by the app property suite", "SetAppProperty",
                            "DeleteAppProperty");
                    auditLog(parent, backend.admin());
                })),
                new Scenario(CLEANUP, this::cleanUp));
    }

    /** The rows so far, in the order the steps ran. */
    List<Row> rows() {
        return List.copyOf(rows);
    }

    /** What the run could not delete. */
    List<String> leftBehind() {
        return List.copyOf(leftBehind);
    }

    /** Runs {@code body} unless the parent page is missing. */
    private void inRun(Runnable body) {
        if (parent != null) {
            body.run();
        }
    }

    /** Runs {@code body} on the test page; without one the rpcs are SKIPPED. */
    private void onPage(Runnable body, String... rpcs) {
        if (parent == null) {
            return;
        }
        if (page == null) {
            skipAll("the test page could not be created", rpcs);
            return;
        }
        body.run();
    }

    // ======================================================================
    // THE STEPS
    // ======================================================================

    private void setup() {
        step("CreatePage", "CreatePage (parent page, storage body)", () -> {
            Space found = stub().getSpace(GetSpaceRequest.newBuilder().setKey(backend.spaceKey())
                    .build()).getSpace();
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(found.getId())
                    .setTitle(run).setBody(storage("<p>Parent of the live write run " + run + ".</p>"))
                    .build()).getPage();
            trackPage(created.getId());
            space = found;
            parent = created;
            return "page " + created.getId() + " in space " + found.getKey();
        });
    }

    private Page pagesWithAdf(Space space, Page parent) {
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
            AdfDocument back = AdfCodec.fromJson(
                    JSON.readTree(read.getBody().getAtlasDocFormat().getValue()));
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

    private Page pageLifecycle(Space space, Page parent) {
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

    private void labels(Page page) {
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

    private void contentProperties(Page page) {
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

    private void spaceProperties(Space space) {
        AtomicReference<SpaceProperty> created = new AtomicReference<>();
        step("CreateSpaceProperty", "CreateSpaceProperty", () -> {
            SpaceProperty property = stub().createSpaceProperty(CreateSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                    .setCustomKey(run).setValue(plainValue("one")).build()).getProperty();
            created.set(property);
            cleanups.add(() -> {
                try {
                    stub().deleteSpaceProperty(DeleteSpacePropertyRequest.newBuilder()
                            .setSpaceId(space.getId()).setPropertyId(property.getId()).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                        leftBehind.add("space property " + property.getId() + ": " + describe(e));
                    }
                }
            });
            SpaceProperty read = stub().getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build()).getProperty();
            check(read.getValue().equals(plainValue("one")), "the value read back differs: " + read.getValue());
            return "property " + property.getId() + "; value identical";
        });
        step("UpdateSpaceProperty", "UpdateSpaceProperty", () -> {
            SpaceProperty property = require(created.get(), "no space property was created");
            stub().updateSpaceProperty(UpdateSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId())
                    .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run)
                    .setValue(plainValue("two"))
                    .setExpectedVersion(property.getVersion().getNumber()).build());
            SpaceProperty read = stub().getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build()).getProperty();
            check(read.getValue().equals(plainValue("two")), "the value read back differs: " + read.getValue());
            return "version " + read.getVersion().getNumber();
        });
        step("DeleteSpaceProperty", "DeleteSpaceProperty", () -> {
            SpaceProperty property = require(created.get(), "no space property was created");
            stub().deleteSpaceProperty(DeleteSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build());
            expectNotFound(() -> stub().getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build()));
            return "property gone";
        });
    }

    private void comments(Page page) {
        AtomicReference<Comment> footer = new AtomicReference<>();
        step("CreateFooterComment", "CreateFooterComment", () -> {
            Comment comment = stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                    .setPageId(page.getId()).setBody(storage("<p>footer " + run + "</p>")).build())
                    .getComment();
            footer.set(comment);
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_FOOTER).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("footer " + run),
                    "the comment body was not read back");
            check(read.getPageId().equals(page.getId()), "the comment is not on the page");
            return "comment " + comment.getId();
        });
        step("UpdateFooterComment", "UpdateFooterComment", () -> {
            Comment comment = require(footer.get(), "no footer comment was created");
            stub().updateFooterComment(UpdateFooterCommentRequest.newBuilder().setId(comment.getId())
                    .setBody(storage("<p>footer edited " + run + "</p>"))
                    .setExpectedVersion(comment.getVersion().getNumber()).build());
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_FOOTER).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("footer edited"),
                    "the edited body was not read back");
            return "version " + read.getVersion().getNumber();
        });
        step("DeleteFooterComment", "DeleteFooterComment", () -> {
            Comment comment = require(footer.get(), "no footer comment was created");
            stub().deleteFooterComment(DeleteFooterCommentRequest.newBuilder()
                    .setId(comment.getId()).build());
            expectNotFound(() -> stub().getComment(GetCommentRequest.newBuilder()
                    .setId(comment.getId()).setKind(CommentKind.COMMENT_KIND_FOOTER).build()));
            return "comment gone";
        });

        AtomicReference<Comment> inline = new AtomicReference<>();
        step("CreateInlineComment", "CreateInlineComment", () -> {
            Comment comment = stub().createInlineComment(CreateInlineCommentRequest.newBuilder()
                    .setPageId(page.getId()).setBody(storage("<p>inline " + run + "</p>"))
                    .setSelection(InlineCommentSelection.newBuilder().setTextSelection("inlinetarget")
                            .setTextSelectionMatchCount(1).setTextSelectionMatchIndex(0)).build())
                    .getComment();
            inline.set(comment);
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_INLINE).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("inline " + run),
                    "the comment body was not read back");
            check(read.getInlineProperties().getInlineOriginalSelection().equals("inlinetarget"),
                    "the selection read back is "
                            + read.getInlineProperties().getInlineOriginalSelection());
            return "comment " + comment.getId();
        });
        step("UpdateInlineComment", "UpdateInlineComment (resolve)", () -> {
            Comment comment = require(inline.get(), "no inline comment was created");
            stub().updateInlineComment(UpdateInlineCommentRequest.newBuilder().setId(comment.getId())
                    .setBody(storage("<p>inline edited " + run + "</p>"))
                    .setExpectedVersion(comment.getVersion().getNumber()).setResolved(true).build());
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_INLINE).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("inline edited"),
                    "the edited body was not read back");
            return "resolution " + read.getResolutionStatus();
        });
        step("DeleteInlineComment", "DeleteInlineComment", () -> {
            Comment comment = require(inline.get(), "no inline comment was created");
            stub().deleteInlineComment(DeleteInlineCommentRequest.newBuilder()
                    .setId(comment.getId()).build());
            expectNotFound(() -> stub().getComment(GetCommentRequest.newBuilder()
                    .setId(comment.getId()).setKind(CommentKind.COMMENT_KIND_INLINE).build()));
            return "comment gone";
        });
    }

    private void attachments(Page page) {
        AtomicReference<Attachment> small = new AtomicReference<>();
        byte[] smallBytes = ("hello live write " + run + "\n").getBytes(StandardCharsets.UTF_8);
        step("UploadAttachment", "UploadAttachment (small)", () -> {
            Attachment attachment = upload(page.getId(), run + ".txt", "text/plain", smallBytes, false);
            small.set(attachment);
            check(Arrays.equals(download(attachment.getId()), smallBytes),
                    "the bytes read back differ");
            return "attachment " + attachment.getId() + "; " + smallBytes.length + " bytes identical";
        });
        step("UploadAttachment", "UploadAttachment (multi-MB, streamed)", () -> {
            byte[] large = new byte[LARGE_UPLOAD_BYTES];
            new Random(42).nextBytes(large);
            Attachment attachment = upload(page.getId(), run + ".bin", "application/octet-stream",
                    large, false);
            check(sha256(download(attachment.getId())).equals(sha256(large)),
                    "the SHA-256 of the bytes read back differs");
            return "attachment " + attachment.getId() + "; " + large.length + " bytes, SHA-256 identical";
        });
        if (backend.oversizeBytes() > 0) {
            step("UploadAttachment", OVERSIZE_STEP, () -> {
                // Not recorded: a replay would have to produce the same bytes again.
                backend.tape().mute(true);
                try {
                    return refusedAsTooLarge(page.getId(), run + "-oversize.bin", backend.oversizeBytes());
                } finally {
                    backend.tape().mute(false);
                }
            });
        }
        step("UploadAttachment", "UploadAttachment (replace_existing adds a version)", () -> {
            require(small.get(), "no attachment was uploaded");
            byte[] next = ("second version " + run + "\n").getBytes(StandardCharsets.UTF_8);
            Attachment attachment = upload(page.getId(), run + ".txt", "text/plain", next, true);
            check(Arrays.equals(download(attachment.getId()), next),
                    "the bytes read back differ");
            return "attachment " + attachment.getId() + " version " + attachment.getVersion().getNumber();
        });
        step("DeleteAttachment", "DeleteAttachment (trash, then purge)", () -> {
            Attachment attachment = require(small.get(), "no attachment was uploaded");
            stub().deleteAttachment(DeleteAttachmentRequest.newBuilder().setId(attachment.getId()).build());
            String purge;
            try {
                stub().deleteAttachment(DeleteAttachmentRequest.newBuilder().setId(attachment.getId())
                        .setPurge(true).build());
                purge = "purged";
            } catch (StatusRuntimeException e) {
                leftInTrash("attachment " + attachment.getId(), e);
                purge = "purge answered " + describe(e);
            }
            return "trashed; " + purge;
        });
    }

    private void permissions(Page page, String self) {
        ContentRef ref = ref(ContentType.CONTENT_TYPE_PAGE, page.getId());
        ContentPermissionPrincipal me = ContentPermissionPrincipal.newBuilder()
                .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                .setPrincipalId(self).build();
        ContentPermissionGrant grant = ContentPermissionGrant.newBuilder()
                .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                .addPrincipals(me).build();
        step("AddContentPermissions", "AddContentPermissions", restrictionWrite(() -> {
            stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(ref)
                    .addPermissions(grant).build());
            check(permissionHolders(ref).contains(self), "the permission was not read back");
            return "update permission for the caller";
        }));
        step("SetRestrictionState", "SetRestrictionState", restrictionWrite(() -> {
            stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref)
                    .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED).build());
            ContentRestrictionState read = stub().getRestrictionState(
                    GetRestrictionStateRequest.newBuilder().setContent(ref).build())
                    .getRestrictionState().getState();
            check(read == ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED,
                    "the state read back is " + read);
            return "EDIT_RESTRICTED read back";
        }));
        step("SetContentPermissions", "SetContentPermissions", restrictionWrite(() -> {
            stub().setContentPermissions(SetContentPermissionsRequest.newBuilder().setContent(ref)
                    .addPermissions(grant).build());
            check(permissionHolders(ref).contains(self), "the permission was not read back");
            return "permissions replaced";
        }));
        step("SetRestrictionState", "SetRestrictionState (back to OPEN)", restrictionWrite(() -> {
            stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref)
                    .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build());
            ContentRestrictionState read = stub().getRestrictionState(
                    GetRestrictionStateRequest.newBuilder().setContent(ref).build())
                    .getRestrictionState().getState();
            check(read == ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN,
                    "the state read back is " + read);
            return "OPEN read back";
        }));
        step("DeleteContentPermissions", "DeleteContentPermissions", restrictionWrite(() -> {
            stub().deleteContentPermissions(DeleteContentPermissionsRequest.newBuilder().setContent(ref)
                    .setAllowSelfLockout(true).build());
            check(permissionHolders(ref).isEmpty(), "permissions remain: " + permissionHolders(ref));
            return "no direct permissions left";
        }));
    }

    /**
     * Turns the tenant's answer that this user may not change restrictions
     * into a SKIPPED row.
     */
    private Step restrictionWrite(Step body) {
        return () -> {
            try {
                return body.run();
            } catch (StatusRuntimeException e) {
                String description = String.valueOf(e.getStatus().getDescription());
                if (e.getStatus().getCode() == Status.Code.NOT_FOUND
                        && description.contains("must have permissions to update restrictions")) {
                    throw new Skip("the tenant does not let this user change restrictions: " + describe(e));
                }
                throw e;
            }
        };
    }

    private void classification(Page page, Space space, boolean admin) {
        ContentRef ref = ref(ContentType.CONTENT_TYPE_PAGE, page.getId());
        List<ClassificationLevel> levels = new ArrayList<>();
        String unavailable = null;
        try {
            levels.addAll(stub().listClassificationLevels(
                    ListClassificationLevelsRequest.getDefaultInstance()).getLevelsList());
            if (levels.isEmpty()) {
                unavailable = "classification disabled: the tenant has no classification levels";
            }
        } catch (StatusRuntimeException e) {
            unavailable = "classification disabled: " + describe(e);
        }
        if (unavailable != null) {
            skipAll(unavailable, "SetContentClassificationLevel", "ResetContentClassificationLevel",
                    "UpdateSpaceDefaultClassificationLevel", "DeleteSpaceDefaultClassificationLevel");
            return;
        }
        String level = levels.get(0).getId();
        optional("SetContentClassificationLevel", "SetContentClassificationLevel", () -> {
            stub().setContentClassificationLevel(SetContentClassificationLevelRequest.newBuilder()
                    .setContent(ref).setClassificationLevelId(level).build());
            return "level " + level;
        });
        optional("ResetContentClassificationLevel", "ResetContentClassificationLevel", () -> {
            stub().resetContentClassificationLevel(ResetContentClassificationLevelRequest.newBuilder()
                    .setContent(ref).build());
            return "reset";
        });
        if (!admin) {
            skipAll("tenant-level, not run", "UpdateSpaceDefaultClassificationLevel",
                    "DeleteSpaceDefaultClassificationLevel");
            return;
        }
        optional("UpdateSpaceDefaultClassificationLevel", "UpdateSpaceDefaultClassificationLevel", () -> {
            stub().updateSpaceDefaultClassificationLevel(
                    UpdateSpaceDefaultClassificationLevelRequest.newBuilder()
                            .setSpaceId(space.getId()).setClassificationLevelId(level).build());
            return "level " + level;
        });
        optional("DeleteSpaceDefaultClassificationLevel", "DeleteSpaceDefaultClassificationLevel", () -> {
            stub().deleteSpaceDefaultClassificationLevel(
                    DeleteSpaceDefaultClassificationLevelRequest.newBuilder()
                            .setSpaceId(space.getId()).build());
            return "default removed";
        });
    }

    private void tasksAndRedaction(Page adfPage) {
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
            String body = stub().getPage(GetPageRequest.newBuilder().setId(page.getId())
                    .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build()).getPage()
                    .getBody().getAtlasDocFormat().getValue();
            check(!body.contains("REDACTME"), "the redacted text is still in the body");
            return redactions.getBody().getRedactionsCount() + " redaction(s) applied";
        });
    }

    private void blogPosts(Space space) {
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
            purgeTrashed("blog post " + post.getId(), () -> stub().deleteBlogPost(
                    DeleteBlogPostRequest.newBuilder().setId(post.getId()).setPurge(true).build()));
            expectNotFound(() -> stub().getBlogPost(GetBlogPostRequest.newBuilder()
                    .setId(post.getId()).build()));
            return "blog post gone";
        });
    }

    private void customContent(Space space, Page parent) {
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

    private void treeNodes(Space space, Page parent) {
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

    private void mutate(Space space, Page parent, Page page) {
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
    private void deleteAndPurge(Space space, Page parent) {
        step("DeletePage", "DeletePage (trash, then purge)", () -> {
            Page page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " to delete")
                    .setBody(storage("<p>delete me</p>")).build()).getPage();
            trackPage(page.getId());
            stub().deletePage(DeletePageRequest.newBuilder().setId(page.getId()).build());
            ContentStatus status = trashedStatus(page.getId());
            check(status == ContentStatus.CONTENT_STATUS_TRASHED, "the status after the delete is " + status);
            purgeTrashed("page " + page.getId(), () -> stub().deletePage(
                    DeletePageRequest.newBuilder().setId(page.getId()).setPurge(true).build()));
            expectNotFound(() -> stub().getPage(GetPageRequest.newBuilder().setId(page.getId())
                    .addStatuses(ContentStatus.CONTENT_STATUS_TRASHED).build()));
            return "trashed, then purged";
        });
    }

    private void contentStates(Space space, Page parent) {
        AtomicReference<String> pageId = new AtomicReference<>();
        AtomicReference<ContentState> assigned = new AtomicReference<>();
        step("GetContentStateSettings", "GetContentStateSettings", () -> {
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

    private void versions(Space space, Page parent) {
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
            stub().deleteContentVersion(DeleteContentVersionRequest.newBuilder()
                    .setContentId(pageId.get()).setVersionNumber(2).build());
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

    private void attachmentProperties(Page page) {
        AtomicReference<Attachment> current = new AtomicReference<>();
        byte[] first = ("attachment properties " + run + "\n").getBytes(StandardCharsets.UTF_8);
        String renamed = run + "-renamed.txt";
        step("UpdateAttachmentProperties", "UpdateAttachmentProperties (file name and comment)", () -> {
            Attachment uploaded = upload(page.getId(), run + "-properties.txt", "text/plain", first, false);
            Attachment updated = stub().updateAttachmentProperties(UpdateAttachmentPropertiesRequest
                    .newBuilder().setContentId(page.getId()).setAttachmentId(uploaded.getId())
                    .setExpectedVersion(uploaded.getVersion().getNumber()).setTitle(renamed)
                    .setComment("renamed by the live write run").build()).getAttachment();
            check(updated.getId().equals(uploaded.getId()), "another attachment was answered: "
                    + updated.getId());
            current.set(updated);
            Attachment read = stub().getAttachment(GetAttachmentRequest.newBuilder()
                    .setId(uploaded.getId()).build()).getAttachment();
            check(read.getTitle().equals(renamed), "the file name read back is " + read.getTitle());
            check(read.getComment().equals("renamed by the live write run"),
                    "the comment read back is " + read.getComment());
            check(Arrays.equals(download(uploaded.getId()), first), "the bytes changed");
            current.set(read);
            return "file name and comment read back; version " + uploaded.getVersion().getNumber()
                    + " -> " + read.getVersion().getNumber();
        });
        step("UploadAttachment", "UploadAttachment (attachment_id adds a version)", () -> {
            Attachment attachment = require(current.get(), "no attachment was renamed");
            byte[] next = ("second version by id " + run + "\n").getBytes(StandardCharsets.UTF_8);
            Attachment replaced = upload(page.getId(), renamed, "text/plain", next, false,
                    attachment.getId());
            check(replaced.getId().equals(attachment.getId()), "another attachment was answered: "
                    + replaced.getId());
            check(replaced.getVersion().getNumber() > attachment.getVersion().getNumber(),
                    "the version is still " + replaced.getVersion().getNumber());
            check(Arrays.equals(download(attachment.getId()), next),
                    "the bytes read back differ");
            return "version " + attachment.getVersion().getNumber() + " -> "
                    + replaced.getVersion().getNumber() + "; bytes identical";
        });
    }

    private void pageTree(Space space, Page parent) {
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

    /** Renames the run's own space and changes its settings and labels. */
    private void ownSpaceSettings(AtomicReference<Space> ownSpace) {
        step("UpdateSpace", "UpdateSpace (name and description)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String name = run + " renamed";
            Space updated = stub().updateSpace(UpdateSpaceRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setName(name)
                    .setDescription("Renamed by the live write run " + run).build()).getSpace();
            check(updated.getName().equals(name), "the name answered is " + updated.getName());
            Space read = stub().getSpace(GetSpaceRequest.newBuilder().setId(created.getId())
                    .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_PLAIN).build())
                    .getSpace();
            check(read.getName().equals(name), "the name read back is " + read.getName());
            check(read.getDescription().getPlain().getValue().contains("Renamed by the live write run"),
                    "the description read back is " + read.getDescription().getPlain().getValue());
            return "name and description read back";
        });
        AtomicReference<SpaceSettings> before = new AtomicReference<>();
        step("GetSpaceSettings", "GetSpaceSettings", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SpaceSettings settings = stub().getSpaceSettings(GetSpaceSettingsRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build()).getSettings();
            before.set(settings);
            return "route override: " + settings.getRouteOverrideEnabled() + "; content mode: "
                    + settings.getContentMode();
        });
        step("UpdateSpaceSettings", "UpdateSpaceSettings (route override)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            boolean wanted = !require(before.get(), "the settings were not read").getRouteOverrideEnabled();
            SpaceSettings updated = stub().updateSpaceSettings(UpdateSpaceSettingsRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setRouteOverrideEnabled(wanted).build()).getSettings();
            check(updated.getRouteOverrideEnabled() == wanted, "the setting answered is "
                    + updated.getRouteOverrideEnabled());
            SpaceSettings read = stub().getSpaceSettings(GetSpaceSettingsRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build()).getSettings();
            check(read.getRouteOverrideEnabled() == wanted, "the setting read back is "
                    + read.getRouteOverrideEnabled());
            return "route override " + !wanted + " -> " + wanted + ", read back";
        });
        String label = "live-space-" + run.substring(run.length() - 8);
        boolean labelled = step("AddSpaceLabels", "AddSpaceLabels", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            AddSpaceLabelsResponse added = stub().addSpaceLabels(AddSpaceLabelsRequest.newBuilder()
                    .setSpaceKey(created.getKey())
                    .addLabels(LabelInput.newBuilder().setName(label))
                    .addLabels(LabelInput.newBuilder().setPrefix(LabelPrefix.LABEL_PREFIX_GLOBAL)
                            .setName(label + "-b"))
                    .build());
            List<String> answered = added.getLabelsList().stream().map(Label::getName).toList();
            check(answered.containsAll(List.of(label, label + "-b")), "the labels answered are " + answered);
            List<String> read = spaceLabels(created.getId());
            check(read.containsAll(List.of(label, label + "-b")), "the labels read back are " + read);
            return added.getLabelsCount() + " label(s) on the space";
        });
        step("RemoveSpaceLabel", "RemoveSpaceLabel", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            if (!labelled) {
                throw new Skip("no label was added");
            }
            stub().removeSpaceLabel(RemoveSpaceLabelRequest.newBuilder().setSpaceKey(created.getKey())
                    .setName(label).setPrefix(LabelPrefix.LABEL_PREFIX_GLOBAL).build());
            List<String> read = spaceLabels(created.getId());
            check(!read.contains(label) && read.contains(label + "-b"), "labels after the removal: " + read);
            return "label gone, the other kept";
        });
    }

    private List<String> spaceLabels(String spaceId) {
        return stub().getSpace(GetSpaceRequest.newBuilder().setId(spaceId)
                .setInclude(SpaceIncludes.newBuilder().setLabels(true)).build()).getSpace()
                .getLabelsList().stream().map(Label::getName).toList();
    }

    /**
     * Removes one permission of the run's own space and adds it again. A site on space roles
     * may refuse these routes; the steps are then SKIPPED.
     */
    private void ownSpacePermissions(AtomicReference<Space> ownSpace) {
        AtomicReference<SpacePermissionAssignment> removed = new AtomicReference<>();
        optional("RemoveSpacePermission", "RemoveSpacePermission", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SpacePermissionAssignment target = null;
            for (SpacePermissionAssignment assignment : spacePermissions(created.getId())) {
                SpacePermissionOperationKey key = assignment.getOperation().getKey();
                boolean spare = key == SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_EXPORT;
                if (spare || (target == null && SPARE_SPACE_OPERATIONS.contains(key))) {
                    target = assignment;
                    if (spare) {
                        break;
                    }
                }
            }
            SpacePermissionAssignment chosen = require(target,
                    "the space lists no permission the run can do without");
            stub().removeSpacePermission(RemoveSpacePermissionRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setPermissionId(chosen.getId()).build());
            removed.set(chosen);
            check(spacePermissions(created.getId()).stream()
                    .noneMatch(assignment -> assignment.getId().equals(chosen.getId())),
                    "the permission is still listed");
            return chosen.getOperation().getKey() + " on " + chosen.getOperation().getTargetType()
                    + " of a " + chosen.getPrincipal().getType() + " is no longer listed";
        });
        optional("AddSpacePermission", "AddSpacePermission (the removed one again)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SpacePermissionAssignment wanted = require(removed.get(), "no permission was removed");
            SpacePermissionAssignment added = stub().addSpacePermission(AddSpacePermissionRequest
                    .newBuilder().setSpaceKey(created.getKey()).setPrincipal(wanted.getPrincipal())
                    .setOperation(wanted.getOperation()).build()).getPermission();
            check(!added.getId().isEmpty(), "no permission id was answered");
            check(spacePermissions(created.getId()).stream().anyMatch(assignment ->
                    assignment.getPrincipal().equals(wanted.getPrincipal())
                            && assignment.getOperation().equals(wanted.getOperation())),
                    "the permission is not listed again");
            return "permission " + added.getId() + " listed again";
        });
        optional("SetSpaceCustomContentPermissions", "SetSpaceCustomContentPermissions", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String type = require(backend.customContentType(), "no custom content type to name");
            stub().setSpaceCustomContentPermissions(SetSpaceCustomContentPermissionsRequest.newBuilder()
                    .setSpaceKey(created.getKey())
                    .setPrincipal(SpacePermissionPrincipal.newBuilder()
                            .setType(SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_USER)
                            .setId(created.getAuthorId()))
                    .addOperations(SpaceCustomContentPermission.newBuilder()
                            .setKey(SpaceCustomContentOperation.SPACE_CUSTOM_CONTENT_OPERATION_READ)
                            .setTarget(type).setAccess(true))
                    .build());
            return "read access to the custom content type set for the caller";
        });
    }

    private List<SpacePermissionAssignment> spacePermissions(String spaceId) {
        List<SpacePermissionAssignment> assignments = new ArrayList<>();
        stub().listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest.newBuilder()
                .setSpaceId(spaceId).build())
                .forEachRemaining(row -> assignments.add(row.getAssignment()));
        return assignments;
    }

    /** Creates, changes and deletes a page template of the run's own space. */
    private void ownSpaceTemplates(AtomicReference<Space> ownSpace) {
        AtomicReference<String> templateId = new AtomicReference<>();
        String name = run + " template";
        step("CreateContentTemplate", "CreateContentTemplate", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            ContentTemplate made = stub().createContentTemplate(CreateContentTemplateRequest
                    .newBuilder().setName(name).setBody(storage("<p>template of " + run + "</p>"))
                    .setDescription("Created by the live write run")
                    .addLabels(LabelInput.newBuilder().setName("live-template"))
                    .setSpaceKey(created.getKey()).build()).getTemplate();
            check(!made.getTemplateId().isEmpty(), "no template id was answered");
            templateId.set(made.getTemplateId());
            cleanups.add(() -> {
                if (templateId.get() != null && ownSpace.get() != null) {
                    remove("template " + made.getTemplateId(), () -> stub().deleteContentTemplate(
                            DeleteContentTemplateRequest.newBuilder()
                                    .setTemplateId(made.getTemplateId()).build()));
                }
            });
            ContentTemplate read = stub().getContentTemplate(GetContentTemplateRequest.newBuilder()
                    .setTemplateId(made.getTemplateId()).setIncludeBody(true).build()).getTemplate();
            check(read.getName().equals(name), "the name read back is " + read.getName());
            check(read.getBody().getStorage().getValue().contains("template of " + run),
                    "the body read back is " + read.getBody().getStorage().getValue());
            check(templateIds(created.getKey()).contains(made.getTemplateId()),
                    "the space does not list the template");
            return "template " + made.getTemplateId() + " (" + read.getTemplateType() + "), labels "
                    + read.getLabelsList().stream().map(Label::getName).toList();
        });
        step("UpdateContentTemplate", "UpdateContentTemplate", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String id = require(templateId.get(), "no template was created");
            ContentTemplate updated = stub().updateContentTemplate(UpdateContentTemplateRequest
                    .newBuilder().setTemplateId(id).setName(name + " edited")
                    .setBody(storage("<p>edited template of " + run + "</p>"))
                    .setDescription("Edited by the live write run")
                    .setSpaceKey(created.getKey()).build()).getTemplate();
            check(updated.getName().equals(name + " edited"),
                    "the name answered is " + updated.getName());
            ContentTemplate read = stub().getContentTemplate(GetContentTemplateRequest.newBuilder()
                    .setTemplateId(id).setIncludeBody(true).build()).getTemplate();
            check(read.getName().equals(name + " edited"), "the name read back is " + read.getName());
            check(read.getBody().getStorage().getValue().contains("edited template"),
                    "the body read back is " + read.getBody().getStorage().getValue());
            return "name, description and body read back";
        });
        step("DeleteContentTemplate", "DeleteContentTemplate", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String id = require(templateId.get(), "no template was created");
            stub().deleteContentTemplate(DeleteContentTemplateRequest.newBuilder()
                    .setTemplateId(id).build());
            templateId.set(null);
            check(!templateIds(created.getKey()).contains(id), "the space still lists the template");
            return "the space no longer lists the template";
        });
    }

    private List<String> templateIds(String spaceKey) {
        List<String> ids = new ArrayList<>();
        stub().listContentTemplates(ListContentTemplatesRequest.newBuilder().setSpaceKey(spaceKey)
                .build()).forEachRemaining(row -> ids.add(row.getTemplate().getTemplateId()));
        return ids;
    }

    /** The theme and the look and feel of the run's own space. */
    private void ownSpaceLookAndFeel(AtomicReference<Space> ownSpace) {
        optional("SetSpaceTheme", "SetSpaceTheme", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            Iterator<ListThemesResponse> themes = stub().listThemes(
                    ListThemesRequest.getDefaultInstance());
            if (!themes.hasNext()) {
                throw new Skip("the site lists no theme");
            }
            String themeKey = themes.next().getTheme().getThemeKey();
            Theme set = stub().setSpaceTheme(SetSpaceThemeRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setThemeKey(themeKey).build()).getTheme();
            check(set.getThemeKey().equals(themeKey), "the theme answered is " + set.getThemeKey());
            Theme read = stub().getSpaceTheme(GetSpaceThemeRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build()).getTheme();
            check(read.getThemeKey().equals(themeKey), "the theme read back is " + read.getThemeKey());
            return "theme " + themeKey + " read back";
        });
        optional("ResetSpaceTheme", "ResetSpaceTheme", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            stub().resetSpaceTheme(ResetSpaceThemeRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build());
            try {
                Theme read = stub().getSpaceTheme(GetSpaceThemeRequest.newBuilder()
                        .setSpaceKey(created.getKey()).build()).getTheme();
                return "the space then reads theme \"" + read.getThemeKey() + "\"";
            } catch (StatusRuntimeException e) {
                check(e.getStatus().getCode() == Status.Code.NOT_FOUND, "the read answered "
                        + describe(e));
                return "the space then has no theme of its own (NOT_FOUND)";
            }
        });
        String colour = "#123456";
        optional("UpdateCustomLookAndFeel", "UpdateCustomLookAndFeel (own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            LookAndFeelSettings before = lookAndFeel(created.getKey());
            LookAndFeel base = before.hasCustom() ? before.getCustom() : before.getGlobal();
            LookAndFeel answered = stub().updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest
                    .newBuilder().setSpaceKey(created.getKey())
                    .setLookAndFeel(base.toBuilder()
                            .setHeadings(LookAndFeelColor.newBuilder().setColor(colour)))
                    .build()).getLookAndFeel();
            check(answered.getHeadings().getColor().equalsIgnoreCase(colour),
                    "the heading colour answered is " + answered.getHeadings().getColor());
            LookAndFeel read = lookAndFeel(created.getKey()).getCustom();
            check(read.getHeadings().getColor().equalsIgnoreCase(colour),
                    "the heading colour read back is " + read.getHeadings().getColor());
            check(read.getLinks().equals(base.getLinks()), "the link colour changed to "
                    + read.getLinks().getColor());
            return "heading colour " + colour + " read back; selected was " + before.getSelected();
        });
        optional("SelectLookAndFeel", "SelectLookAndFeel (own space, global then custom)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SelectLookAndFeelResponse global = stub().selectLookAndFeel(SelectLookAndFeelRequest
                    .newBuilder().setSpaceKey(created.getKey())
                    .setType(LookAndFeelType.LOOK_AND_FEEL_TYPE_GLOBAL).build());
            check(global.getType() == LookAndFeelType.LOOK_AND_FEEL_TYPE_GLOBAL,
                    "the selection answered is " + global.getType());
            LookAndFeelType read = lookAndFeel(created.getKey()).getSelected();
            check(read == LookAndFeelType.LOOK_AND_FEEL_TYPE_GLOBAL,
                    "the selection read back is " + read);
            try {
                stub().selectLookAndFeel(SelectLookAndFeelRequest.newBuilder()
                        .setSpaceKey(created.getKey())
                        .setType(LookAndFeelType.LOOK_AND_FEEL_TYPE_CUSTOM).build());
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.ABORTED) {
                    throw e;
                }
                return "global read back; custom refused: " + describe(e);
            }
            LookAndFeelType custom = lookAndFeel(created.getKey()).getSelected();
            check(custom == LookAndFeelType.LOOK_AND_FEEL_TYPE_CUSTOM,
                    "the selection read back after the second change is " + custom);
            return "global, then custom, each read back";
        });
        optional("ResetCustomLookAndFeel", "ResetCustomLookAndFeel (own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            stub().resetCustomLookAndFeel(ResetCustomLookAndFeelRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build());
            LookAndFeelSettings read = lookAndFeel(created.getKey());
            check(!read.getCustom().getHeadings().getColor().equalsIgnoreCase(colour),
                    "the custom heading colour is still " + colour);
            return "the custom heading colour is back to \""
                    + read.getCustom().getHeadings().getColor() + "\"";
        });
    }

    private LookAndFeelSettings lookAndFeel(String spaceKey) {
        return stub().getLookAndFeelSettings(GetLookAndFeelSettingsRequest.newBuilder()
                .setSpaceKey(spaceKey).build()).getSettings();
    }

    /** Body conversions, and the macro of a page of the run read and converted. */
    private void conversions(Space space, Page parent) {
        AtomicReference<Page> macroPage = new AtomicReference<>();
        AtomicReference<String> macroId = new AtomicReference<>();
        step("GetMacroBody", "GetMacroBody", () -> {
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " macro")
                    .setBody(storage("<p>before the macro</p><ac:structured-macro ac:name=\"info\""
                            + " ac:schema-version=\"1\"><ac:parameter ac:name=\"title\">live"
                            + "</ac:parameter><ac:rich-text-body><p>macro body of " + run
                            + "</p></ac:rich-text-body></ac:structured-macro>")).build()).getPage();
            trackPage(created.getId());
            Page read = stub().getPage(GetPageRequest.newBuilder().setId(created.getId())
                    .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML).build()).getPage();
            String stored = read.getBody().getStorage().getValue();
            String marker = "ac:macro-id=\"";
            int at = stored.indexOf(marker);
            check(at >= 0, "the stored body names no macro id: " + stored);
            String id = stored.substring(at + marker.length(),
                    stored.indexOf('"', at + marker.length()));
            macroPage.set(read);
            macroId.set(id);
            MacroInstance macro = stub().getMacroBody(GetMacroBodyRequest.newBuilder()
                    .setContentId(read.getId()).setVersion(read.getVersion().getNumber())
                    .setMacroId(id).build()).getMacro();
            check(macro.getName().equals("info"), "the macro read is " + macro.getName());
            check(macro.getBody().contains("macro body of " + run),
                    "the macro body read is " + macro.getBody());
            return "macro \"" + macro.getName() + "\" of page " + read.getId() + ", parameters "
                    + macro.getParameters().getEntriesList().stream().map(PropertyEntry::getKey)
                            .toList();
        });
        step("ConvertMacroBody", "ConvertMacroBody (to view)", () -> {
            Page page = require(macroPage.get(), "no macro page was created");
            ConvertedBody body = stub().convertMacroBody(ConvertMacroBodyRequest.newBuilder()
                    .setContentId(page.getId()).setVersion(page.getVersion().getNumber())
                    .setMacroId(require(macroId.get(), "no macro id was read"))
                    .setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML).build()).getBody();
            check(body.getBody().getFormat() == BodyFormat.BODY_FORMAT_RENDERED_XHTML,
                    "the format answered is " + body.getBody().getFormat());
            check(body.getBody().getValue().contains("macro body of " + run),
                    "the converted body is " + body.getBody().getValue());
            return body.getBody().getValue().length() + " characters of view";
        });
        step("StartMacroBodyConversion", "StartMacroBodyConversion (to export_view)", () -> {
            Page page = require(macroPage.get(), "no macro page was created");
            String asyncId = stub().startMacroBodyConversion(StartMacroBodyConversionRequest
                    .newBuilder().setContentId(page.getId())
                    .setVersion(page.getVersion().getNumber())
                    .setMacroId(require(macroId.get(), "no macro id was read"))
                    .setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML).build()).getAsyncId();
            BodyConversion done = awaitConversion(asyncId);
            check(done.getBody().getBody().getValue().contains("macro body of " + run),
                    "the converted body is " + done.getBody().getBody().getValue());
            return "task " + done.getStatus() + ", "
                    + done.getBody().getBody().getValue().length() + " characters of export_view";
        });
        BodyConversionInput input = BodyConversionInput.newBuilder()
                .setBody(storage("<p>conversion of <strong>" + run + "</strong></p>"))
                .setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML).setContentIdContext(parent.getId())
                .build();
        step("StartBodyConversion", "StartBodyConversion and GetBodyConversion", () -> {
            String asyncId = stub().startBodyConversion(StartBodyConversionRequest.newBuilder()
                    .setInput(input).build()).getAsyncId();
            BodyConversion done = awaitConversion(asyncId);
            check(done.getBody().getBody().getFormat() == BodyFormat.BODY_FORMAT_EXPORT_XHTML,
                    "the format answered is " + done.getBody().getBody().getFormat());
            check(done.getBody().getBody().getValue().contains(run),
                    "the converted body is " + done.getBody().getBody().getValue());
            return "task " + done.getStatus() + ", "
                    + done.getBody().getBody().getValue().length() + " characters of export_view";
        });
        step("StartBodyConversions", "StartBodyConversions and BatchGetBodyConversions", () -> {
            List<String> asyncIds = stub().startBodyConversions(StartBodyConversionsRequest
                    .newBuilder().addInputs(input)
                    .addInputs(input.toBuilder().setSpaceKeyContext(space.getKey())
                            .clearContentIdContext().setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML))
                    .build()).getAsyncIdsList();
            check(asyncIds.size() == 2, "the start answered " + asyncIds.size() + " task(s)");
            for (String asyncId : asyncIds) {
                awaitConversion(asyncId);
            }
            List<BodyConversion> done = stub().batchGetBodyConversions(
                    BatchGetBodyConversionsRequest.newBuilder().addAllAsyncIds(asyncIds).build())
                    .getConversionsList();
            check(done.size() == 2, "the read answered " + done.size() + " conversion(s)");
            for (BodyConversion conversion : done) {
                check(conversion.getStatus() == BodyConversionStatus.BODY_CONVERSION_STATUS_COMPLETED,
                        "a conversion read back is " + conversion.getStatus());
                check(conversion.getBody().getBody().getValue().contains(run),
                        "a converted body is " + conversion.getBody().getBody().getValue());
            }
            return "2 conversions read back: " + done.stream()
                    .map(conversion -> conversion.getBody().getBody().getFormat().name()).toList();
        });
    }

    /** Waits until a body conversion has completed and answers it. */
    private BodyConversion awaitConversion(String asyncId) throws InterruptedException {
        check(!asyncId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 30; attempt++) {
            BodyConversion conversion = stub().getBodyConversion(GetBodyConversionRequest
                    .newBuilder().setAsyncId(asyncId).build()).getConversion();
            switch (conversion.getStatus()) {
                case BODY_CONVERSION_STATUS_COMPLETED -> {
                    return conversion;
                }
                case BODY_CONVERSION_STATUS_FAILED -> throw new AssertionError("conversion "
                        + asyncId + " failed: " + conversion.getError());
                default -> backend.tape().pause(Duration.ofSeconds(2));
            }
        }
        throw new AssertionError("conversion " + asyncId + " did not complete in a minute");
    }

    /**
     * The caller's watches, relations and user properties on a page of the run, and the
     * publish of a draft through the blueprint routes.
     */
    private void people(Space space, Page parent) {
        String me = parent.getAuthorId();
        String suffix = run.substring(run.length() - 8);
        AtomicReference<String> pageId = new AtomicReference<>();
        step("AddWatcher", "AddWatcher (page)", () -> {
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " watched")
                    .setBody(storage("<p>watches and relations</p>")).build()).getPage();
            trackPage(created.getId());
            pageId.set(created.getId());
            WatchTarget target = WatchTarget.newBuilder().setContentId(created.getId()).build();
            boolean before = watching(target);
            stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(target).build());
            check(watching(target), "the caller does not watch the page after the add");
            List<String> watchers = new ArrayList<>();
            stub().listContentWatches(ListContentWatchesRequest.newBuilder()
                    .setContentId(created.getId()).build())
                    .forEachRemaining(row -> watchers.add(row.getWatch().getWatcher().getAccountId()));
            check(watchers.contains(me), "the page's watches do not name the caller");
            return "watching before: " + before + "; " + watchers.size() + " watch(es) on the page";
        });
        step("RemoveWatcher", "RemoveWatcher (page)", () -> {
            WatchTarget target = WatchTarget.newBuilder()
                    .setContentId(require(pageId.get(), "no page was created")).build();
            stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(target).build());
            check(!watching(target), "the caller still watches the page");
            return "no longer watching";
        });
        String label = "live-watch-" + suffix;
        WatchTarget labelTarget = WatchTarget.newBuilder().setLabelName(label).build();
        boolean labelWatched = step("AddWatcher", "AddWatcher (label)", () -> {
            stub().addLabels(AddLabelsRequest.newBuilder()
                    .setContentId(require(pageId.get(), "no page was created"))
                    .addLabels(LabelInput.newBuilder().setName(label)).build());
            stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(labelTarget).build());
            check(watching(labelTarget), "the caller does not watch the label after the add");
            return "watching label " + label;
        });
        step("RemoveWatcher", "RemoveWatcher (label)", () -> {
            if (!labelWatched) {
                throw new Skip("no label was watched");
            }
            stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(labelTarget).build());
            check(!watching(labelTarget), "the caller still watches the label");
            return "no longer watching";
        });
        WatchTarget spaceTarget = WatchTarget.newBuilder().setSpaceKey(space.getKey()).build();
        AtomicReference<Boolean> spaceWatchedBefore = new AtomicReference<>();
        step("AddWatcher", "AddWatcher (space)", () -> {
            boolean before = watching(spaceTarget);
            if (before) {
                stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(spaceTarget).build());
                check(!watching(spaceTarget), "the caller still watches the space");
            }
            spaceWatchedBefore.set(before);
            cleanups.add(() -> {
                if (Boolean.TRUE.equals(spaceWatchedBefore.get())) {
                    remove("space watch of the caller", () -> stub().addWatcher(
                            AddWatcherRequest.newBuilder().setTarget(spaceTarget).build()));
                }
            });
            stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(spaceTarget).build());
            check(watching(spaceTarget), "the caller does not watch the space after the add");
            List<SpaceWatch> bySpace = new ArrayList<>();
            stub().listSpaceWatches(ListSpaceWatchesRequest.newBuilder()
                    .setSpaceKey(space.getKey()).build())
                    .forEachRemaining(row -> bySpace.add(row.getWatch()));
            check(bySpace.stream().anyMatch(watch -> watch.getWatcher().getAccountId().equals(me)),
                    "the space's watches do not name the caller");
            List<SpaceWatch> byContent = new ArrayList<>();
            stub().listSpaceWatches(ListSpaceWatchesRequest.newBuilder()
                    .setContentId(require(pageId.get(), "no page was created")).build())
                    .forEachRemaining(row -> byContent.add(row.getWatch()));
            check(byContent.stream().anyMatch(watch -> watch.getWatcher().getAccountId().equals(me)),
                    "the watches of the page's space do not name the caller");
            return "watching before: " + before + "; " + bySpace.size() + " watch(es) by space key, "
                    + byContent.size() + " by content id";
        });
        step("RemoveWatcher", "RemoveWatcher (space)", () -> {
            boolean before = require(spaceWatchedBefore.get(), "the space was not watched");
            stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(spaceTarget).build());
            check(!watching(spaceTarget), "the caller still watches the space");
            if (before) {
                stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(spaceTarget).build());
                check(watching(spaceTarget), "the caller's earlier watch was not put back");
            }
            spaceWatchedBefore.set(false);
            return before ? "removed, then put back as it was before the run" : "no longer watching";
        });

        RelationEntity caller = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current").build();
        boolean related = step("CreateRelation", "CreateRelation (favourite, caller to page)", () -> {
            String id = require(pageId.get(), "no page was created");
            RelationEntity target = RelationEntity.newBuilder()
                    .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(id).build();
            Relation made = stub().createRelation(CreateRelationRequest.newBuilder()
                    .setRelationName("favourite").setSource(caller).setTarget(target).build())
                    .getRelation();
            check(made.getName().equals("favourite"), "the relation answered is " + made.getName());
            Relation read = stub().getRelation(GetRelationRequest.newBuilder()
                    .setRelationName("favourite").setSource(caller).setTarget(target)
                    .addExpand(RelationExpansion.RELATION_EXPANSION_RELATION_DATA)
                    .addExpand(RelationExpansion.RELATION_EXPANSION_SOURCE)
                    .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET).build()).getRelation();
            check(read.getTarget().getContent().getId().equals(id),
                    "the target read back is " + read.getTarget().getContent().getId());
            check(read.getSource().getUser().getAccountId().equals(me),
                    "the source read back is not the caller");
            return "read back with its data (created " + (read.getData().hasCreatedAt() ? "at a time"
                    : "with no time") + ")";
        });
        optional("ListRelationTargets", "ListRelationTargets (the caller's favourites)", () -> {
            String id = require(pageId.get(), "no page was created");
            if (!related) {
                throw new Skip("no relation was created");
            }
            check(favourites().contains(id), "the caller's favourites do not hold the page");
            return "the caller's favourites hold the page";
        });
        optional("ListRelationSources", "ListRelationSources (who holds the page as a favourite)",
                () -> {
                    String id = require(pageId.get(), "no page was created");
                    if (!related) {
                        throw new Skip("no relation was created");
                    }
                    List<String> sources = new ArrayList<>();
                    stub().listRelationSources(ListRelationSourcesRequest.newBuilder()
                            .setRelationName("favourite")
                            .setTarget(RelationEntity.newBuilder()
                                    .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT)
                                    .setKey(id))
                            .setSourceType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                            .addExpand(RelationExpansion.RELATION_EXPANSION_SOURCE).build())
                            .forEachRemaining(row -> sources.add(
                                    row.getRelation().getSource().getUser().getAccountId()));
                    check(sources.contains(me),
                            "the page's favourite sources do not name the caller");
                    return "the sources name the caller";
                });
        step("DeleteRelation", "DeleteRelation", () -> {
            if (!related) {
                throw new Skip("no relation was created");
            }
            String id = require(pageId.get(), "no page was created");
            stub().deleteRelation(DeleteRelationRequest.newBuilder().setRelationName("favourite")
                    .setSource(caller).setTarget(RelationEntity.newBuilder()
                            .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(id))
                    .build());
            try {
                stub().getRelation(GetRelationRequest.newBuilder().setRelationName("favourite")
                        .setSource(caller).setTarget(RelationEntity.newBuilder()
                                .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(id))
                        .build());
            } catch (StatusRuntimeException e) {
                check(e.getStatus().getCode() == Status.Code.NOT_FOUND, "the read after the delete "
                        + "answered " + describe(e));
                return "the relation is gone (NOT_FOUND)";
            }
            throw new AssertionError("the relation still reads back after the delete");
        });

        String key = "pipestream-live-" + suffix;
        AtomicReference<Boolean> stored = new AtomicReference<>(false);
        step("CreateUserProperty", "CreateUserProperty", () -> {
            stub().createUserProperty(CreateUserPropertyRequest.newBuilder().setUserId(me)
                    .setKey(key).setValue(userPropertyValue(1)).build());
            stored.set(true);
            cleanups.add(() -> {
                if (stored.get()) {
                    remove("user property " + key, () -> stub().deleteUserProperty(
                            DeleteUserPropertyRequest.newBuilder().setUserId(me).setKey(key).build()));
                }
            });
            UserProperty read = stub().getUserProperty(GetUserPropertyRequest.newBuilder()
                    .setUserId(me).setKey(key).build()).getProperty();
            check(entries(read.getValue()).equals(entries(userPropertyValue(1))),
                    "the value read back is " + read.getValue());
            check(userPropertyKeys(me).contains(key), "the user's property keys do not hold " + key);
            return "read back and listed";
        });
        step("UpdateUserProperty", "UpdateUserProperty", () -> {
            if (!stored.get()) {
                throw new Skip("no user property was created");
            }
            stub().updateUserProperty(UpdateUserPropertyRequest.newBuilder().setUserId(me)
                    .setKey(key).setValue(userPropertyValue(2)).build());
            UserProperty read = stub().getUserProperty(GetUserPropertyRequest.newBuilder()
                    .setUserId(me).setKey(key).build()).getProperty();
            check(entries(read.getValue()).equals(entries(userPropertyValue(2))),
                    "the value read back is " + read.getValue());
            return "new value read back";
        });
        step("DeleteUserProperty", "DeleteUserProperty", () -> {
            if (!stored.get()) {
                throw new Skip("no user property was created");
            }
            stub().deleteUserProperty(DeleteUserPropertyRequest.newBuilder().setUserId(me)
                    .setKey(key).build());
            stored.set(false);
            check(!userPropertyKeys(me).contains(key), "the user's property keys still hold " + key);
            return "the key is no longer listed";
        });

        optional("PublishBlueprintDraft", "PublishBlueprintDraft (shared draft)",
                () -> publishDraft(space, parent, false));
        optional("PublishBlueprintDraft", "PublishBlueprintDraft (legacy draft)",
                () -> publishDraft(space, parent, true));
    }

    private boolean watching(WatchTarget target) {
        return stub().getWatchStatus(GetWatchStatusRequest.newBuilder().setTarget(target).build())
                .getWatching();
    }

    /** The ids of the content the caller holds as a favourite. */
    private List<String> favourites() {
        List<String> ids = new ArrayList<>();
        stub().listRelationTargets(ListRelationTargetsRequest.newBuilder()
                .setRelationName("favourite")
                .setSource(RelationEntity.newBuilder()
                        .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current"))
                .setTargetType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT)
                .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET).build())
                .forEachRemaining(row -> ids.add(row.getRelation().getTarget().getContent().getId()));
        return ids;
    }

    private List<String> userPropertyKeys(String userId) {
        List<String> keys = new ArrayList<>();
        stub().listUserPropertyKeys(ListUserPropertyKeysRequest.newBuilder().setUserId(userId)
                .build()).forEachRemaining(row -> keys.add(row.getKey()));
        return keys;
    }

    private PropertyValue userPropertyValue(int step) {
        return PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(PropertyEntry.newBuilder().setKey("run")
                        .setValue(PropertyValue.newBuilder().setStringValue(run)))
                .addEntries(PropertyEntry.newBuilder().setKey("step")
                        .setValue(PropertyValue.newBuilder().setIntegerValue(step)))).build();
    }

    private static Map<String, PropertyValue> entries(PropertyValue object) {
        Map<String, PropertyValue> entries = new TreeMap<>();
        object.getObjectValue().getEntriesList().forEach(entry ->
                entries.put(entry.getKey(), entry.getValue()));
        return entries;
    }

    /** Publishes a draft page of the run through a blueprint route and reads it back. */
    private String publishDraft(Space space, Page parent, boolean legacy) {
        String title = run + (legacy ? " legacy draft" : " shared draft");
        Page draft = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setParentId(parent.getId()).setStatus(ContentStatus.CONTENT_STATUS_DRAFT)
                .setTitle(title).setBody(storage("<p>a draft to publish</p>")).build()).getPage();
        trackPage(draft.getId());
        Page published = stub().publishBlueprintDraft(PublishBlueprintDraftRequest.newBuilder()
                .setDraftId(draft.getId()).setTitle(title + ", published")
                .setSpaceKey(space.getKey()).setParentId(parent.getId()).setLegacyDraft(legacy)
                .build()).getPage();
        check(published.getStatus() == ContentStatus.CONTENT_STATUS_CURRENT,
                "the page answered is " + published.getStatus());
        Page read = stub().getPage(GetPageRequest.newBuilder().setId(published.getId()).build())
                .getPage();
        check(read.getStatus() == ContentStatus.CONTENT_STATUS_CURRENT,
                "the page read back is " + read.getStatus());
        check(read.getTitle().equals(title + ", published"), "the title read back is "
                + read.getTitle());
        return "draft " + draft.getId() + " published as page " + published.getId();
    }

    private void tenantLevel(Space space, boolean admin) {
        if (!admin) {
            skipAll("tenant-level, not run", "CreateSpace", "UpdateSpace", "UpdateSpaceSettings",
                    "AddSpaceLabels", "RemoveSpaceLabel", "RemoveSpacePermission", "AddSpacePermission",
                    "SetSpaceCustomContentPermissions", "CreateContentTemplate",
                    "UpdateContentTemplate", "DeleteContentTemplate", "SetSpaceTheme",
                    "ResetSpaceTheme", "UpdateCustomLookAndFeel", "SelectLookAndFeel",
                    "ResetCustomLookAndFeel", "DeleteSpace", "CreateSpaceRole",
                    "UpdateSpaceRole", "DeleteSpaceRole", "SetSpaceRoleAssignments", "InviteByEmail",
                    "EnableAdminKey", "DisableAdminKey", "GenerateSpacePermissionTransitionCombinations",
                    "BulkAssignSpaceRoles", "BulkRemoveSpaceAccess");
            return;
        }
        AtomicReference<Space> ownSpace = new AtomicReference<>();
        step("CreateSpace", "CreateSpace", () -> {
            String key = "LW" + run.substring(run.length() - 8).toUpperCase(Locale.ROOT);
            Space created = stub().createSpace(CreateSpaceRequest.newBuilder().setName(run)
                    .setKey(key).setDescription("Created by the live write run " + run).build())
                    .getSpace();
            ownSpace.set(created);
            cleanups.add(() -> {
                if (ownSpace.get() != null) {
                    remove("space " + created.getKey(), () -> stub().deleteSpace(
                            DeleteSpaceRequest.newBuilder().setKey(created.getKey()).build()));
                }
            });
            Space read = stub().getSpace(GetSpaceRequest.newBuilder().setId(created.getId()).build())
                    .getSpace();
            check(read.getKey().equals(key), "the key read back is " + read.getKey());
            return "space " + created.getKey();
        });
        ownSpaceSettings(ownSpace);
        ownSpacePermissions(ownSpace);
        ownSpaceTemplates(ownSpace);
        ownSpaceLookAndFeel(ownSpace);
        ownSpaceTransitions(ownSpace);
        step("DeleteSpace", "DeleteSpace", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String task = stub().deleteSpace(DeleteSpaceRequest.newBuilder()
                    .setKey(created.getKey()).build()).getTaskId();
            check(!task.isEmpty(), "no task id was answered");
            ownSpace.set(null);
            awaitTask(task);
            for (int attempt = 0; attempt < 30; attempt++) {
                try {
                    stub().getSpace(GetSpaceRequest.newBuilder().setId(created.getId()).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                        return "task " + task + "; the space is gone";
                    }
                    throw e;
                }
                backend.tape().pause(Duration.ofSeconds(2));
            }
            leftBehind.add("space " + created.getKey() + ": still there a minute after task " + task);
            throw new AssertionError("the space is still there a minute after the delete");
        });
        // Confluence refuses a role name as long as the run's own name.
        String roleName = "lw-" + run.substring(run.length() - 8);
        AtomicReference<SpaceRole> role = new AtomicReference<>();
        step("CreateSpaceRole", "CreateSpaceRole", () -> {
            List<String> permissions = new ArrayList<>();
            Iterator<ListSpacePermissionsResponse> available = stub().listSpacePermissions(
                    ListSpacePermissionsRequest.getDefaultInstance());
            if (available.hasNext()) {
                permissions.add(available.next().getPermission().getId());
            }
            SpaceRole created = stub().createSpaceRole(CreateSpaceRoleRequest.newBuilder()
                    .setName(roleName).setDescription("live write run")
                    .addAllSpacePermissions(permissions).build()).getRole();
            role.set(created);
            cleanups.add(() -> {
                if (role.get() != null) {
                    remove("space role " + created.getId(), () -> stub().deleteSpaceRole(
                            DeleteSpaceRoleRequest.newBuilder().setId(created.getId()).build()));
                }
            });
            SpaceRole read = stub().getSpaceRole(GetSpaceRoleRequest.newBuilder()
                    .setId(created.getId()).build()).getRole();
            check(read.getName().equals(roleName), "the name read back is " + read.getName());
            return "role " + created.getId();
        });
        step("UpdateSpaceRole", "UpdateSpaceRole", () -> {
            SpaceRole created = require(role.get(), "no space role was created");
            UpdateSpaceRoleResponse updated = stub().updateSpaceRole(UpdateSpaceRoleRequest.newBuilder()
                    .setId(created.getId()).setName(roleName).setDescription("live write run, edited")
                    .addAllSpacePermissions(created.getSpacePermissionsList()).build());
            return "task " + updated.getTaskId();
        });
        step("SetSpaceRoleAssignments", "SetSpaceRoleAssignments (re-sets one existing assignment)", () -> {
            Iterator<ListSpaceRoleAssignmentsResponse> existing = stub().listSpaceRoleAssignments(
                    ListSpaceRoleAssignmentsRequest.newBuilder().setSpaceId(space.getId()).build());
            if (!existing.hasNext()) {
                throw new Skip("the space has no role assignment to re-set");
            }
            SpaceRoleAssignment assignment = existing.next().getAssignment();
            SetSpaceRoleAssignmentsResponse response = stub().setSpaceRoleAssignments(
                    SetSpaceRoleAssignmentsRequest.newBuilder().setSpaceId(space.getId())
                            .addAssignments(assignment).build());
            return response.getAssignmentsCount() + " assignment(s) answered";
        });
        step("DeleteSpaceRole", "DeleteSpaceRole", () -> {
            SpaceRole created = require(role.get(), "no space role was created");
            String task = stub().deleteSpaceRole(DeleteSpaceRoleRequest.newBuilder()
                    .setId(created.getId()).build()).getTaskId();
            role.set(null);
            String state = awaitTask(task);
            Iterator<ListSpaceRolesResponse> roles = stub().listSpaceRoles(
                    ListSpaceRolesRequest.getDefaultInstance());
            while (roles.hasNext()) {
                if (roles.next().getRole().getId().equals(created.getId())) {
                    leftBehind.add("space role " + created.getId() + ": still listed after task " + task);
                    throw new AssertionError("the role is still listed after " + state);
                }
            }
            return state + "; the role is no longer listed";
        });
        step("InviteByEmail", "InviteByEmail", () -> {
            String invitee = backend.inviteEmail();
            if (invitee == null) {
                throw new Skip("no address to invite (set CONFLUENCE_LIVE_WRITE_INVITE_EMAIL)");
            }
            stub().inviteByEmail(InviteByEmailRequest.newBuilder().addEmails(invitee).build());
            return "one address invited";
        });
        boolean enabled = step("EnableAdminKey", "EnableAdminKey", () -> {
            stub().enableAdminKey(EnableAdminKeyRequest.newBuilder().setDurationInMinutes(1).build());
            cleanups.add(() -> remove("admin key", () -> stub().disableAdminKey(
                    DisableAdminKeyRequest.getDefaultInstance())));
            stub().getAdminKey(GetAdminKeyRequest.getDefaultInstance());
            return "admin key read back";
        });
        step("DisableAdminKey", "DisableAdminKey", () -> {
            if (!enabled) {
                throw new Skip("no admin key was enabled");
            }
            stub().disableAdminKey(DisableAdminKeyRequest.getDefaultInstance());
            expectNotFound(() -> stub().getAdminKey(GetAdminKeyRequest.getDefaultInstance()));
            return "admin key gone";
        });
    }

    // ======================================================================
    // CLEAN-UP
    // ======================================================================

    /** Registers a page to be trashed and purged at the end. */
    private void trackPage(String id) {
        cleanups.add(() -> purge("page " + id,
                () -> stub().deletePage(DeletePageRequest.newBuilder().setId(id).build()),
                () -> stub().deletePage(DeletePageRequest.newBuilder().setId(id).setPurge(true).build())));
    }

    /** Sets, reads, lists, replaces and deletes one app property of the Forge app. */
    private void appProperties() {
        String key = run + "-app";
        AtomicBoolean stored =
                new AtomicBoolean();
        cleanups.add(() -> {
            if (stored.get()) {
                try {
                    stub().deleteAppProperty(DeleteAppPropertyRequest.newBuilder().setKey(key).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                        leftBehind.add("app property " + key + ": " + describe(e));
                    }
                }
            }
        });
        step("SetAppProperty", "SetAppProperty (create)", () -> {
            SetAppPropertyResponse set = stub().setAppProperty(SetAppPropertyRequest.newBuilder()
                    .setKey(key).setValue(plainValue("one")).build());
            stored.set(true);
            check(set.getCreated(), "the property was not reported as created");
            return "created";
        });
        step("GetAppProperty", "GetAppProperty", () -> {
            AppProperty read = stub().getAppProperty(GetAppPropertyRequest.newBuilder()
                    .setKey(key).build()).getProperty();
            check(read.getCustomKey().equals(key), "the key read back differs: " + read.getCustomKey());
            check(read.getValue().equals(plainValue("one")), "the value read back differs: " + read.getValue());
            return "value identical";
        });
        step("ListAppProperties", "ListAppProperties", () -> {
            List<AppProperty> listed = new ArrayList<>();
            stub().listAppProperties(ListAppPropertiesRequest.getDefaultInstance())
                    .forEachRemaining(response -> listed.add(response.getProperty()));
            check(listed.stream().anyMatch(property -> property.getCustomKey().equals(key)
                    && property.getValue().equals(plainValue("one"))),
                    "the property is not listed with its value");
            return "listed among " + listed.size();
        });
        step("SetAppProperty", "SetAppProperty (replace)", () -> {
            SetAppPropertyResponse set = stub().setAppProperty(SetAppPropertyRequest.newBuilder()
                    .setKey(key).setValue(plainValue("two")).build());
            check(!set.getCreated(), "the replaced property was reported as created");
            AppProperty read = stub().getAppProperty(GetAppPropertyRequest.newBuilder()
                    .setKey(key).build()).getProperty();
            check(read.getValue().equals(plainValue("two")), "the value read back differs: " + read.getValue());
            return "replaced; value identical";
        });
        step("SetAppProperty", "SetAppProperty (exact decimal is INVALID_ARGUMENT)", () -> {
            expectCode(Status.Code.INVALID_ARGUMENT, () -> stub().setAppProperty(
                    SetAppPropertyRequest.newBuilder().setKey(key + "-decimal")
                            .setValue(PropertyValue.newBuilder()
                                    .setDecimalValue("1.00000000000000000001")).build()));
            return "INVALID_ARGUMENT, nothing sent";
        });
        step("DeleteAppProperty", "DeleteAppProperty", () -> {
            stub().deleteAppProperty(DeleteAppPropertyRequest.newBuilder().setKey(key).build());
            stored.set(false);
            return "deleted";
        });
        step("GetAppProperty", "GetAppProperty (deleted is NOT_FOUND)", () -> {
            expectCode(Status.Code.NOT_FOUND, () -> stub().getAppProperty(
                    GetAppPropertyRequest.newBuilder().setKey(key).build()));
            return "NOT_FOUND";
        });
        step("DeleteAppProperty", "DeleteAppProperty (missing is NOT_FOUND)", () -> {
            expectCode(Status.Code.NOT_FOUND, () -> stub().deleteAppProperty(
                    DeleteAppPropertyRequest.newBuilder().setKey(key).build()));
            return "NOT_FOUND";
        });
    }

    /**
     * Deletes what the run created, then adds a row for every rpc that has
     * none, except those {@link ChangeScenarios} runs.
     */
    private void cleanUp() {
        for (int i = cleanups.size() - 1; i >= 0; i--) {
            try {
                cleanups.get(i).run();
            } catch (RuntimeException e) {
                leftBehind.add("a clean-up step failed: " + scrub(String.valueOf(e.getMessage())));
            }
        }
        if (!inTrash.isEmpty()) {
            goneOrInTrash.stream().filter(inTrash::add).forEach(what -> leftBehind.add(what
                    + " (in the trash if a step trashed it: this account's purges are refused)"));
        }
        if (appProperties) {
            return;
        }
        Set<String> seen = new LinkedHashSet<>();
        rows.forEach(row -> seen.add(row.rpc()));
        for (String rpc : ConfluenceWriteRoutes.writeSuite()) {
            if (!seen.contains(rpc)) {
                rows.add(parent == null
                        ? new Row(rpc, rpc, "SKIPPED", "the parent page could not be created")
                        : new Row(rpc, rpc, "FAIL", "not exercised by this test"));
            }
        }
    }

    /**
     * Trashes and purges. Confluence answers a refused purge with NOT_FOUND, so a NOT_FOUND to
     * the purge of what was just trashed is a refusal, and a NOT_FOUND to both is decided at the
     * end of the clean-up: gone, unless the run saw a purge refused.
     */
    private void purge(String what, Runnable trash, Runnable purge) {
        boolean trashed = true;
        try {
            trash.run();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                leftBehind.add(what + " (not trashed): " + describe(e));
                return;
            }
            trashed = false;
        }
        try {
            purge.run();
        } catch (StatusRuntimeException e) {
            if (trashed || e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                leftInTrash(what, e);
            } else {
                goneOrInTrash.add(what);
            }
        }
    }

    /** Reads the status of a page a step has just trashed; a refused read fails the step by name. */
    private ContentStatus trashedStatus(String pageId) {
        try {
            return stub().getPage(GetPageRequest.newBuilder().setId(pageId)
                    .addStatuses(ContentStatus.CONTENT_STATUS_TRASHED).build()).getPage().getStatus();
        } catch (StatusRuntimeException e) {
            throw new AssertionError("trashed, but the read of the trashed page answered " + describe(e), e);
        }
    }

    /** Purges what a step has just trashed; a refusal fails the step and lists the item. */
    private void purgeTrashed(String what, Runnable purge) {
        try {
            purge.run();
        } catch (StatusRuntimeException e) {
            leftInTrash(what, e);
            throw new AssertionError("trashed, but the purge answered " + describe(e), e);
        }
    }

    /** Lists an item whose purge was refused, once. */
    private void leftInTrash(String what, StatusRuntimeException e) {
        if (inTrash.add(what)) {
            leftBehind.add(what + " (in the trash, not purged): " + describe(e));
        }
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

    /**
     * Refreshes the site's space permission combinations (a site on space
     * roles answers NOT_FOUND, a SKIPPED row), then assigns a role
     * for the first combination and removes its access, both in the run's own
     * space alone; each waits for its transition task.
     */
    private void ownSpaceTransitions(AtomicReference<Space> ownSpace) {
        optional("GenerateSpacePermissionTransitionCombinations", "GenerateSpacePermissionTransitionCombinations",
                () -> awaitTransition(stub().generateSpacePermissionTransitionCombinations(
                        GenerateSpacePermissionTransitionCombinationsRequest.getDefaultInstance()).getTask()
                        .getTaskId()));
        AtomicReference<BulkTransitionCombinationEntry> combination = new AtomicReference<>();
        step("BulkAssignSpaceRoles", "BulkAssignSpaceRoles (the run's own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            Iterator<ListSpacePermissionTransitionCombinationsResponse> listed = stub()
                    .listSpacePermissionTransitionCombinations(
                            ListSpacePermissionTransitionCombinationsRequest.getDefaultInstance());
            if (!listed.hasNext()) {
                throw new Skip("the site lists no permission combination that no role covers");
            }
            BulkTransitionCombinationEntry entry = listed.next().getCombination();
            listed.forEachRemaining(rest -> { });
            combination.set(entry);
            Iterator<ListSpaceRolesResponse> roles = stub().listSpaceRoles(ListSpaceRolesRequest.getDefaultInstance());
            String role = roles.hasNext() ? roles.next().getRole().getId() : "";
            roles.forEachRemaining(rest -> { });
            if (role.isEmpty()) {
                throw new Skip("the site lists no space role");
            }
            BulkTransitionRoleAssignment.Builder assignment = BulkTransitionRoleAssignment.newBuilder()
                    .setPermissionCombinationId(entry.getCombinationId());
            entry.getTypedPrincipalTypesList().stream()
                    .filter(type -> type != BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_UNSPECIFIED)
                    .forEach(type -> assignment.addPrincipalTypeAssignments(BulkTransitionPrincipalTypeAssignment
                            .newBuilder().setPrincipalType(type).setRoleId(role)));
            if (assignment.getPrincipalTypeAssignmentsCount() == 0) {
                throw new Skip("the combination names no principal type");
            }
            return awaitTransition(stub().bulkAssignSpaceRoles(BulkAssignSpaceRolesRequest.newBuilder()
                    .addAssignments(assignment).setSpaceSelection(only(created)).build()).getTask().getTaskId());
        });
        step("BulkRemoveSpaceAccess", "BulkRemoveSpaceAccess (the run's own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            BulkTransitionCombinationEntry entry = combination.get();
            if (entry == null) {
                throw new Skip("no permission combination was listed for the role assignment");
            }
            return awaitTransition(stub().bulkRemoveSpaceAccess(BulkRemoveSpaceAccessRequest.newBuilder()
                    .addPermissionCombinationIds(entry.getCombinationId()).setSpaceSelection(only(created))
                    .build()).getTask().getTaskId());
        });
    }

    /** The selection of one space. */
    private static BulkTransitionSpaceSelection only(Space space) {
        return BulkTransitionSpaceSelection.newBuilder()
                .setSpaceType(BulkTransitionSpaceType.BULK_TRANSITION_SPACE_TYPE_SPECIFIC)
                .addSelectedSpaces(BulkTransitionSpaceTarget.newBuilder().setId(space.getId())).build();
    }

    /** Reads a space permission transition task until it has completed. */
    private String awaitTransition(String taskId) throws InterruptedException {
        check(!taskId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 60; attempt++) {
            BulkTransitionTaskStatusResponse task = stub().getSpacePermissionTransitionTask(
                    GetSpacePermissionTransitionTaskRequest.newBuilder().setTaskId(taskId).build()).getTask();
            switch (task.getStatus()) {
                case BULK_TRANSITION_TASK_STATUS_COMPLETED -> {
                    return "task " + taskId + " completed";
                }
                case BULK_TRANSITION_TASK_STATUS_FAILED -> throw new AssertionError("task " + taskId
                        + " failed: " + task.getErrorMessage());
                default -> backend.tape().pause(Duration.ofSeconds(2));
            }
        }
        throw new AssertionError("task " + taskId + " did not complete in two minutes");
    }

    /** Waits until a long-running task has ended well; answers a line describing it. */
    private String awaitTask(String taskId) throws InterruptedException {
        check(!taskId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 60; attempt++) {
            LongRunningTask task = stub().getLongRunningTask(GetLongRunningTaskRequest.newBuilder()
                    .setTaskId(taskId).build()).getTask();
            if (task.getFinished()) {
                check(task.getSuccessful(), "task " + taskId + " ended with errors " + task.getErrorsList());
                return "task " + taskId + " finished";
            }
            backend.tape().pause(Duration.ofSeconds(2));
        }
        throw new AssertionError("task " + taskId + " did not finish in two minutes");
    }

    private void remove(String what, Runnable delete) {
        try {
            delete.run();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                leftBehind.add(what + ": " + describe(e));
            }
        }
    }

    // ======================================================================
    // STEPS AND ROWS
    // ======================================================================

    /** Runs one step; any failure is a FAIL row. */
    private boolean step(String rpc, String label, Step body) {
        return run(rpc, label, body, false);
    }

    /** Runs one step of a feature the tenant may not offer; a gRPC error is a SKIPPED row. */
    private boolean optional(String rpc, String label, Step body) {
        return run(rpc, label, body, true);
    }

    private boolean run(String rpc, String label, Step body, boolean tenantMayReject) {
        try {
            rows.add(new Row(rpc, label, "PASS", scrub(body.run())));
            return true;
        } catch (Skip e) {
            rows.add(new Row(rpc, label, "SKIPPED", scrub(e.getMessage())));
        } catch (StatusRuntimeException e) {
            Status.Code code = e.getStatus().getCode();
            boolean rejected = tenantMayReject && code != Status.Code.INTERNAL
                    && code != Status.Code.UNKNOWN;
            rows.add(new Row(rpc, label, rejected ? "SKIPPED" : "FAIL",
                    (rejected ? "the tenant rejected it: " : "") + describe(e)));
        } catch (Throwable t) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            rows.add(new Row(rpc, label, "FAIL", scrub(t.getClass().getSimpleName() + ": "
                    + t.getMessage())));
        }
        return false;
    }

    /** The audit log writes: the retention period set to what it is, and one record of the run. */
    private void auditLog(Page parent, boolean admin) {
        if (!admin) {
            skipAll("tenant-level, not run", "SetAuditRetentionPeriod", "CreateAuditRecord");
            return;
        }
        step("SetAuditRetentionPeriod", "SetAuditRetentionPeriod (to its current value)", () -> {
            AuditRetentionPeriod current = stub().getAuditRetentionPeriod(
                    GetAuditRetentionPeriodRequest.getDefaultInstance()).getPeriod();
            AuditRetentionPeriod answered = stub().setAuditRetentionPeriod(
                    SetAuditRetentionPeriodRequest.newBuilder().setPeriod(current).build())
                    .getPeriod();
            check(answered.equals(current), "the period answered is " + describe(answered));
            AuditRetentionPeriod read = stub().getAuditRetentionPeriod(
                    GetAuditRetentionPeriodRequest.getDefaultInstance()).getPeriod();
            check(read.equals(current), "the period read back is " + describe(read));
            return "the period stays " + describe(current);
        });
        step("CreateAuditRecord", "CreateAuditRecord", () -> {
            String summary = "Audit record of " + run;
            Instant before = Instant.now().minusSeconds(120);
            // The caller's own name: a recording replaces a display name, also in the request.
            String author = stub().batchGetUsers(BatchGetUsersRequest.newBuilder()
                    .addAccountIds(parent.getAuthorId()).build()).getUsers(0).getDisplayName();
            AuditRecord made = stub().createAuditRecord(CreateAuditRecordRequest.newBuilder()
                    .setAuthorDisplayName(author).setRemoteAddress("203.0.113.7")
                    .setSummary(summary)
                    .setDescription("Created by a live test of the Confluence connector.")
                    .setCategory("Connector live test")
                    .setAffectedObject(AuditAffectedObject.newBuilder().setName(run)
                            .setObjectType("Page"))
                    .addChangedValues(AuditChangedValue.newBuilder().setName("Status")
                            .setOldValue("draft").setNewValue("current"))
                    .addAssociatedObjects(AuditAffectedObject.newBuilder().setName(backend.spaceKey())
                            .setObjectType("Space")).build()).getRecord();
            check(made.getSummary().equals(summary), "the summary answered is " + made.getSummary());
            check(made.getCategory().equals("Connector live test"),
                    "the category answered is " + made.getCategory());
            String answered = "answered with category \"" + made.getCategory() + "\", "
                    + made.getChangedValuesCount() + " changed value(s), "
                    + made.getAssociatedObjectsCount() + " associated object(s), author "
                    + (made.hasAuthor() ? "set" : "unset") + ", created_at "
                    + (made.hasCreatedAt() ? "set" : "unset");
            if (!backend.tape().live()) {
                return answered;
            }
            // Not recorded: the log holds the names and addresses of everyone who acted on the site.
            backend.tape().mute(true);
            try {
                for (int attempt = 0; attempt < 15; attempt++) {
                    Iterator<ListAuditRecordsResponse> records = stub().listAuditRecords(
                            ListAuditRecordsRequest.newBuilder()
                                    .setStartDate(Timestamp.newBuilder()
                                            .setSeconds(before.getEpochSecond()))
                                    .setMaxResults(2000).build());
                    while (records.hasNext()) {
                        if (records.next().getRecord().getSummary().equals(summary)) {
                            return answered + "; found in the audit log";
                        }
                    }
                    backend.tape().pause(Duration.ofSeconds(2));
                }
            } finally {
                backend.tape().mute(false);
            }
            throw new AssertionError("the record is not in the audit log 30 seconds after the create");
        });
    }

    private static String describe(AuditRetentionPeriod period) {
        return period.getNumber() + " " + period.getUnits().name().substring("AUDIT_TIME_UNIT_".length());
    }

    private void skipAll(String reason, String... rpcs) {
        for (String rpc : rpcs) {
            rows.add(new Row(rpc, rpc, "SKIPPED", reason));
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static <T> T require(T value, String reason) {
        if (value == null) {
            throw new Skip(reason);
        }
        return value;
    }

    private static void expectCode(Status.Code code, Runnable call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            check(e.getStatus().getCode() == code, "answered " + e.getStatus().getCode()
                    + ": " + e.getStatus().getDescription());
            return;
        }
        throw new AssertionError("the call succeeded");
    }

    private static void expectNotFound(Runnable read) {
        try {
            read.run();
        } catch (StatusRuntimeException e) {
            check(e.getStatus().getCode() == Status.Code.NOT_FOUND,
                    "the read after the delete answered " + e.getStatus().getCode());
            return;
        }
        throw new AssertionError("still readable after the delete");
    }

    private String describe(StatusRuntimeException e) {
        String description = String.valueOf(e.getStatus().getDescription()).replace('\n', ' ');
        return scrub(e.getStatus().getCode() + ": "
                + (description.length() > 300 ? description.substring(0, 300) + "..." : description));
    }

    private String scrub(String text) {
        String out = text == null ? "" : text;
        for (String secret : backend.secrets()) {
            out = out.replace(secret, "***");
        }
        return out;
    }

    /** The run as a Markdown report, one table row per step. */
    String report(String host, Instant started) {
        StringBuilder md = new StringBuilder("# Confluence live write run\n\n");
        md.append("- Site: ").append(host).append(", space ").append(backend.spaceKey()).append('\n');
        md.append("- Parent page: ").append(run).append('\n');
        md.append("- Run: ").append(started).append(" (")
                .append(Duration.between(started, Instant.now()).toSeconds()).append(" s)\n");
        Map<String, Integer> outcomes = new TreeMap<>();
        rows.forEach(row -> outcomes.merge(row.outcome(), 1, Integer::sum));
        md.append("- Rows: ").append(rows.size()).append(", outcomes ").append(outcomes).append("\n\n");
        md.append("| rpc | step | outcome | detail |\n|---|---|---|---|\n");
        rows.stream().sorted(Comparator.comparing(Row::rpc)).forEach(row ->
                md.append("| ").append(row.rpc()).append(" | ").append(cell(row.label())).append(" | ")
                        .append(row.outcome().equals("FAIL") ? "**FAIL**" : row.outcome())
                        .append(" | ").append(cell(row.detail())).append(" |\n"));
        md.append("\n## Left behind\n\n");
        if (leftBehind.isEmpty()) {
            md.append("Nothing: everything the run created was deleted and purged.\n");
        } else {
            leftBehind.forEach(line -> md.append("- ").append(cell(scrub(line))).append('\n'));
        }
        return md.toString();
    }

    private static String cell(String text) {
        return text.replace("|", "\\|").replace('\n', ' ');
    }

    // ======================================================================
    // CALLS
    // ======================================================================

    /** A name-based UUID that is the same in every run with the same run name. */
    private String localId() {
        return UUID.nameUUIDFromBytes((run + "/local-id/" + ++localIds)
                .getBytes(StandardCharsets.UTF_8)).toString();
    }

    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub() {
        return ConfluenceServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(CALL_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    private static ContentRef ref(ContentType type, String id) {
        return ContentRef.newBuilder().setType(type).setId(id).build();
    }

    private static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }

    private static AdfNode text(String text) {
        return AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText(text).build();
    }

    private static PropertyEntry entry(String key, PropertyValue.Builder value) {
        return PropertyEntry.newBuilder().setKey(key).setValue(value).build();
    }

    /** An object holding a string, integer, double, bool, null, list and nested object. */
    private static PropertyValue plainValue(String marker) {
        return PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(entry("string", PropertyValue.newBuilder().setStringValue(marker)))
                .addEntries(entry("integer", PropertyValue.newBuilder().setIntegerValue(42)))
                .addEntries(entry("double", PropertyValue.newBuilder().setDoubleValue(2.5)))
                .addEntries(entry("bool", PropertyValue.newBuilder().setBoolValue(true)))
                .addEntries(entry("null", PropertyValue.newBuilder()
                        .setNullValue(PropertyNull.getDefaultInstance())))
                .addEntries(entry("list", PropertyValue.newBuilder().setListValue(
                        PropertyList.newBuilder()
                                .addValues(PropertyValue.newBuilder().setStringValue("a"))
                                .addValues(PropertyValue.newBuilder().setIntegerValue(1)))))
                .addEntries(entry("object", PropertyValue.newBuilder().setObjectValue(
                        PropertyObject.newBuilder().addEntries(
                                entry("nested", PropertyValue.newBuilder().setBoolValue(false)))))))
                .build();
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

    private List<String> permissionHolders(ContentRef ref) {
        List<String> holders = new ArrayList<>();
        stub().listContentPermissions(ListContentPermissionsRequest.newBuilder().setContent(ref).build())
                .forEachRemaining(row -> holders.add(row.getPermission().getPrincipal().getPrincipalId()));
        return holders;
    }

    private byte[] download(String attachmentId) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        stub().downloadAttachment(DownloadAttachmentRequest.newBuilder().setId(attachmentId).build())
                .forEachRemaining(part -> bytes.writeBytes(part.getData().toByteArray()));
        return bytes.toByteArray();
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private Attachment upload(String contentId, String fileName, String mediaType, byte[] bytes,
            boolean replace) throws Exception {
        return upload(contentId, fileName, mediaType, bytes, replace, "");
    }

    /** Uploads {@code bytes}; a non-empty {@code attachmentId} names the attachment to add a version to. */
    private Attachment upload(String contentId, String fileName, String mediaType, byte[] bytes,
            boolean replace, String attachmentId) throws Exception {
        List<UploadAttachmentResponse> events = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<UploadAttachmentRequest> frames = ConfluenceServiceGrpc.newStub(channel)
                .uploadAttachment(collector(events, failure, done));
        frames.onNext(UploadAttachmentRequest.newBuilder().setHeader(UploadAttachmentHeader.newBuilder()
                .setContentId(contentId).setFileName(fileName).setMediaType(mediaType)
                .setComment("live write run").setMinorEdit(true).setReplaceExisting(replace)
                .setAttachmentId(attachmentId)).build());
        for (int from = 0; from < bytes.length; from += UPLOAD_CHUNK_BYTES) {
            frames.onNext(UploadAttachmentRequest.newBuilder().setChunk(ByteString.copyFrom(bytes, from,
                    Math.min(UPLOAD_CHUNK_BYTES, bytes.length - from))).build());
        }
        frames.onNext(UploadAttachmentRequest.newBuilder()
                .setEnd(UploadAttachmentEnd.getDefaultInstance()).build());
        frames.onCompleted();
        check(done.await(10, TimeUnit.MINUTES), "the upload did not finish in time");
        if (failure.get() != null) {
            throw Status.fromThrowable(failure.get()).asRuntimeException();
        }
        synchronized (events) {
            UploadAttachmentResponse last = events.getLast();
            check(last.hasAttachment(), "the upload did not end with the attachment");
            long acknowledged = events.size() < 2 ? 0
                    : events.get(events.size() - 2).getProgress().getBytesReceived();
            check(acknowledged == bytes.length, "progress acknowledged " + acknowledged + " of "
                    + bytes.length + " bytes");
            return last.getAttachment();
        }
    }

    /** Streams {@code size} bytes as an attachment and expects the upload to fail as too large. */
    private String refusedAsTooLarge(String contentId, String fileName, long size) throws Exception {
        List<UploadAttachmentResponse> events = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<UploadAttachmentRequest> frames = ConfluenceServiceGrpc.newStub(channel)
                .uploadAttachment(collector(events, failure, done));
        frames.onNext(UploadAttachmentRequest.newBuilder().setHeader(UploadAttachmentHeader.newBuilder()
                .setContentId(contentId).setFileName(fileName).setMediaType("application/octet-stream")
                .setComment("live write run").setMinorEdit(true)).build());
        byte[] chunk = new byte[UPLOAD_CHUNK_BYTES];
        Random random = new Random(7);
        long sent = 0;
        int frame = 0;
        while (sent < size && done.getCount() > 0) {
            int length = (int) Math.min(chunk.length, size - sent);
            random.nextBytes(chunk);
            frames.onNext(UploadAttachmentRequest.newBuilder()
                    .setChunk(ByteString.copyFrom(chunk, 0, length)).build());
            sent += length;
            frame++;
            // Stay a few frames ahead of what the service has taken, no more.
            long waitUntil = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
            while (done.getCount() > 0 && System.nanoTime() < waitUntil) {
                synchronized (events) {
                    if (events.size() >= frame - 8) {
                        break;
                    }
                }
                Thread.sleep(5);
            }
        }
        if (done.getCount() > 0) {
            frames.onNext(UploadAttachmentRequest.newBuilder()
                    .setEnd(UploadAttachmentEnd.getDefaultInstance()).build());
            frames.onCompleted();
        }
        check(done.await(10, TimeUnit.MINUTES), "the upload did not finish in time");
        check(failure.get() != null, "the site stored an upload of " + size
                + " bytes; its limit is higher than that");
        Status status = Status.fromThrowable(failure.get());
        check(status.getCode() == Status.Code.INTERNAL && String.valueOf(status.getDescription())
                        .contains(ConfluenceConnectorConfig.ENV_MAX_ATTACHMENT_BYTES),
                "expected the size-limit error, got " + status.getCode() + " " + status.getDescription());
        return "refused after " + sent + " of " + size + " bytes: " + status.getCode();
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

    private static <T> StreamObserver<T> collector(List<T> into, AtomicReference<Throwable> failure,
            CountDownLatch done) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                synchronized (into) {
                    into.add(value);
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
        };
    }
}
