package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddContentPermissionsRequest;
import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.AddSpaceLabelsRequest;
import ai.pipestream.confluence.v1.AddWatcherRequest;
import ai.pipestream.confluence.v1.ArchivePagesRequest;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BulkAssignSpaceRolesRequest;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessRequest;
import ai.pipestream.confluence.v1.BulkTransitionCombinationEntry;
import ai.pipestream.confluence.v1.BulkTransitionPrincipalType;
import ai.pipestream.confluence.v1.BulkTransitionPrincipalTypeAssignment;
import ai.pipestream.confluence.v1.BulkTransitionRoleAssignment;
import ai.pipestream.confluence.v1.BulkTransitionSpaceSelection;
import ai.pipestream.confluence.v1.BulkTransitionSpaceTarget;
import ai.pipestream.confluence.v1.BulkTransitionSpaceType;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentPermissionGrant;
import ai.pipestream.confluence.v1.ContentPermissionOperation;
import ai.pipestream.confluence.v1.ContentPermissionPrincipal;
import ai.pipestream.confluence.v1.ContentPermissionPrincipalType;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentRestrictionState;
import ai.pipestream.confluence.v1.ContentStateInput;
import ai.pipestream.confluence.v1.ContentStateTarget;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.CopyPageDestination;
import ai.pipestream.confluence.v1.CopyPageHierarchyRequest;
import ai.pipestream.confluence.v1.CopyPageHierarchyResponse;
import ai.pipestream.confluence.v1.CopyPageRequest;
import ai.pipestream.confluence.v1.CopyPageResponse;
import ai.pipestream.confluence.v1.CopyPageTitleOptions;
import ai.pipestream.confluence.v1.CreateBlogPostRequest;
import ai.pipestream.confluence.v1.CreateBlogPostResponse;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateContentPropertyResponse;
import ai.pipestream.confluence.v1.CreateCustomContentRequest;
import ai.pipestream.confluence.v1.CreateCustomContentResponse;
import ai.pipestream.confluence.v1.CreateDatabaseRequest;
import ai.pipestream.confluence.v1.CreateFolderRequest;
import ai.pipestream.confluence.v1.CreateFooterCommentRequest;
import ai.pipestream.confluence.v1.CreateFooterCommentResponse;
import ai.pipestream.confluence.v1.CreateGroupRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentResponse;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.CreatePageResponse;
import ai.pipestream.confluence.v1.CreateRelationRequest;
import ai.pipestream.confluence.v1.CreateSmartLinkRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyResponse;
import ai.pipestream.confluence.v1.CreateSpaceRequest;
import ai.pipestream.confluence.v1.CreateSpaceRoleRequest;
import ai.pipestream.confluence.v1.CreateSpaceRoleResponse;
import ai.pipestream.confluence.v1.CreateUserPropertyRequest;
import ai.pipestream.confluence.v1.CreateWhiteboardRequest;
import ai.pipestream.confluence.v1.DeleteAttachmentRequest;
import ai.pipestream.confluence.v1.DeleteBlogPostRequest;
import ai.pipestream.confluence.v1.DeleteContentPermissionsRequest;
import ai.pipestream.confluence.v1.DeleteContentPropertyRequest;
import ai.pipestream.confluence.v1.DeleteContentVersionRequest;
import ai.pipestream.confluence.v1.DeleteCustomContentRequest;
import ai.pipestream.confluence.v1.DeleteDatabaseRequest;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeleteFooterCommentRequest;
import ai.pipestream.confluence.v1.DeleteGroupRequest;
import ai.pipestream.confluence.v1.DeleteInlineCommentRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeletePageTreeRequest;
import ai.pipestream.confluence.v1.DeleteRelationRequest;
import ai.pipestream.confluence.v1.DeleteSmartLinkRequest;
import ai.pipestream.confluence.v1.DeleteSpacePropertyRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRoleRequest;
import ai.pipestream.confluence.v1.DeleteUserPropertyRequest;
import ai.pipestream.confluence.v1.DeleteWhiteboardRequest;
import ai.pipestream.confluence.v1.GenerateSpacePermissionTransitionCombinationsRequest;
import ai.pipestream.confluence.v1.GenerateSpacePermissionTransitionCombinationsResponse;
import ai.pipestream.confluence.v1.GetCustomContentRequest;
import ai.pipestream.confluence.v1.GetCustomContentResponse;
import ai.pipestream.confluence.v1.GetLongRunningTaskRequest;
import ai.pipestream.confluence.v1.GetLongRunningTaskResponse;
import ai.pipestream.confluence.v1.GetSpacePermissionTransitionTaskRequest;
import ai.pipestream.confluence.v1.GetSpacePermissionTransitionTaskResponse;
import ai.pipestream.confluence.v1.GetUserPropertyRequest;
import ai.pipestream.confluence.v1.GetUserPropertyResponse;
import ai.pipestream.confluence.v1.InlineCommentSelection;
import ai.pipestream.confluence.v1.LabelInput;
import ai.pipestream.confluence.v1.ListContentPermissionsRequest;
import ai.pipestream.confluence.v1.ListContentPermissionsResponse;
import ai.pipestream.confluence.v1.ListGroupsRequest;
import ai.pipestream.confluence.v1.ListGroupsResponse;
import ai.pipestream.confluence.v1.ListSpacePermissionTransitionCombinationsRequest;
import ai.pipestream.confluence.v1.ListSpacePermissionTransitionCombinationsResponse;
import ai.pipestream.confluence.v1.ListSpacePermissionsRequest;
import ai.pipestream.confluence.v1.ListSpacePermissionsResponse;
import ai.pipestream.confluence.v1.ListSpaceRoleAssignmentsRequest;
import ai.pipestream.confluence.v1.ListSpaceRoleAssignmentsResponse;
import ai.pipestream.confluence.v1.ListSpaceRolesRequest;
import ai.pipestream.confluence.v1.ListSpaceRolesResponse;
import ai.pipestream.confluence.v1.ListTasksRequest;
import ai.pipestream.confluence.v1.ListTasksResponse;
import ai.pipestream.confluence.v1.MovePagePosition;
import ai.pipestream.confluence.v1.MovePageRequest;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Principal;
import ai.pipestream.confluence.v1.PrincipalType;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PropertyObject;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.PublishBlueprintDraftRequest;
import ai.pipestream.confluence.v1.RelationEntity;
import ai.pipestream.confluence.v1.RelationEntityType;
import ai.pipestream.confluence.v1.RemoveContentStateRequest;
import ai.pipestream.confluence.v1.RemoveGroupMemberRequest;
import ai.pipestream.confluence.v1.RemoveLabelRequest;
import ai.pipestream.confluence.v1.RemoveSpaceLabelRequest;
import ai.pipestream.confluence.v1.RemoveWatcherRequest;
import ai.pipestream.confluence.v1.RestoreContentVersionRequest;
import ai.pipestream.confluence.v1.SetContentPermissionsRequest;
import ai.pipestream.confluence.v1.SetContentStateRequest;
import ai.pipestream.confluence.v1.SetRestrictionStateRequest;
import ai.pipestream.confluence.v1.SetSpaceRoleAssignmentsRequest;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.v1.SpaceRoleAssignment;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.confluence.v1.TaskStatus;
import ai.pipestream.confluence.v1.UpdateAttachmentPropertiesRequest;
import ai.pipestream.confluence.v1.UpdateBlogPostRequest;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdateCustomContentRequest;
import ai.pipestream.confluence.v1.UpdateFooterCommentRequest;
import ai.pipestream.confluence.v1.UpdateInlineCommentRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleResponse;
import ai.pipestream.confluence.v1.UpdateSpacePropertyRequest;
import ai.pipestream.confluence.v1.UpdateSpaceRoleRequest;
import ai.pipestream.confluence.v1.UpdateTaskRequest;
import ai.pipestream.confluence.v1.UpdateUserPropertyRequest;
import ai.pipestream.confluence.v1.UploadAttachmentHeader;
import ai.pipestream.confluence.v1.WatchTarget;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import ai.pipestream.integration.v1.WriteContentChunk;
import ai.pipestream.integration.v1.WriteContentEnd;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.BinaryOperator;
import java.util.HashSet;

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
 */
final class LiveActionProof {

    private static final String OK = "OK";
    /** The custom content state of the live write suite: the run adds no state of its own to the site. */
    private static final String STATE_NAME = "pipestream-live";

    private final PlatformStack platform;
    private final String connectionId;
    private final EntityRef space;
    private final String run;
    /** Deletes a space the run made, by its key and id, and answers the outcome; null when the run makes none. */
    private final BinaryOperator<String> spaceDeleter;
    /** The type of the custom content the run makes; empty when it makes none. */
    private String customContentType = "";
    private final Map<String, String> outcomes = new LinkedHashMap<>();
    /** What the run made and has not deleted, the newest first, with the request that deletes each. */
    private final Deque<Map.Entry<EntityRef, List<Delete>>> made = new ArrayDeque<>();
    /** The revision of the last receipt of each entity that still exists. */
    private final Map<EntityRef, String> revisions = new LinkedHashMap<>();
    /** The envelope Fetch sent for each of those entities when its revision was last taken. */
    private final Map<EntityRef, Entity> envelopes = new HashMap<>();
    /** The step that made each entity, to name it in an outcome. */
    private final Map<EntityRef, String> roles = new HashMap<>();
    /** The pages and blog posts that changed with no receipt naming them, by the action that ran before. */
    private final List<String> drifted = new ArrayList<>();
    /** The action or write that ran last and has not been checked for such changes. */
    private String last;
    /** What was seen that no step judges. */
    private final List<String> notes = new ArrayList<>();
    /** The delete of the user property the run set and has not deleted. */
    private Delete property;
    /** What removes the label the run put on the space; null when there is none. */
    private Delete spaceLabel;
    private int actions;

    /** The frames of one action, or the code it failed with. */
    private record Acted(List<InvokeActionResponse> frames, String failure) {

        /** The receipt of the entity the action is named for; null unless a result and then receipts came. */
        WriteReceipt receipt() {
            return frames.size() >= 2 && frames.stream().skip(1).allMatch(InvokeActionResponse::hasReceipt)
                    ? frames.get(1).getReceipt() : null;
        }

        /** The receipts after the first: what the action wrote besides. */
        List<WriteReceipt> others() {
            return receipt() == null ? List.of()
                    : frames.stream().skip(2).map(InvokeActionResponse::getReceipt).toList();
        }

        <R extends Message> R result(Class<R> type) {
            try {
                return frames.isEmpty() || !frames.getFirst().hasResult() ? null
                        : frames.getFirst().getResult().unpack(type);
            } catch (InvalidProtocolBufferException e) {
                return null;
            }
        }
    }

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
        this.platform = platform;
        this.connectionId = connectionId;
        this.space = space;
        this.run = run;
        this.spaceDeleter = spaceDeleter;
    }

    /**
     * Makes the run create, change and delete custom content.
     *
     * @param type the type of custom content the site knows; null or empty leaves the steps out
     * @return this proof
     */
    LiveActionProof withCustomContent(String type) {
        this.customContentType = type == null ? "" : type;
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
        return actions;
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

        // Comments.
        Acted footerMade = act("create_footer_comment", CreateFooterCommentRequest.newBuilder().setPageId(pageId)
                .setBody(storage("<p>footer " + run + "</p>")).build(), "");
        EntityRef footer = written("create_footer_comment makes a footer comment", footerMade, null);
        if (footer != null) {
            remember(footer, del("delete_footer_comment",
                    DeleteFooterCommentRequest.newBuilder().setId(footer.getNativeId()).build()));
            CreateFooterCommentResponse made = footerMade.result(CreateFooterCommentResponse.class);
            String before = revisions.get(footer);
            written("update_footer_comment changes its body", act("update_footer_comment",
                    UpdateFooterCommentRequest.newBuilder().setId(footer.getNativeId())
                            .setBody(storage("<p>footer v2 " + run + "</p>"))
                            .setExpectedVersion(made == null ? 0 : made.getComment().getVersion().getNumber())
                            .build(), ""), footer);
            another("update_footer_comment changes its body", before, footer);
        }
        // The comment's marker goes into the body of the page: a second receipt, of the page.
        String marked = "create_inline_comment makes an inline comment and sends the page's receipt too";
        String unmarked = revisions.get(page);
        Acted inlineMade = act("create_inline_comment",
                CreateInlineCommentRequest.newBuilder().setPageId(pageId)
                        .setBody(storage("<p>inline " + run + "</p>"))
                        .setSelection(InlineCommentSelection.newBuilder().setTextSelection("inlinetarget")
                                .setTextSelectionMatchCount(1).setTextSelectionMatchIndex(0)).build(), "");
        EntityRef inline = written(marked, inlineMade, null);
        another(marked, unmarked, page);
        if (inline != null) {
            remember(inline, del("delete_inline_comment",
                    DeleteInlineCommentRequest.newBuilder().setId(inline.getNativeId()).build()));
            CreateInlineCommentResponse made = inlineMade.result(CreateInlineCommentResponse.class);
            String before = revisions.get(inline);
            String resolved = "update_inline_comment changes its body and resolves it";
            written(resolved, act("update_inline_comment",
                    UpdateInlineCommentRequest.newBuilder().setId(inline.getNativeId())
                            .setBody(storage("<p>inline v2 " + run + "</p>"))
                            .setExpectedVersion(made == null ? 0 : made.getComment().getVersion().getNumber())
                            .setResolved(true).build(), ""), inline);
            another(resolved, before, inline);
        }

        // A blog post.
        Acted blogMade = act("create_blog_post", CreateBlogPostRequest.newBuilder().setSpaceId(spaceId)
                .setTitle(run + " blog").setBody(storage("<p>blog " + run + "</p>")).build(), "");
        EntityRef blog = written("create_blog_post makes a blog post", blogMade, null);
        if (blog != null) {
            String blogId = blog.getNativeId();
            remember(blog, del("delete_blog_post", DeleteBlogPostRequest.newBuilder().setId(blogId).build()),
                    del("delete_blog_post", DeleteBlogPostRequest.newBuilder().setId(blogId).setPurge(true).build()));
            CreateBlogPostResponse made = blogMade.result(CreateBlogPostResponse.class);
            String before = revisions.get(blog);
            written("update_blog_post changes its title and body", act("update_blog_post",
                    UpdateBlogPostRequest.newBuilder().setId(blogId).setTitle(run + " blog v2")
                            .setBody(storage("<p>blog v2 " + run + "</p>"))
                            .setExpectedVersion(made == null ? 0 : made.getBlogPost().getVersion().getNumber())
                            .build(), ""), blog);
            another("update_blog_post changes its title and body", before, blog);
        }

        // The items of the page tree.
        EntityRef folder = written("create_folder makes a folder under the page", act("create_folder",
                CreateFolderRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId).setTitle(run + " folder")
                        .build(), ""), null);
        if (folder != null) {
            remember(folder, del("delete_folder", DeleteFolderRequest.newBuilder().setId(folder.getNativeId()).build()));
        }
        EntityRef whiteboard = written("create_whiteboard makes a whiteboard under the page",
                act("create_whiteboard", CreateWhiteboardRequest.newBuilder().setSpaceId(spaceId)
                        .setParentId(pageId).setTitle(run + " whiteboard").build(), ""), null);
        if (whiteboard != null) {
            remember(whiteboard, del("delete_whiteboard",
                    DeleteWhiteboardRequest.newBuilder().setId(whiteboard.getNativeId()).build()));
        }
        EntityRef database = written("create_database makes a database under the page", act("create_database",
                CreateDatabaseRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId)
                        .setTitle(run + " database").build(), ""), null);
        if (database != null) {
            remember(database, del("delete_database",
                    DeleteDatabaseRequest.newBuilder().setId(database.getNativeId()).build()));
        }
        EntityRef link = written("create_smart_link makes a Smart Link under the page", act("create_smart_link",
                CreateSmartLinkRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId).setTitle(run + " link")
                        .setEmbedUrl("https://www.atlassian.com/").build(), ""), null);
        if (link != null) {
            remember(link, del("delete_smart_link",
                    DeleteSmartLinkRequest.newBuilder().setId(link.getNativeId()).build()));
        }

        // An attachment, made through Write: no action uploads one.
        EntityRef attachment = upload(page);
        if (attachment != null) {
            String attachmentId = attachment.getNativeId();
            remember(attachment, del("delete_attachment",
                    DeleteAttachmentRequest.newBuilder().setId(attachmentId).build()),
                    del("delete_attachment",
                            DeleteAttachmentRequest.newBuilder().setId(attachmentId).setPurge(true).build()));
            String before = revisions.get(attachment);
            int attachmentVersion = read(attachment).getPayload().unpack(Attachment.class).getVersion().getNumber();
            String label = "update_attachment_properties renames the attachment";
            written(label, act("update_attachment_properties", UpdateAttachmentPropertiesRequest.newBuilder()
                    .setContentId(pageId).setAttachmentId(attachmentId).setExpectedVersion(attachmentVersion)
                    .setTitle(run + "-renamed.bin").build(), ""), attachment);
            another(label, before, attachment);
        }

        // An idempotency key: the second call makes nothing and answers the first one's frames.
        InvokeActionRequest keyed = request("create_page", CreatePageRequest.newBuilder().setSpaceId(spaceId)
                .setTitle(run + " keyed").setBody(storage("<p>keyed</p>")).build(), run + "-key");
        Acted once = act(keyed);
        EntityRef keyedPage = written("create_page under an idempotency key makes a page", once, null);
        if (keyedPage != null) {
            String keyedId = keyedPage.getNativeId();
            remember(keyedPage, del("delete_page", DeletePageRequest.newBuilder().setId(keyedId).build()),
                    del("delete_page", DeletePageRequest.newBuilder().setId(keyedId).setPurge(true).build()));
            Acted twice = act(keyed);
            WriteReceipt again = twice.receipt();
            CreatePageResponse second2 = twice.result(CreatePageResponse.class);
            outcomes.put("the same call under the same key makes no second page and replays the receipt",
                    twice.failure() != null ? twice.failure()
                            : again == null || second2 == null ? "FRAMES_" + twice.frames().size()
                            : !second2.getPage().getId().equals(keyedId) ? "ANOTHER_PAGE"
                            : !again.getReplayed() ? "NOT_REPLAYED"
                            : !again.getRevisionId().equals(once.receipt().getRevisionId()) ? "OTHER_REVISION" : OK);

            // Versions of that page: a restore changes the page, and so does the delete of an old version.
            written("update_page_title gives the keyed page a second version", act("update_page_title",
                    UpdatePageTitleRequest.newBuilder().setId(keyedId).setTitle(run + " keyed v2").build(), ""),
                    keyedPage);
            String unrestored = revisions.get(keyedPage);
            written("restore_content_version restores version 1 and sends the page's receipt",
                    act("restore_content_version", RestoreContentVersionRequest.newBuilder()
                            .setContentId(keyedId).setVersionNumber(1).setMessage("restored by " + run).build(), ""),
                    keyedPage);
            notes.add("a version restore " + (unrestored.equals(revisions.get(keyedPage)) ? "left" : "changed")
                    + " the page's revision");
            String unpruned = revisions.get(keyedPage);
            written("delete_content_version deletes version 2 and sends the page's receipt",
                    act("delete_content_version", DeleteContentVersionRequest.newBuilder()
                            .setContentId(keyedId).setVersionNumber(2).build(), ""), keyedPage);
            notes.add("the delete of an old version " + (unpruned.equals(revisions.get(keyedPage)) ? "left"
                    : "changed") + " the page's revision");
        }

        // Content states: each changes the page, so each sends the page's receipt.
        String stated = "set_content_state sets a state and sends the page's receipt";
        String unstated = revisions.get(page);
        written(stated, act("set_content_state", SetContentStateRequest.newBuilder().setContentId(pageId)
                .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT)
                .setNewState(ContentStateInput.newBuilder().setName(STATE_NAME).setColor("#2684ff"))
                .build(), ""), page);
        another(stated, unstated, page);
        String withState = revisions.get(page);
        written("remove_content_state removes the state and sends the page's receipt",
                act("remove_content_state", RemoveContentStateRequest.newBuilder().setContentId(pageId)
                        .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT).build(), ""), page);
        notes.add("the removal of a content state " + (withState.equals(revisions.get(page)) ? "left" : "changed")
                + " the page's revision");

        // A favourite of the caller: a result and no receipt.
        RelationEntity caller = RelationEntity.newBuilder().setType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                .setKey("current").build();
        RelationEntity favourite = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(pageId).build();
        outcomes.put("create_relation answers its result and no receipt", resultOnly(act("create_relation",
                CreateRelationRequest.newBuilder().setRelationName("favourite").setSource(caller)
                        .setTarget(favourite).build(), "")));
        outcomes.put("delete_relation answers its result and no receipt", resultOnly(act("delete_relation",
                DeleteRelationRequest.newBuilder().setRelationName("favourite").setSource(caller)
                        .setTarget(favourite).build(), "")));

        // A label and a property of the page: each is an entity of its own under the page.
        String tag = "pipestream-" + run.substring(run.length() - 6).toLowerCase(Locale.ROOT);
        String labelled = "add_labels adds a label and sends the label's receipt";
        EntityRef pageLabel = under(labelled, written(labelled, act("add_labels", AddLabelsRequest.newBuilder()
                .setContentId(pageId).addLabels(LabelInput.newBuilder().setName(tag)).build(), ""), null),
                "label", "page:" + pageId + "/label/");
        if (pageLabel != null) {
            remember(pageLabel, del("remove_label",
                    RemoveLabelRequest.newBuilder().setContentId(pageId).setName(tag).build()));
        }
        ContentRef onPage = ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId(pageId).build();
        String propertyKey = "pipestream-act-" + run.substring(run.length() - 6);
        String propertied = "create_content_property makes a property and sends its receipt";
        Acted pageProperty = act("create_content_property", CreateContentPropertyRequest.newBuilder()
                .setContent(onPage).setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(propertyKey)
                .setValue(value(1)).build(), "");
        EntityRef contentProperty = under(propertied, written(propertied, pageProperty, null), "content_property",
                "page:" + pageId + "/property/");
        if (contentProperty != null) {
            ContentProperty made = pageProperty.result(CreateContentPropertyResponse.class).getProperty();
            remember(contentProperty, del("delete_content_property", DeleteContentPropertyRequest.newBuilder()
                    .setContent(onPage).setPropertyId(made.getId()).build()));
            String before = revisions.get(contentProperty);
            String changed = "update_content_property changes the property and sends its receipt";
            written(changed, act("update_content_property", UpdateContentPropertyRequest.newBuilder()
                    .setContent(onPage).setPropertyId(made.getId()).setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                    .setCustomKey(propertyKey).setValue(value(2))
                    .setExpectedVersion(made.getVersion().getNumber()).build(), ""), contentProperty);
            another(changed, before, contentProperty);
        }

        // A property of the space: an entity under the space.
        String spaced = "create_space_property makes a property and sends its receipt";
        Acted ofSpace = act("create_space_property", CreateSpacePropertyRequest.newBuilder().setSpaceId(spaceId)
                .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(propertyKey).setValue(value(1)).build(), "");
        EntityRef spaceProperty = under(spaced, written(spaced, ofSpace, null), "space_property",
                "space:" + spaceId + "/property/");
        if (spaceProperty != null) {
            SpaceProperty made = ofSpace.result(CreateSpacePropertyResponse.class).getProperty();
            remember(spaceProperty, del("delete_space_property", DeleteSpacePropertyRequest.newBuilder()
                    .setSpaceId(spaceId).setPropertyId(made.getId()).build()));
            String before = revisions.get(spaceProperty);
            String changed = "update_space_property changes the property and sends its receipt";
            written(changed, act("update_space_property", UpdateSpacePropertyRequest.newBuilder()
                    .setSpaceId(spaceId).setPropertyId(made.getId()).setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                    .setCustomKey(propertyKey).setValue(value(2))
                    .setExpectedVersion(made.getVersion().getNumber()).build(), ""), spaceProperty);
            another(changed, before, spaceProperty);
        }

        // A label of the space: no pass reads one, so a result and no receipt, and the space stays as it is.
        Entity unlabelled = read(space);
        String testSpaceKey = unlabelled.getPayload().unpack(Space.class).getKey();
        Delete unlabel = del("remove_space_label",
                RemoveSpaceLabelRequest.newBuilder().setSpaceKey(testSpaceKey).setName(tag).build());
        String spaceLabelled = resultOnly(act("add_space_labels", AddSpaceLabelsRequest.newBuilder()
                .setSpaceKey(testSpaceKey).addLabels(LabelInput.newBuilder().setName(tag)).build(), ""));
        outcomes.put("add_space_labels answers its result and no receipt", spaceLabelled);
        if (spaceLabelled.equals(OK)) {
            spaceLabel = unlabel;
            outcomes.put("a label of the space leaves the space as Fetch sends it",
                    read(space).getRevisionId().equals(unlabelled.getRevisionId()) ? OK
                            : "CHANGED " + differing(unlabelled, read(space)));
            String removed = resultOnly(act(unlabel.actionId(), unlabel.request(), ""));
            outcomes.put("remove_space_label answers its result and no receipt", removed);
            if (removed.equals(OK)) {
                spaceLabel = null;
            }
        }

        // Actions that write nothing the platform keeps: a result and no receipt.
        outcomes.put("add_watcher answers its result and no receipt", resultOnly(act("add_watcher",
                AddWatcherRequest.newBuilder().setTarget(WatchTarget.newBuilder().setContentId(pageId)).build(),
                "")));
        outcomes.put("remove_watcher answers its result and no receipt", resultOnly(act("remove_watcher",
                RemoveWatcherRequest.newBuilder().setTarget(WatchTarget.newBuilder().setContentId(pageId)).build(),
                "")));

        // The caller's own user properties: results and no receipts; the value is read back through its action.
        CreatePageResponse firstPage = created.result(CreatePageResponse.class);
        String me = firstPage == null ? "" : firstPage.getPage().getAuthorId();
        String key = "pipestream-act-" + run.substring(run.length() - 6);
        Delete unset = del("delete_user_property",
                DeleteUserPropertyRequest.newBuilder().setUserId(me).setKey(key).build());
        String set = resultOnly(act("create_user_property", CreateUserPropertyRequest.newBuilder().setUserId(me)
                .setKey(key).setValue(value(1)).build(), ""));
        outcomes.put("create_user_property answers its result and no receipt", set);
        if (set.equals(OK)) {
            property = unset;
            String changed = resultOnly(act("update_user_property", UpdateUserPropertyRequest.newBuilder()
                    .setUserId(me).setKey(key).setValue(value(2)).build(), ""));
            if (changed.equals(OK)) {
                GetUserPropertyResponse stored = act("get_user_property", GetUserPropertyRequest.newBuilder()
                        .setUserId(me).setKey(key).build(), "").result(GetUserPropertyResponse.class);
                changed = stored != null && entries(stored.getProperty().getValue()).equals(entries(value(2)))
                        ? OK : "NOT_STORED";
            }
            outcomes.put("update_user_property answers its result and no receipt, and the new value is read",
                    changed);
            String removed = resultOnly(act(unset.actionId(), unset.request(), ""));
            outcomes.put("delete_user_property answers its result and no receipt", removed);
            if (removed.equals(OK)) {
                property = null;
            }
        }

        // The access control of the page: each action sends the receipt of every access entity it changed.
        ContentRef restricted = ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId(pageId).build();
        // The grant must be one the page does not carry yet, or the action has nothing to send.
        List<ContentPermission> carried = listed(restricted);
        notes.add("before the grant the page lists " + described(carried, me));
        ContentPermissionOperation operation = null;
        for (ContentPermissionOperation candidate : List.of(
                ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE,
                ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)) {
            if (operation == null && carried.stream().noneMatch(permission -> permission.getOperation() == candidate
                    && permission.getPrincipal().getPrincipalId().equals(me))) {
                operation = candidate;
            }
        }
        String grants = "add_content_permissions sends the receipt of the permission it grants";
        ContentPermissionGrant grant = ContentPermissionGrant.newBuilder()
                .setOperation(operation == null ? ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE
                        : operation)
                .addPrincipals(ContentPermissionPrincipal.newBuilder()
                        .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                        .setPrincipalId(me)).build();
        Map<EntityRef, String> access = new HashMap<>();
        boolean granted = false;
        if (operation == null) {
            outcomes.put(grants, "NOTHING_TO_GRANT");
        } else {
            granted = accessWritten(grants, act("add_content_permissions", AddContentPermissionsRequest.newBuilder()
                    .setContent(restricted).addPermissions(grant).build(), ""), access, "content_permission");
            notes.add("after the grant the page lists " + described(listed(restricted), me));
        }
        if (operation != null && !granted) {
            // How long Confluence takes to serve the grant: Fetch of the permission, once a second.
            EntityRef permission = space.toBuilder().setKind("content_permission").setNativeId("page:" + pageId
                    + "/permission/" + operation.name().substring("CONTENT_PERMISSION_OPERATION_".length())
                            .toLowerCase(Locale.ROOT) + "/user/" + me).build();
            String served = "not within 30 s";
            for (int waited = 0; waited <= 30 && served.startsWith("not"); waited++) {
                try {
                    read(permission);
                    served = "after " + waited + " s";
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                        served = "never: READ_" + e.getStatus().getCode().name();
                    } else {
                        TimeUnit.SECONDS.sleep(1);
                    }
                }
            }
            notes.add("Fetch served the granted permission " + served);
            act("delete_content_permissions", DeleteContentPermissionsRequest.newBuilder().setContent(restricted)
                    .setAllowSelfLockout(true).build(), "");
        }
        if (granted) {
            // The caller holds the update permission again before edits are restricted:
            // Confluence refuses a state that would take the caller's own edit access.
            accessWritten("set_content_permissions sends a receipt for each access entity it changed",
                    act("set_content_permissions", SetContentPermissionsRequest.newBuilder().setContent(restricted)
                            .addPermissions(grant.toBuilder().setOperation(
                                    ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)).build(), ""),
                    access, null);
            accessWritten("set_restriction_state sends the receipt of the state it sets",
                    act("set_restriction_state", SetRestrictionStateRequest.newBuilder().setContent(restricted)
                            .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED).build(),
                            ""), access, "restriction_state");
            outcomes.put("one pass with security sends each access entity with the revision of its receipt",
                    securedPass(access));
            accessWritten("set_restriction_state back to open sends the receipt of the state",
                    act("set_restriction_state", SetRestrictionStateRequest.newBuilder().setContent(restricted)
                            .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build(), ""),
                    access, "restriction_state");
            accessWritten("delete_content_permissions sends the receipt of each permission it deleted",
                    act("delete_content_permissions", DeleteContentPermissionsRequest.newBuilder()
                            .setContent(restricted).setAllowSelfLockout(true).build(), ""),
                    access, "-content_permission");
        }

        // A task: the update of one sends the receipt of its page.
        task(spaceId);
        tree(spaceId);
        // Custom content: results and no receipts.
        if (customContentType.isEmpty()) {
            notes.add("the custom content steps were not run: no custom content type was given");
        } else {
            customContent(pageId);
        }

        // A space, a group and a space role of the run's own.
        if (spaceDeleter == null) {
            notes.add("the steps on a space, a group and a space role of the run's own were not run: tenant-level");
        } else {
            ownSpace(me);
            ownGroup(me);
            ownRole();
        }

        // A draft, published through the blueprint route: the page it becomes has the receipt.
        String draftMade = "create_page makes a draft";
        Acted drafted = act("create_page", CreatePageRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId)
                .setStatus(ContentStatus.CONTENT_STATUS_DRAFT).setTitle(run + " draft")
                .setBody(storage("<p>a draft to publish</p>")).build(), "");
        WriteReceipt draftReceipt = drafted.receipt();
        if (drafted.failure() != null || draftReceipt == null || draftReceipt.getEntity().getNativeId().isEmpty()) {
            outcomes.put(draftMade, drafted.failure() != null ? "FAILED_" + drafted.failure()
                    : "FRAMES_" + drafted.frames().size());
        } else {
            outcomes.put(draftMade, OK);
            EntityRef draft = draftReceipt.getEntity();
            String draftId = draft.getNativeId();
            notes.add(draftReceipt.getRevisionId().isEmpty()
                    ? "the receipt of a draft has no revision and " + draftReceipt.getWarningsCount() + " warning(s)"
                    : "the receipt of a draft has a revision");
            remember(draft, del("delete_page", DeletePageRequest.newBuilder().setId(draftId).setDraft(true).build()));
            String spaceKey = read(space).getPayload().unpack(Space.class).getKey();
            EntityRef published = written("publish_blueprint_draft publishes the draft as a page",
                    act("publish_blueprint_draft", PublishBlueprintDraftRequest.newBuilder().setDraftId(draftId)
                            .setTitle(run + " published").setSpaceKey(spaceKey).setParentId(pageId).build(), ""),
                    null);
            if (published != null) {
                // The draft is the page now.
                made.pop();
                String publishedId = published.getNativeId();
                remember(published, del("delete_page", DeletePageRequest.newBuilder().setId(publishedId).build()),
                        del("delete_page", DeletePageRequest.newBuilder().setId(publishedId).setPurge(true).build()));
            }
        }

        // An action Confluence refuses: no frame, the rpc's status.
        Acted refused = act("update_page_title", UpdatePageTitleRequest.newBuilder().setId("999999999999")
                .setTitle(run + " nothing").build(), "");
        outcomes.put("an action Confluence refuses sends no frame and ends NOT_FOUND",
                refused.failure() == null ? "FRAMES_" + refused.frames().size()
                        : refused.failure().equals("NOT_FOUND") ? OK : refused.failure());

        drift();
        outcomes.put("one pass sends every written entity with the revision Fetch sends", pass());

        // Deletes, the newest first, each with its receipt.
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
                String got = deleted.failure() != null ? "FAILED_" + deleted.failure()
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
        if (property != null && act(property.actionId(), property.request(), "").failure() != null) {
            left.add("user property");
        }
        if (spaceLabel != null && act(spaceLabel.actionId(), spaceLabel.request(), "").failure() != null) {
            left.add("space label");
        }
        while (!made.isEmpty()) {
            Map.Entry<EntityRef, List<Delete>> item = made.pop();
            for (Delete delete : item.getValue()) {
                Acted deleted = act(delete.actionId(), delete.request(), "");
                if (deleted.failure() != null) {
                    left.add(item.getKey().getKind() + ":" + deleted.failure());
                    break;
                }
            }
        }
        outcomes.put("everything the run made is deleted through the actions", left.isEmpty() ? OK
                : "LEFT_BEHIND " + left);
    }

    // ======================================================================
    // STEPS
    // ======================================================================

    /**
     * Judges an action that created or changed one entity: a result frame,
     * then one receipt that names the entity with the revision a read of it
     * sends right after.
     *
     * @param expected the entity the receipt must name; null when the action made it
     * @return the entity of the receipt; null when the step failed
     */
    private EntityRef written(String label, Acted acted, EntityRef expected) {
        WriteReceipt receipt = acted.receipt();
        String outcome;
        if (acted.failure() != null) {
            outcome = "FAILED_" + acted.failure();
        } else if (receipt == null || !acted.frames().getFirst().hasResult()) {
            outcome = "FRAMES_" + acted.frames().size();
        } else if (receipt.getEntity().getNativeId().isEmpty()
                || expected != null && !receipt.getEntity().equals(expected)) {
            outcome = "OTHER_ENTITY";
        } else if (receipt.getWarningsCount() > 0) {
            outcome = "WARNINGS";
        } else if (receipt.getRevisionId().isEmpty()) {
            outcome = "NO_REVISION";
        } else {
            outcome = fetched(receipt);
            for (WriteReceipt other : acted.others()) {
                // What the action wrote besides: its receipt must hold the revision Fetch sends too.
                String also = other.getRevisionId().isEmpty() ? "NO_REVISION" : fetched(other);
                if (outcome.equals(OK) && !also.equals(OK)) {
                    outcome = also + "_OF_" + other.getEntity().getKind().toUpperCase(Locale.ROOT);
                }
                revisions.computeIfPresent(other.getEntity(), (ref, before) -> other.getRevisionId());
            }
        }
        outcomes.put(label, outcome);
        if (receipt == null || receipt.getEntity().getNativeId().isEmpty()) {
            return null;
        }
        revisions.put(receipt.getEntity(), receipt.getRevisionId());
        roles.putIfAbsent(receipt.getEntity(), label);
        return receipt.getEntity();
    }

    /** Whether Fetch sends the entity of a receipt with the receipt's revision; keeps the envelope. */
    private String fetched(WriteReceipt receipt) {
        try {
            Entity entity = read(receipt.getEntity());
            envelopes.put(receipt.getEntity(), entity);
            return receipt.getRevisionId().equals(entity.getRevisionId()) ? OK : "OTHER_REVISION";
        } catch (StatusRuntimeException e) {
            return "READ_" + e.getStatus().getCode().name();
        }
    }

    /**
     * Reads every page and blog post the run made again: one whose revision
     * is no longer the one of its last receipt was changed by the action
     * that ran last, which sent no receipt for it.
     */
    private void drift() {
        if (last == null) {
            return;
        }
        for (Map.Entry<EntityRef, String> held : List.copyOf(revisions.entrySet())) {
            EntityRef ref = held.getKey();
            if (!ref.getKind().equals("page") && !ref.getKind().equals("blog_post")) {
                continue;
            }
            try {
                Entity now = read(ref);
                if (!now.getRevisionId().equals(held.getValue())) {
                    drifted.add(last + " changed the " + what(ref) + " of [" + roles.get(ref) + "] "
                            + differing(envelopes.get(ref), now));
                    revisions.put(ref, now.getRevisionId());
                    envelopes.put(ref, now);
                }
            } catch (StatusRuntimeException e) {
                drifted.add(last + ": the " + what(ref) + " of [" + roles.get(ref) + "] READ_"
                        + e.getStatus().getCode().name());
            }
        }
        last = null;
    }

    /** The names of the envelope and payload fields in which two envelopes of one entity differ. */
    private static Set<String> differing(Entity before, Entity now) {
        Set<String> names = new TreeSet<>();
        if (before == null) {
            return names;
        }
        ActionShadow.differences("", before.toBuilder().clearObservedAt().clearAccess().clearPayload()
                .clearRevisionId().clearFingerprint().build(), now.toBuilder().clearObservedAt().clearAccess()
                .clearPayload().clearRevisionId().clearFingerprint().build(), names);
        FieldDescriptor variant = ConfluenceEntity.getDescriptor().findFieldByName(now.getRef().getKind());
        if (variant == null || !before.getPayload().getTypeUrl().equals(now.getPayload().getTypeUrl())) {
            names.add("payload");
            return names;
        }
        try {
            ActionShadow.differences("payload",
                    DynamicMessage.parseFrom(variant.getMessageType(), before.getPayload().getValue()),
                    DynamicMessage.parseFrom(variant.getMessageType(), now.getPayload().getValue()), names);
        } catch (InvalidProtocolBufferException e) {
            names.add("payload");
        }
        return names;
    }

    /**
     * The step of an action that rewrites access control: a result, then
     * the receipt of each access entity it changed. A receipt of an entity
     * that exists must hold the revision Fetch sends for it; one of a
     * delete holds none, and Fetch must not find its entity.
     *
     * @param held the access entities the run's receipts named so far, with their revisions
     * @param expected a kind one receipt must name, with {@code -} before it
     *        for the receipt of a delete; null when the action may change nothing
     * @return whether the step passed
     */
    private boolean accessWritten(String label, Acted acted, Map<EntityRef, String> held, String expected) {
        String outcome = OK;
        List<String> kinds = new ArrayList<>();
        if (acted.failure() != null) {
            outcome = "FAILED_" + acted.failure();
        } else if (acted.frames().isEmpty() || !acted.frames().getFirst().hasResult()
                || !acted.frames().stream().skip(1).allMatch(InvokeActionResponse::hasReceipt)) {
            outcome = "FRAMES_" + acted.frames().size();
        } else {
            for (InvokeActionResponse frame : acted.frames().subList(1, acted.frames().size())) {
                WriteReceipt receipt = frame.getReceipt();
                String kind = receipt.getEntity().getKind();
                String read;
                if (receipt.getRevisionId().isEmpty()) {
                    kinds.add("-" + kind);
                    held.remove(receipt.getEntity());
                    try {
                        read(receipt.getEntity());
                        read = "STILL_READ";
                    } catch (StatusRuntimeException e) {
                        read = e.getStatus().getCode() == Status.Code.NOT_FOUND ? OK
                                : "READ_" + e.getStatus().getCode().name();
                    }
                } else {
                    kinds.add(kind);
                    held.put(receipt.getEntity(), receipt.getRevisionId());
                    read = fetched(receipt);
                }
                if (outcome.equals(OK) && !read.equals(OK)) {
                    outcome = read + "_OF_" + kind.toUpperCase(Locale.ROOT);
                }
            }
            if (outcome.equals(OK) && expected != null && !kinds.contains(expected)) {
                outcome = "RECEIPTS " + new TreeSet<>(kinds);
            }
        }
        notes.add(label.substring(0, label.indexOf(' ')) + " sent the receipts of " + new TreeSet<>(kinds));
        outcomes.put(label, outcome);
        return outcome.equals(OK);
    }

    /** Reads a space permission transition task through its action until it has ended; OK when it completed. */
    private String transitioned(String taskId) {
        for (int read = 0; read < 60; read++) {
            List<GetSpacePermissionTransitionTaskResponse> answered = results("get_space_permission_transition_task",
                    GetSpacePermissionTransitionTaskRequest.newBuilder().setTaskId(taskId).build(),
                    GetSpacePermissionTransitionTaskResponse.class);
            if (answered.isEmpty()) {
                return "TASK_UNREAD";
            }
            switch (answered.getFirst().getTask().getStatus()) {
                case BULK_TRANSITION_TASK_STATUS_COMPLETED -> {
                    return OK;
                }
                case BULK_TRANSITION_TASK_STATUS_FAILED -> {
                    return "TASK_FAILED";
                }
                default -> {
                    try {
                        TimeUnit.SECONDS.sleep(2);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return "INTERRUPTED";
                    }
                }
            }
        }
        return "TASK_NOT_ENDED";
    }

    /**
     * Takes one role assignment from the run's space and sets it again, or
     * makes one and takes it away when the space lists the caller's alone.
     */
    private void ownAssignments(String spaceId, String me) {
        List<SpaceRoleAssignment> assigned = results("list_space_role_assignments",
                ListSpaceRoleAssignmentsRequest.newBuilder().setSpaceId(spaceId).build(),
                ListSpaceRoleAssignmentsResponse.class).stream()
                .map(ListSpaceRoleAssignmentsResponse::getAssignment).toList();
        notes.add("the new space lists role assignments of " + assigned.stream()
                .map(assignment -> assignment.getPrincipal().getPrincipalType().name()
                        .substring("PRINCIPAL_TYPE_".length()).toLowerCase(Locale.ROOT)
                        + (assignment.getPrincipal().getPrincipalId().equals(me) ? "/caller" : ""))
                .sorted().toList());
        String takes = "set_space_role_assignments sends the receipt of the assignment it takes away";
        String makes = "set_space_role_assignments sends the receipt of the assignment it makes";
        SpaceRoleAssignment other = assigned.stream()
                .filter(assignment -> !assignment.getPrincipal().getPrincipalId().equals(me)).findFirst()
                .orElse(null);
        Map<EntityRef, String> access = new HashMap<>();
        if (other != null) {
            accessWritten(takes, act("set_space_role_assignments", assignments(spaceId,
                    other.toBuilder().clearRoleId().build()), ""), access, "-space_role_assignment");
            accessWritten(makes, act("set_space_role_assignments", assignments(spaceId, other), ""),
                    access, "space_role_assignment");
            return;
        }
        String group = results("list_groups", ListGroupsRequest.getDefaultInstance(), ListGroupsResponse.class)
                .stream().map(listed -> listed.getGroup().getId()).filter(id -> !id.isEmpty()).findFirst()
                .orElse("");
        if (assigned.isEmpty() || group.isEmpty()) {
            outcomes.put(makes, assigned.isEmpty() ? "NO_ASSIGNMENT" : "NO_GROUP");
            return;
        }
        SpaceRoleAssignment made = SpaceRoleAssignment.newBuilder().setRoleId(assigned.getFirst().getRoleId())
                .setPrincipal(Principal.newBuilder().setPrincipalType(PrincipalType.PRINCIPAL_TYPE_GROUP)
                        .setPrincipalId(group)).build();
        accessWritten(makes, act("set_space_role_assignments", assignments(spaceId, made), ""), access,
                "space_role_assignment");
        accessWritten(takes, act("set_space_role_assignments", assignments(spaceId,
                made.toBuilder().clearRoleId().build()), ""), access, "-space_role_assignment");
    }

    /**
     * Refreshes the site's permission combinations through their action and
     * waits for the task (a site on space roles refuses it with NOT_FOUND,
     * a note), then runs the two bulk transition actions on the
     * run's space alone, with the first combination the site lists: each
     * waits for its task, and each receipt holds what Fetch reads.
     */
    private void bulk(String spaceId) {
        String generate = "generate_space_permission_transition_combinations answers its result and no receipt";
        Acted generated = act("generate_space_permission_transition_combinations",
                GenerateSpacePermissionTransitionCombinationsRequest.getDefaultInstance(), "");
        String outcome = resultOnly(generated);
        GenerateSpacePermissionTransitionCombinationsResponse started =
                generated.result(GenerateSpacePermissionTransitionCombinationsResponse.class);
        if (outcome.equals(OK)) {
            outcome = started == null ? "NO_RESULT" : transitioned(started.getTask().getTaskId());
        }
        if ("NOT_FOUND".equals(generated.failure()) && generated.frames().isEmpty()) {
            notes.add("generate_space_permission_transition_combinations was refused with NOT_FOUND"
                    + " and sent no frame");
        } else {
            outcomes.put(generate, outcome);
        }
        List<BulkTransitionCombinationEntry> combinations = results("list_space_permission_transition_combinations",
                ListSpacePermissionTransitionCombinationsRequest.getDefaultInstance(),
                ListSpacePermissionTransitionCombinationsResponse.class).stream()
                .map(ListSpacePermissionTransitionCombinationsResponse::getCombination).toList();
        notes.add("the site lists " + combinations.size() + " permission combination(s) no role covers");
        if (combinations.isEmpty()) {
            notes.add("the bulk transition steps were not run: the site has no permission combination to name");
            return;
        }
        BulkTransitionCombinationEntry combination = combinations.getFirst();
        String role = results("list_space_roles", ListSpaceRolesRequest.getDefaultInstance(),
                ListSpaceRolesResponse.class).stream().map(listed -> listed.getRole().getId())
                .filter(id -> !id.isEmpty()).findFirst().orElse("");
        BulkTransitionSpaceSelection own = BulkTransitionSpaceSelection.newBuilder()
                .setSpaceType(BulkTransitionSpaceType.BULK_TRANSITION_SPACE_TYPE_SPECIFIC)
                .addSelectedSpaces(BulkTransitionSpaceTarget.newBuilder().setId(spaceId)).build();
        Map<EntityRef, String> access = new HashMap<>();
        if (role.isEmpty() || combination.getTypedPrincipalTypesList().isEmpty()) {
            notes.add("bulk_assign_space_roles was not run: " + (role.isEmpty() ? "the site lists no role"
                    : "the combination names no principal type"));
        } else {
            BulkTransitionRoleAssignment.Builder assignment = BulkTransitionRoleAssignment.newBuilder()
                    .setPermissionCombinationId(combination.getCombinationId());
            combination.getTypedPrincipalTypesList().stream()
                    .filter(type -> type != BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_UNSPECIFIED)
                    .forEach(type -> assignment.addPrincipalTypeAssignments(BulkTransitionPrincipalTypeAssignment
                            .newBuilder().setPrincipalType(type).setRoleId(role)));
            accessWritten("bulk_assign_space_roles waits for its task and sends the receipts of the run's space",
                    act("bulk_assign_space_roles", BulkAssignSpaceRolesRequest.newBuilder()
                            .addAssignments(assignment).setSpaceSelection(own).build(), ""), access, null);
        }
        accessWritten("bulk_remove_space_access waits for its task and sends the receipts of the run's space",
                act("bulk_remove_space_access", BulkRemoveSpaceAccessRequest.newBuilder()
                        .addPermissionCombinationIds(combination.getCombinationId()).setSpaceSelection(own)
                        .build(), ""), access, null);
    }

    /**
     * Makes a space, takes one role assignment from it and sets it again, or
     * makes one and takes it away when the space lists the caller's alone,
     * each through its action, and has the space deleted.
     *
     * @param me the account id of the caller
     */
    private void ownSpace(String me) {
        String key = "PA" + run.substring(run.length() - 6).toUpperCase(Locale.ROOT);
        String spaceId = "";
        try {
            Acted created = act("create_space", CreateSpaceRequest.newBuilder().setName(run).setKey(key)
                    .setDescription("Created by the live action run " + run).build(), "");
            WriteReceipt receipt = created.receipt();
            String outcome;
            if (created.failure() != null) {
                outcome = "FAILED_" + created.failure();
            } else if (receipt == null) {
                outcome = "FRAMES_" + created.frames().size();
            } else if (!receipt.getEntity().getKind().equals("space") || receipt.getEntity().getNativeId().isEmpty()) {
                outcome = "OTHER_ENTITY";
            } else if (receipt.getRevisionId().isEmpty()) {
                outcome = "NO_REVISION";
            } else {
                outcome = fetched(receipt);
            }
            outcomes.put("create_space makes a space and sends its receipt", outcome);
            if (receipt == null || receipt.getEntity().getNativeId().isEmpty()) {
                return;
            }
            spaceId = receipt.getEntity().getNativeId();
            ownAssignments(spaceId, me);
            bulk(spaceId);
        } finally {
            boolean through = false;
            if (!spaceId.isEmpty()) {
                // The action answers once the task has ended: a receipt of the space with no revision.
                String label = "delete_space waits for its task and sends the receipt of the space";
                try {
                    String outcome = gone(act("delete_space", DeleteSpaceRequest.newBuilder().setKey(key).build(),
                            ""), List.of(space.toBuilder().setNativeId(spaceId).build()));
                    outcomes.put(label, outcome);
                    through = outcome.equals(OK);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    outcomes.put(label, "INTERRUPTED");
                }
            }
            String deleted = spaceDeleter.apply(key, spaceId);
            outcomes.put("the space the run made is deleted",
                    (spaceId.isEmpty() || through) && deleted.equals("NOT_FOUND") ? OK : deleted);
        }
    }

    /** Makes a page with a task in its body and completes the task through its action. */
    private void task(String spaceId) throws InterruptedException {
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
    private void tree(String spaceId) throws InterruptedException {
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
                if (purged.failure() != null && !purged.failure().equals("NOT_FOUND")) {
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

    /** The receipts of an action that answered a result and then receipts alone; null for other frames. */
    private static List<WriteReceipt> receipts(Acted acted) {
        if (acted.frames().isEmpty() || !acted.frames().getFirst().hasResult()
                || !acted.frames().stream().skip(1).allMatch(InvokeActionResponse::hasReceipt)) {
            return null;
        }
        return acted.frames().stream().skip(1).map(InvokeActionResponse::getReceipt).toList();
    }

    /** Makes, changes and deletes custom content on a page: each action answers its result alone. */
    private void customContent(String pageId) {
        Acted created = act("create_custom_content", CreateCustomContentRequest.newBuilder()
                .setType(customContentType).setPageId(pageId).setTitle(run + " custom")
                .setBody(storage("<p>custom " + run + "</p>")).build(), "");
        outcomes.put("create_custom_content answers its result and no receipt", resultOnly(created));
        CreateCustomContentResponse made = created.result(CreateCustomContentResponse.class);
        if (made == null || made.getCustomContent().getId().isEmpty()) {
            return;
        }
        String id = made.getCustomContent().getId();
        outcomes.put("update_custom_content answers its result and no receipt", resultOnly(act(
                "update_custom_content", UpdateCustomContentRequest.newBuilder().setId(id).setType(customContentType)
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
        String purged = resultOnly(act("delete_custom_content",
                DeleteCustomContentRequest.newBuilder().setId(id).setPurge(true).build(), ""));
        outcomes.put("delete_custom_content answers its result and no receipt",
                deleted.equals(OK) ? purged : deleted);
    }

    /**
     * Makes a group, adds the caller to it, removes the caller, adds the
     * caller again and deletes the group, each through its action, and
     * notes how long Confluence takes to serve each change.
     *
     * @param me the account id of the caller
     */
    private void ownGroup(String me) throws InterruptedException {
        Acted created = act("create_group", CreateGroupRequest.newBuilder().setName(run + "-group").build(), "");
        WriteReceipt receipt = created.receipt();
        String outcome;
        if (created.failure() != null) {
            outcome = "FAILED_" + created.failure();
        } else if (receipt == null) {
            outcome = "FRAMES_" + created.frames().size();
        } else if (!receipt.getEntity().getKind().equals("group") || receipt.getEntity().getNativeId().isEmpty()) {
            outcome = "OTHER_ENTITY";
        } else if (receipt.getRevisionId().isEmpty()) {
            outcome = "NO_REVISION";
        } else {
            outcome = fetched(receipt);
        }
        outcomes.put("create_group makes a group and sends its receipt", outcome);
        if (receipt == null || receipt.getEntity().getNativeId().isEmpty()) {
            return;
        }
        EntityRef group = receipt.getEntity();
        String groupId = group.getNativeId();
        EntityRef member = group.toBuilder().setKind("group_member")
                .setNativeId("group:" + groupId + "/member/" + me).build();
        AddGroupMemberRequest add = AddGroupMemberRequest.newBuilder().setGroupId(groupId).setAccountId(me).build();
        boolean deleted = false;
        try {
            outcomes.put("add_group_member sends the receipt of the member", joined(act("add_group_member", add, ""),
                    member));
            Map<EntityRef, String> held = new HashMap<>();
            held.put(group, receipt.getRevisionId());
            held.put(member, read(member).getRevisionId());
            notes.add("one pass with security and the group and its member: " + securedPass(held));
            outcomes.put("remove_group_member sends the receipt of the member with no revision",
                    gone(act("remove_group_member", RemoveGroupMemberRequest.newBuilder().setGroupId(groupId)
                            .setAccountId(me).build(), ""), List.of(member)));
            // The member is served again before the group is deleted: the action reads it before the rpc.
            String again = joined(act("add_group_member", add, ""), member);
            Acted dropped = act("delete_group", DeleteGroupRequest.newBuilder().setGroupId(groupId).build(), "");
            deleted = dropped.failure() == null;
            outcomes.put("delete_group sends the receipts of the group and of the member it had",
                    again.equals(OK) ? gone(dropped, List.of(group, member)) : "MEMBER_" + again);
        } catch (StatusRuntimeException e) {
            outcomes.put("the group steps", "ABORTED_" + e.getStatus().getCode().name());
        } finally {
            if (!deleted) {
                Acted dropped = act("delete_group", DeleteGroupRequest.newBuilder().setGroupId(groupId).build(), "");
                outcomes.put("the group the run made is deleted",
                        dropped.failure() == null ? OK : "LEFT_BEHIND_" + dropped.failure());
            }
        }
    }

    /**
     * Judges an action that added a member to a group: a result, then one
     * receipt that names the member, with the revision Fetch sends for it
     * or, when Confluence did not serve the member in time, with a warning
     * and no revision. Waits until Fetch serves the member.
     */
    private String joined(Acted acted, EntityRef member) throws InterruptedException {
        if (acted.failure() != null) {
            return "FAILED_" + acted.failure();
        }
        WriteReceipt receipt = acted.receipt();
        if (receipt == null || acted.frames().size() != 2) {
            return "FRAMES_" + acted.frames().size();
        }
        if (!receipt.getEntity().equals(member)) {
            return "OTHER_ENTITY";
        }
        int waited = served(member, true);
        notes.add("Fetch served the added member " + (waited < 0 ? "not within 60 s" : "after " + waited + " s"));
        if (waited < 0) {
            return "NOT_SERVED";
        }
        if (receipt.getRevisionId().isEmpty()) {
            notes.add("the receipt of add_group_member had no revision and " + receipt.getWarningsCount()
                    + " warning(s)");
            return receipt.getWarningsCount() > 0 ? OK : "NO_REVISION";
        }
        return receipt.getRevisionId().equals(read(member).getRevisionId()) ? OK : "OTHER_REVISION";
    }

    /**
     * Judges an action that deleted entities: a result, then one receipt
     * with no revision for each of them and for nothing else. Waits until
     * Fetch finds none of them.
     */
    private String gone(Acted acted, List<EntityRef> expected) throws InterruptedException {
        String receipts = deletes(acted, expected);
        if (!receipts.equals(OK)) {
            return receipts;
        }
        for (EntityRef ref : expected) {
            int waited = served(ref, false);
            notes.add("Fetch no longer served the " + ref.getKind() + " "
                    + (waited < 0 ? "not within 60 s" : "after " + waited + " s"));
            if (waited < 0) {
                return "STILL_READ_OF_" + ref.getKind().toUpperCase(Locale.ROOT);
            }
        }
        return OK;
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

    /** Whether the frames of an action are a result, then one receipt with no revision for each entity. */
    private static String deletes(Acted acted, List<EntityRef> expected) {
        if (acted.failure() != null) {
            return "FAILED_" + acted.failure();
        }
        List<WriteReceipt> receipts = acted.frames().stream().skip(1).filter(InvokeActionResponse::hasReceipt)
                .map(InvokeActionResponse::getReceipt).toList();
        if (acted.frames().isEmpty() || !acted.frames().getFirst().hasResult()
                || receipts.size() != acted.frames().size() - 1) {
            return "FRAMES_" + acted.frames().size();
        }
        Set<EntityRef> named = new HashSet<>();
        receipts.forEach(receipt -> named.add(receipt.getEntity()));
        if (!named.equals(Set.copyOf(expected)) || receipts.stream().anyMatch(r -> !r.getRevisionId().isEmpty())) {
            Set<String> kinds = new TreeSet<>();
            receipts.forEach(r -> kinds.add((r.getRevisionId().isEmpty() ? "-" : "") + r.getEntity().getKind()));
            return "RECEIPTS " + kinds;
        }
        return OK;
    }

    /**
     * Reads an entity once a second until Fetch serves it, or no longer does.
     *
     * @param present whether to wait for the entity to be served
     * @return the seconds waited; -1 when the state did not come within a minute
     */
    private int served(EntityRef ref, boolean present) throws InterruptedException {
        for (int waited = 0; waited <= 60; waited++) {
            boolean read;
            try {
                read(ref);
                read = true;
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    throw e;
                }
                read = false;
            }
            if (read == present) {
                return waited;
            }
            TimeUnit.SECONDS.sleep(1);
        }
        return -1;
    }

    /** Makes, changes and deletes a space role: each action answers its result alone. */
    private void ownRole() throws InterruptedException {
        // Confluence refuses a role name as long as the run's own name.
        String name = "pa-" + run.substring(run.length() - 6);
        List<String> permissions = results("list_space_permissions", ListSpacePermissionsRequest.getDefaultInstance(),
                ListSpacePermissionsResponse.class).stream().map(listed -> listed.getPermission().getId()).limit(1)
                .toList();
        Acted created = act("create_space_role", CreateSpaceRoleRequest.newBuilder().setName(name)
                .setDescription("live action run").addAllSpacePermissions(permissions).build(), "");
        outcomes.put("create_space_role answers its result and no receipt", resultOnly(created));
        CreateSpaceRoleResponse made = created.result(CreateSpaceRoleResponse.class);
        if (made == null || made.getRole().getId().isEmpty()) {
            return;
        }
        String id = made.getRole().getId();
        outcomes.put("update_space_role answers its result and no receipt", resultOnly(act("update_space_role",
                UpdateSpaceRoleRequest.newBuilder().setId(id).setName(name).setDescription("live action run, edited")
                        .addAllSpacePermissions(made.getRole().getSpacePermissionsList()).build(), "")));
        DeleteSpaceRoleRequest delete = DeleteSpaceRoleRequest.newBuilder().setId(id).build();
        Acted dropped = act("delete_space_role", delete, "");
        for (int attempt = 0; attempt < 6 && dropped.failure() != null; attempt++) {
            // The task of the update may still hold the role.
            TimeUnit.SECONDS.sleep(5);
            dropped = act("delete_space_role", delete, "");
        }
        outcomes.put("delete_space_role answers its result and no receipt", resultOnly(dropped));
        String listed = "STILL_LISTED";
        for (int waited = 0; waited < 30 && !listed.equals(OK); waited++) {
            listed = results("list_space_roles", ListSpaceRolesRequest.getDefaultInstance(),
                    ListSpaceRolesResponse.class).stream().anyMatch(role -> role.getRole().getId().equals(id))
                            ? "STILL_LISTED" : OK;
            if (!listed.equals(OK)) {
                TimeUnit.SECONDS.sleep(2);
            }
        }
        outcomes.put("the space role the run made is gone", listed);
    }

    private static SetSpaceRoleAssignmentsRequest assignments(String spaceId, SpaceRoleAssignment assignment) {
        return SetSpaceRoleAssignmentsRequest.newBuilder().setSpaceId(spaceId).addAssignments(assignment).build();
    }

    /** The results of an action that reads, in the order they came; a failure is noted and ends them. */
    private <R extends Message> List<R> results(String actionId, Message request, Class<R> type) {
        List<R> results = new ArrayList<>();
        try {
            platform.connector().withDeadlineAfter(2, TimeUnit.MINUTES)
                    .invokeAction(request(actionId, request, "")).forEachRemaining(frame -> {
                        try {
                            results.add(frame.getResult().unpack(type));
                        } catch (InvalidProtocolBufferException e) {
                            throw new IllegalStateException(e);
                        }
                    });
        } catch (StatusRuntimeException e) {
            notes.add(actionId + " ended " + e.getStatus().getCode().name());
        }
        return results;
    }

    /** The direct permissions of an item, read through the action of the rpc that lists them. */
    private List<ContentPermission> listed(ContentRef content) {
        List<ContentPermission> permissions = new ArrayList<>();
        try {
            platform.connector().withDeadlineAfter(2, TimeUnit.MINUTES).invokeAction(request(
                    "list_content_permissions",
                    ListContentPermissionsRequest.newBuilder().setContent(content).build(), ""))
                    .forEachRemaining(frame -> {
                        try {
                            permissions.add(frame.getResult().unpack(ListContentPermissionsResponse.class)
                                    .getPermission());
                        } catch (InvalidProtocolBufferException e) {
                            throw new IllegalStateException(e);
                        }
                    });
        } catch (StatusRuntimeException e) {
            notes.add("list_content_permissions ended " + e.getStatus().getCode().name());
        }
        return permissions;
    }

    /** Permissions as their operation and kind of principal, the caller's marked; no ids. */
    private static List<String> described(List<ContentPermission> permissions, String caller) {
        return permissions.stream().map(permission -> permission.getOperation().name()
                .substring("CONTENT_PERMISSION_OPERATION_".length()).toLowerCase(Locale.ROOT) + "/"
                + permission.getPrincipal().getPrincipalType().name()
                        .substring("CONTENT_PERMISSION_PRINCIPAL_TYPE_".length()).toLowerCase(Locale.ROOT)
                + (permission.getPrincipal().getPrincipalId().equals(caller) ? "/caller" : "")).sorted().toList();
    }

    /** One pass of the space with security: the revision each access entity is sent with against its receipt's. */
    private String securedPass(Map<EntityRef, String> held) {
        Map<EntityRef, String> sent = new HashMap<>();
        Set<String> kinds = new TreeSet<>();
        held.keySet().forEach(ref -> kinds.add(ref.getKind()));
        try {
            platform.connector().withDeadlineAfter(30, TimeUnit.MINUTES).extract(ExtractRequest.newBuilder()
                    .setConnection(platform.context(connectionId)).setIncludeSecurity(true).addAllKinds(kinds)
                    .build()).forEachRemaining(response -> {
                        if (response.getEvent().hasChange()) {
                            Entity entity = response.getEvent().getChange().getEntity();
                            sent.put(entity.getRef(), entity.getRevisionId());
                        }
                    });
        } catch (StatusRuntimeException e) {
            return "PASS_" + e.getStatus().getCode().name();
        }
        Set<String> other = new TreeSet<>();
        held.forEach((ref, revision) -> {
            if (!revision.equals(sent.get(ref))) {
                other.add((sent.containsKey(ref) ? "OTHER_REVISION_OF_" : "NOT_SENT_")
                        + ref.getKind().toUpperCase(Locale.ROOT));
            }
        });
        return held.isEmpty() ? "NOTHING_HELD" : other.isEmpty() ? OK : String.join(" ", other);
    }

    /** A receipt's entity must be of a kind and have a native id that starts with its owner. */
    private EntityRef under(String label, EntityRef ref, String kind, String owner) {
        if (ref != null && OK.equals(outcomes.get(label))
                && !(ref.getKind().equals(kind) && ref.getNativeId().startsWith(owner))) {
            outcomes.put(label, "OTHER_ENTITY");
        }
        return ref;
    }

    /** A change must give the entity another revision than it had. */
    private void another(String label, String before, EntityRef ref) {
        if (OK.equals(outcomes.get(label)) && before != null && before.equals(revisions.get(ref))) {
            outcomes.put(label, "SAME_REVISION");
        }
    }

    private static String resultOnly(Acted acted) {
        return acted.failure() != null ? "FAILED_" + acted.failure()
                : acted.frames().size() == 1 && acted.frames().getFirst().hasResult() ? OK
                : "FRAMES_" + acted.frames().size();
    }

    /** One pass of the space: the revision each written entity is sent with against the one Fetch sent. */
    private String pass() throws InterruptedException {
        Map<EntityRef, Entity> sent = new HashMap<>();
        List<String> missing = new ArrayList<>();
        // A listing can lag a write by a few seconds.
        for (int attempt = 1; attempt <= 3; attempt++) {
            sent.clear();
            try {
                platform.connector().withDeadlineAfter(30, TimeUnit.MINUTES).extract(ExtractRequest.newBuilder()
                        .setConnection(platform.context(connectionId)).build()).forEachRemaining(response -> {
                            if (response.getEvent().hasChange()) {
                                Entity entity = response.getEvent().getChange().getEntity();
                                sent.put(entity.getRef(), entity);
                            }
                        });
            } catch (StatusRuntimeException e) {
                return "PASS_" + e.getStatus().getCode().name();
            }
            missing.clear();
            revisions.forEach((ref, revision) -> {
                Entity entity = sent.get(ref);
                if (entity == null) {
                    missing.add("the " + what(ref) + " of [" + roles.get(ref) + "] is not sent");
                } else if (!revision.equals(entity.getRevisionId())) {
                    missing.add("the " + what(ref) + " of [" + roles.get(ref) + "] "
                            + differing(envelopes.get(ref), entity));
                }
            });
            if (missing.isEmpty()) {
                return OK;
            }
            TimeUnit.SECONDS.sleep(10);
        }
        return "OTHER_REVISION " + missing;
    }

    /** Makes a small attachment on a page through Write; null, with an outcome, when it is not made. */
    private EntityRef upload(EntityRef page) {
        drift();
        String label = "an attachment is made through Write for the attachment actions";
        byte[] bytes = new byte[4096];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 7 + i / 251);
        }
        try {
            WriteResponse answer = WriteCalls.send(platform.connectorAsync(),
                    WriteRequest.newBuilder().setHeader(WriteHeader.newBuilder().setWriteId("attach").setRunId(run)
                            .setConnection(platform.context(connectionId))
                            .setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(page)
                            .setPatch(Any.pack(UploadAttachmentHeader.newBuilder().setFileName(run + ".bin")
                                    .build()))
                            .setContent(Content.newBuilder().setMediaType("application/octet-stream")
                                    .setSizeBytes(bytes.length))).build(),
                    WriteRequest.newBuilder().setChunk(WriteContentChunk.newBuilder().setWriteId("attach")
                            .setData(ByteString.copyFrom(bytes))).build(),
                    WriteRequest.newBuilder().setEnd(WriteContentEnd.newBuilder().setWriteId("attach")
                            .setSha256(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                                    .digest(bytes)))).build())
                    .get(10, TimeUnit.MINUTES).get("attach");
            if (answer == null || !answer.hasAck()) {
                outcomes.put(label, answer == null ? "UNANSWERED" : "REFUSED_" + answer.getError().getCode());
                return null;
            }
            outcomes.put(label, OK);
            revisions.put(answer.getAck().getEntity(), answer.getAck().getRevisionId());
            roles.put(answer.getAck().getEntity(), label);
            last = "the Write of an attachment";
            return answer.getAck().getEntity();
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            outcomes.put(label, "FAILED_" + e.getClass().getSimpleName());
            return null;
        }
    }

    // ======================================================================
    // CALLS
    // ======================================================================

    private Acted act(String actionId, Message request, String key) {
        return act(request(actionId, request, key));
    }

    private Acted act(InvokeActionRequest request) {
        drift();
        actions++;
        List<InvokeActionResponse> frames = new ArrayList<>();
        try {
            platform.connector().withDeadlineAfter(5, TimeUnit.MINUTES).invokeAction(request)
                    .forEachRemaining(frames::add);
            last = request.getCustomActionId();
            return new Acted(frames, null);
        } catch (StatusRuntimeException e) {
            return new Acted(frames, e.getStatus().getCode().name());
        }
    }

    private InvokeActionRequest request(String actionId, Message request, String key) {
        return InvokeActionRequest.newBuilder().setConnection(platform.context(connectionId))
                .setCustomActionId(actionId).setRequest(Any.pack(request)).setIdempotencyKey(key).setRunId(run)
                .build();
    }

    private Entity read(EntityRef ref) {
        return platform.connector().withDeadlineAfter(5, TimeUnit.MINUTES).fetch(FetchRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setRef(ref).build()).next().getFrame().getEntity();
    }

    private void remember(EntityRef ref, Delete... deletes) {
        made.push(Map.entry(ref, List.of(deletes)));
    }

    private static Delete del(String actionId, Message request) {
        return new Delete(actionId, request);
    }

    /** An action that deletes an item the run made. */
    private record Delete(String actionId, Message request) {
    }

    /** The kind of an entity in words, for a step's label. */
    private static String what(EntityRef ref) {
        return ref.getKind().replace('_', ' ');
    }

    private PropertyValue value(int step) {
        return PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(PropertyEntry.newBuilder().setKey("run")
                        .setValue(PropertyValue.newBuilder().setStringValue(run)))
                .addEntries(PropertyEntry.newBuilder().setKey("step")
                        .setValue(PropertyValue.newBuilder().setIntegerValue(step)))).build();
    }

    private static Map<String, PropertyValue> entries(PropertyValue object) {
        Map<String, PropertyValue> entries = new TreeMap<>();
        object.getObjectValue().getEntriesList().forEach(entry -> entries.put(entry.getKey(), entry.getValue()));
        return entries;
    }

    private static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }
}
