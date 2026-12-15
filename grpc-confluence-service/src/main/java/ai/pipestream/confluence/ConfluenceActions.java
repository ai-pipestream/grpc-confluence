package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddContentPermissionsRequest;
import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.AddLabelsResponse;
import ai.pipestream.confluence.v1.AddSpacePermissionRequest;
import ai.pipestream.confluence.v1.BulkAssignSpaceRolesRequest;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessRequest;
import ai.pipestream.confluence.v1.BulkTransitionSpaceSelection;
import ai.pipestream.confluence.v1.BulkTransitionSpaceTarget;
import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.CopyPageResponse;
import ai.pipestream.confluence.v1.CreateBlogPostResponse;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateContentPropertyResponse;
import ai.pipestream.confluence.v1.CreateDatabaseResponse;
import ai.pipestream.confluence.v1.CreateFolderResponse;
import ai.pipestream.confluence.v1.CreateFooterCommentResponse;
import ai.pipestream.confluence.v1.CreateGroupResponse;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentResponse;
import ai.pipestream.confluence.v1.CreatePageResponse;
import ai.pipestream.confluence.v1.CreateSmartLinkResponse;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyResponse;
import ai.pipestream.confluence.v1.CreateSpaceResponse;
import ai.pipestream.confluence.v1.CreateWhiteboardResponse;
import ai.pipestream.confluence.v1.DeleteAttachmentRequest;
import ai.pipestream.confluence.v1.DeleteBlogPostRequest;
import ai.pipestream.confluence.v1.DeleteContentPermissionsRequest;
import ai.pipestream.confluence.v1.DeleteContentPropertyRequest;
import ai.pipestream.confluence.v1.DeleteContentVersionRequest;
import ai.pipestream.confluence.v1.DeleteDatabaseRequest;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeleteFooterCommentRequest;
import ai.pipestream.confluence.v1.DeleteGroupRequest;
import ai.pipestream.confluence.v1.DeleteInlineCommentRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeleteSmartLinkRequest;
import ai.pipestream.confluence.v1.DeleteSpacePropertyRequest;
import ai.pipestream.confluence.v1.DeleteWhiteboardRequest;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.MovePageRequest;
import ai.pipestream.confluence.v1.PublishBlueprintDraftResponse;
import ai.pipestream.confluence.v1.RedactBlogPostRequest;
import ai.pipestream.confluence.v1.RedactPageRequest;
import ai.pipestream.confluence.v1.RemoveContentStateRequest;
import ai.pipestream.confluence.v1.RemoveGroupMemberRequest;
import ai.pipestream.confluence.v1.RemoveLabelRequest;
import ai.pipestream.confluence.v1.RemoveSpacePermissionRequest;
import ai.pipestream.confluence.v1.RestoreContentVersionRequest;
import ai.pipestream.confluence.v1.SetContentPermissionsRequest;
import ai.pipestream.confluence.v1.SetContentStateRequest;
import ai.pipestream.confluence.v1.SetRestrictionStateRequest;
import ai.pipestream.confluence.v1.SetSpaceCustomContentPermissionsRequest;
import ai.pipestream.confluence.v1.SetSpaceRoleAssignmentsRequest;
import ai.pipestream.confluence.v1.Task;
import ai.pipestream.confluence.v1.UpdateAttachmentPropertiesRequest;
import ai.pipestream.confluence.v1.UpdateBlogPostRequest;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdateFooterCommentRequest;
import ai.pipestream.confluence.v1.UpdateInlineCommentRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleRequest;
import ai.pipestream.confluence.v1.UpdateSpacePropertyRequest;
import ai.pipestream.confluence.v1.UpdateSpaceResponse;
import ai.pipestream.confluence.v1.UpdateTaskResponse;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.InvokeActionResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The custom actions of the connector platform: one for each rpc of
 * {@code ConfluenceService} that reads and for each rpc that changes
 * Confluence whose written entities are known ({@link #WRITES},
 * {@link #NO_ENTITY}, {@link #ACCESS}, {@link #TASKS}, {@link #TRANSITIONS}), named after the rpc, with
 * the rpc's request and
 * response messages as its types. An action runs the rpc's own handler for
 * the site of the connection.
 */
final class ConfluenceActions {

    /** The rpcs a generic action of the platform serves, by that action; never custom actions. */
    static final Map<String, String> GENERIC = Map.of(
            "Sync", "Extract",
            "ProbeConnection", "Probe",
            "UploadAttachment", "Write",
            "Mutate", "Write");

    /**
     * The rpcs that change Confluence. One is a custom action when
     * {@link #WRITES}, {@link #NO_ENTITY}, {@link #ACCESS}, {@link #TASKS} or
     * {@link #TRANSITIONS} has it.
     */
    static final Set<String> MUTATING = Set.of(
            "CreatePage", "UpdatePage", "DeletePage", "UpdatePageTitle", "CopyPage", "CopyPageHierarchy",
            "ArchivePages", "CreateBlogPost", "UpdateBlogPost", "DeleteBlogPost", "CreateFooterComment",
            "UpdateFooterComment", "DeleteFooterComment", "CreateInlineComment", "UpdateInlineComment",
            "DeleteInlineComment", "CreateCustomContent", "UpdateCustomContent", "DeleteCustomContent",
            "CreateDatabase", "DeleteDatabase", "CreateFolder", "DeleteFolder", "CreateWhiteboard",
            "DeleteWhiteboard", "CreateSmartLink", "DeleteSmartLink", "DeleteAttachment", "CreateSpace",
            "DeleteSpace", "UpdateTask",
            "CreateContentProperty", "UpdateContentProperty", "DeleteContentProperty", "CreateSpaceProperty",
            "UpdateSpaceProperty", "DeleteSpaceProperty", "SetAppProperty", "DeleteAppProperty",
            "AddLabels", "RemoveLabel",
            "AddContentPermissions", "SetContentPermissions", "DeleteContentPermissions", "SetRestrictionState",
            "SetContentClassificationLevel", "ResetContentClassificationLevel",
            "UpdateSpaceDefaultClassificationLevel", "DeleteSpaceDefaultClassificationLevel",
            "CreateSpaceRole", "UpdateSpaceRole", "DeleteSpaceRole", "SetSpaceRoleAssignments",
            "GenerateSpacePermissionTransitionCombinations", "BulkAssignSpaceRoles", "BulkRemoveSpaceAccess",
            "InviteByEmail",
            "CreateGroup", "DeleteGroup", "AddGroupMember", "RemoveGroupMember",
            "RedactPage", "RedactBlogPost",
            "EnableAdminKey", "DisableAdminKey",
            "SetContentState", "RemoveContentState",
            "MovePage", "DeletePageTree", "RestoreContentVersion", "DeleteContentVersion",
            "UpdateAttachmentProperties",
            "UpdateSpace", "UpdateSpaceSettings", "AddSpaceLabels", "RemoveSpaceLabel", "AddSpacePermission",
            "SetSpaceCustomContentPermissions", "RemoveSpacePermission",
            "AddWatcher", "RemoveWatcher", "CreateContentTemplate", "UpdateContentTemplate",
            "DeleteContentTemplate", "CreateRelation", "DeleteRelation", "CreateUserProperty",
            "UpdateUserProperty", "DeleteUserProperty", "PublishBlueprintDraft", "SetAuditRetentionPeriod",
            "CreateAuditRecord", "SelectLookAndFeel", "UpdateCustomLookAndFeel", "ResetCustomLookAndFeel",
            "SetSpaceTheme", "ResetSpaceTheme");

    /**
     * One entity an rpc wrote.
     *
     * @param kind the entity's kind, one Fetch reads by id
     * @param id the entity's id
     * @param deleted whether the rpc deleted it
     */
    record Written(String kind, String id, boolean deleted) {
    }

    /** What a changing rpc wrote, read from its request, its response and what was read before it ran. */
    private interface Writes {
        List<Written> of(Message request, Message response, Named named);
    }

    /** What the connector reads from Confluence before an rpc of the write table runs. */
    interface Lookup {

        /**
         * The kind of a content item.
         *
         * @param contentId the item's id
         * @return the kind, one Fetch reads by id
         * @throws InterruptedException when the calling thread is interrupted
         * @throws io.grpc.StatusRuntimeException NOT_FOUND for an id Confluence does not
         *         know, FAILED_PRECONDITION for a kind Fetch does not read by id
         */
        String contentKind(String contentId) throws InterruptedException;

        /**
         * The id of a space.
         *
         * @param spaceKey the space's key
         * @return the id
         * @throws InterruptedException when the calling thread is interrupted
         * @throws io.grpc.StatusRuntimeException NOT_FOUND for a key Confluence does not know
         */
        String spaceId(String spaceKey) throws InterruptedException;

        /**
         * The id of the label of a name on a page or blog post.
         *
         * @param ownerKind {@code page} or {@code blog_post}
         * @param contentId the item's id
         * @param name the label's name
         * @return the label's id; empty when the item has no label of that name
         * @throws InterruptedException when the calling thread is interrupted
         */
        String labelId(String ownerKind, String contentId, String name) throws InterruptedException;

        /**
         * The members of a group.
         *
         * @param groupId the group's id
         * @return the native id of the {@code group_member} entity of each member
         * @throws InterruptedException when the calling thread is interrupted
         * @throws io.grpc.StatusRuntimeException NOT_FOUND for a group Confluence does not know
         */
        List<String> groupMembers(String groupId) throws InterruptedException;

        /**
         * The spaces of the connection: every space Confluence shows its
         * credentials, or those of its allowlist.
         *
         * @return the spaces
         * @throws InterruptedException when the calling thread is interrupted
         */
        List<InScope> spaces() throws InterruptedException;
    }

    /**
     * One space of a connection.
     *
     * @param id the space's id
     * @param key the space's key
     * @param personal whether it is a user's personal space
     */
    record InScope(String id, String key, boolean personal) {
    }

    /**
     * What the request of an rpc names, as read before the rpc ran.
     *
     * @param contentKind the kind of the content item the request names by id alone; empty when it names none
     * @param labelId the id of the label the request names by its name; empty when it names none
     *        or the item has no such label
     * @param members the native ids of the members of the group the request deletes; empty when it deletes none
     */
    record Named(String contentKind, String labelId, List<String> members) {

        /** A request whose entities the write table names without a read. */
        static final Named NOTHING = new Named("", "");

        /**
         * What a request names that is no group.
         *
         * @param contentKind the kind of the content item the request names by id alone
         * @param labelId the id of the label the request names by its name
         */
        Named(String contentKind, String labelId) {
            this(contentKind, labelId, List.of());
        }
    }

    /**
     * The changing rpcs that write entities of a kind Fetch reads by id,
     * with the entities each wrote, the one the rpc is named for first.
     * What an rpc copies along with it (the attachments, labels and
     * properties of a copied page) is not named.
     */
    private static final Map<String, Writes> WRITES = writes();

    /**
     * The kind of a write table entry whose rpc names a content item by id
     * alone; {@link #change} puts the item's kind in its place.
     */
    private static final String CONTENT = "content";

    /** The rpcs of the write table that name the content item they change by id alone, of whatever kind. */
    private static final Set<String> BY_CONTENT_ID = Set.of("SetContentState", "RemoveContentState",
            "RestoreContentVersion", "DeleteContentVersion");

    /**
     * The changing rpcs that write nothing the connector has a kind for and
     * nothing an entity's envelope carries: their actions send no receipt.
     */
    static final Set<String> NO_ENTITY = Set.of(
            "AddWatcher", "RemoveWatcher", "CreateContentTemplate", "UpdateContentTemplate",
            "DeleteContentTemplate", "CreateUserProperty", "UpdateUserProperty", "DeleteUserProperty",
            "SetAuditRetentionPeriod", "CreateAuditRecord", "SelectLookAndFeel", "UpdateCustomLookAndFeel",
            "ResetCustomLookAndFeel", "SetSpaceTheme", "ResetSpaceTheme", "UpdateSpaceSettings",
            "CreateRelation", "DeleteRelation", "AddSpaceLabels", "RemoveSpaceLabel", "SetAppProperty",
            "DeleteAppProperty", "CreateCustomContent", "UpdateCustomContent", "DeleteCustomContent",
            "CreateSpaceRole", "UpdateSpaceRole", "DeleteSpaceRole",
            "GenerateSpacePermissionTransitionCombinations");

    /**
     * The changing rpcs that rewrite the access control of the item or
     * space their request names. What each wrote is found by reading the
     * owner's access control before and after the rpc.
     */
    static final Set<String> ACCESS = Set.of("AddContentPermissions", "SetContentPermissions",
            "DeleteContentPermissions", "SetRestrictionState", "AddSpacePermission", "RemoveSpacePermission",
            "SetSpaceCustomContentPermissions", "SetSpaceRoleAssignments");

    /**
     * The changing rpcs Confluence runs as a background task and answers
     * with the task's id. Their actions wait for the task to end, and what
     * each wrote is found in the content tree ({@link ConfluenceTreeAction}).
     */
    static final Set<String> TASKS = Set.of("CopyPageHierarchy", "ArchivePages", "DeletePageTree", "DeleteSpace");

    /**
     * The changing rpcs that rewrite the access control of the spaces
     * their request selects, in a background task of Confluence. Their
     * actions wait for the task ({@link ConfluenceTransition}), and what
     * each wrote is found by reading the access control of each selected
     * space of the connection before the rpc and after the task.
     */
    static final Set<String> TRANSITIONS = Set.of("BulkAssignSpaceRoles", "BulkRemoveSpaceAccess");

    /**
     * The rpcs of {@link #WRITES} that delete one item of the content tree.
     * Confluence moves or deletes what is under that item, so their actions
     * also send the receipts of those items ({@link ConfluenceTreeAction}).
     */
    static final Set<String> PARENTS = Set.of("DeletePage", "DeleteFolder", "DeleteWhiteboard", "DeleteDatabase",
            "DeleteSmartLink");

    private static final Map<String, MethodDescriptor<?, ?>> METHODS = methods();

    /**
     * The changing rpcs whose actions send a receipt.
     *
     * @return the names of the rpcs of the write table, of {@link #ACCESS},
     *         of {@link #TASKS} and of {@link #TRANSITIONS}
     */
    static Set<String> receipted() {
        Set<String> receipted = new HashSet<>(WRITES.keySet());
        receipted.addAll(ACCESS);
        receipted.addAll(TASKS);
        receipted.addAll(TRANSITIONS);
        return Set.copyOf(receipted);
    }

    private ConfluenceActions() {
    }

    private static Map<String, MethodDescriptor<?, ?>> methods() {
        Map<String, MethodDescriptor<?, ?>> methods = new LinkedHashMap<>();
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            boolean writes = WRITES.containsKey(rpc) || NO_ENTITY.contains(rpc) || ACCESS.contains(rpc)
                    || TASKS.contains(rpc) || TRANSITIONS.contains(rpc);
            if (GENERIC.containsKey(rpc) || MUTATING.contains(rpc) && !writes) {
                continue;
            }
            if (!method.getType().clientSendsOneMessage()) {
                throw new IllegalStateException("rpc " + rpc + " takes a stream and is no custom action:"
                        + " name the generic action that serves it in ConfluenceActions.GENERIC");
            }
            if (writes && (!MUTATING.contains(rpc) || method.getType() != MethodDescriptor.MethodType.UNARY)) {
                throw new IllegalStateException("rpc " + rpc + " must be a unary rpc of MUTATING to send receipts");
            }
            methods.put(id(rpc), method);
        }
        return Map.copyOf(methods);
    }

    private static Map<String, Writes> writes() {
        Map<String, Writes> writes = new LinkedHashMap<>();
        creates(writes);
        updates(writes);
        labelsAndProperties(writes);
        deletes(writes);
        return Map.copyOf(writes);
    }

    /** The rpcs that create an entity. */
    private static void creates(Map<String, Writes> writes) {
        created(writes, "CreatePage", "page", CreatePageResponse.class, r -> r.getPage().getId());
        created(writes, "CopyPage", "page", CopyPageResponse.class, r -> r.getPage().getId());
        created(writes, "PublishBlueprintDraft", "page", PublishBlueprintDraftResponse.class,
                r -> r.getPage().getId());
        created(writes, "CreateBlogPost", "blog_post", CreateBlogPostResponse.class, r -> r.getBlogPost().getId());
        created(writes, "CreateFooterComment", "comment", CreateFooterCommentResponse.class,
                r -> r.getComment().getId());
        writes.put("CreateInlineComment", (asked, answered, named) -> {
            CreateInlineCommentRequest request = (CreateInlineCommentRequest) asked;
            List<Written> written = new ArrayList<>();
            written.add(new Written("comment", ((CreateInlineCommentResponse) answered).getComment().getId(), false));
            // A comment on a selection puts its marker into the body of the page or blog post.
            if (request.hasSelection() && request.getParentCommentId().isEmpty()) {
                if (!request.getPageId().isEmpty()) {
                    written.add(new Written("page", request.getPageId(), false));
                } else if (!request.getBlogPostId().isEmpty()) {
                    written.add(new Written("blog_post", request.getBlogPostId(), false));
                }
            }
            return List.copyOf(written);
        });
        created(writes, "CreateDatabase", "database", CreateDatabaseResponse.class, r -> r.getDatabase().getId());
        created(writes, "CreateFolder", "folder", CreateFolderResponse.class, r -> r.getFolder().getId());
        created(writes, "CreateWhiteboard", "whiteboard", CreateWhiteboardResponse.class,
                r -> r.getWhiteboard().getId());
        created(writes, "CreateSmartLink", "smart_link", CreateSmartLinkResponse.class,
                r -> r.getSmartLink().getId());
        created(writes, "CreateSpace", ConfluenceKinds.SPACE, CreateSpaceResponse.class, r -> r.getSpace().getId());
        created(writes, "CreateGroup", "group", CreateGroupResponse.class, r -> r.getGroup().getId());
    }

    /** The rpcs that change an entity. */
    private static void updates(Map<String, Writes> writes) {
        // A task is a mark in the body of its page or blog post; no pass sends the task itself.
        writes.put("UpdateTask", (asked, answered, named) -> {
            Task task = ((UpdateTaskResponse) answered).getTask();
            if (!task.getPageId().isEmpty()) {
                return List.of(new Written("page", task.getPageId(), false));
            }
            return task.getBlogPostId().isEmpty() ? List.of()
                    : List.of(new Written("blog_post", task.getBlogPostId(), false));
        });
        named(writes, "AddGroupMember", "group_member", AddGroupMemberRequest.class,
                request -> member(request.getGroupId(), request.getAccountId()), false);
        named(writes, "RemoveGroupMember", "group_member", RemoveGroupMemberRequest.class,
                request -> member(request.getGroupId(), request.getAccountId()), true);
        created(writes, "UpdateSpace", ConfluenceKinds.SPACE, UpdateSpaceResponse.class, r -> r.getSpace().getId());
        named(writes, "UpdatePage", "page", UpdatePageRequest.class, UpdatePageRequest::getId, false);
        named(writes, "UpdatePageTitle", "page", UpdatePageTitleRequest.class, UpdatePageTitleRequest::getId, false);
        named(writes, "MovePage", "page", MovePageRequest.class, MovePageRequest::getPageId, false);
        named(writes, "RedactPage", "page", RedactPageRequest.class, RedactPageRequest::getId, false);
        named(writes, "UpdateBlogPost", "blog_post", UpdateBlogPostRequest.class, UpdateBlogPostRequest::getId,
                false);
        named(writes, "RedactBlogPost", "blog_post", RedactBlogPostRequest.class, RedactBlogPostRequest::getId,
                false);
        named(writes, "UpdateFooterComment", "comment", UpdateFooterCommentRequest.class,
                UpdateFooterCommentRequest::getId, false);
        named(writes, "UpdateInlineComment", "comment", UpdateInlineCommentRequest.class,
                UpdateInlineCommentRequest::getId, false);
        named(writes, "UpdateAttachmentProperties", "attachment", UpdateAttachmentPropertiesRequest.class,
                UpdateAttachmentPropertiesRequest::getAttachmentId, false);
        named(writes, "SetContentState", CONTENT, SetContentStateRequest.class,
                SetContentStateRequest::getContentId, false);
        named(writes, "RemoveContentState", CONTENT, RemoveContentStateRequest.class,
                RemoveContentStateRequest::getContentId, false);
        named(writes, "RestoreContentVersion", CONTENT, RestoreContentVersionRequest.class,
                RestoreContentVersionRequest::getContentId, false);
        // The delete of an old version gives the versions after it, the current one too, another number.
        named(writes, "DeleteContentVersion", CONTENT, DeleteContentVersionRequest.class,
                DeleteContentVersionRequest::getContentId, false);
    }

    /** The rpcs that write labels and properties. */
    private static void labelsAndProperties(Map<String, Writes> writes) {
        writes.put("AddLabels", (asked, answered, named) -> {
            AddLabelsRequest request = (AddLabelsRequest) asked;
            Set<String> names = new HashSet<>();
            request.getLabelsList().forEach(label -> names.add(label.getName()));
            List<Written> written = new ArrayList<>();
            // Confluence answers every label of the item: the ones the request names are the ones written.
            for (Label label : ((AddLabelsResponse) answered).getLabelsList()) {
                if (names.contains(label.getName())) {
                    written.add(new Written("label", ConfluenceEntities.labelId(named.contentKind(),
                            request.getContentId(), label.getId()), false));
                }
            }
            return List.copyOf(written);
        });
        writes.put("RemoveLabel", (asked, answered, named) -> named.labelId().isEmpty() ? List.of()
                : List.of(new Written("label", ConfluenceEntities.labelId(named.contentKind(),
                        ((RemoveLabelRequest) asked).getContentId(), named.labelId()), true)));
        writes.put("CreateContentProperty", (asked, answered, named) -> List.of(new Written("content_property",
                ConfluenceEntities.propertyId(named.contentKind(),
                        ((CreateContentPropertyRequest) asked).getContent().getId(),
                        ((CreateContentPropertyResponse) answered).getProperty().getId()), false)));
        writes.put("UpdateContentProperty", (asked, answered, named) -> {
            UpdateContentPropertyRequest request = (UpdateContentPropertyRequest) asked;
            return List.of(new Written("content_property", ConfluenceEntities.propertyId(named.contentKind(),
                    request.getContent().getId(), request.getPropertyId()), false));
        });
        writes.put("DeleteContentProperty", (asked, answered, named) -> {
            DeleteContentPropertyRequest request = (DeleteContentPropertyRequest) asked;
            return List.of(new Written("content_property", ConfluenceEntities.propertyId(named.contentKind(),
                    request.getContent().getId(), request.getPropertyId()), true));
        });
        writes.put("CreateSpaceProperty", (asked, answered, named) -> List.of(new Written("space_property",
                ConfluenceEntities.propertyId(ConfluenceKinds.SPACE,
                        ((CreateSpacePropertyRequest) asked).getSpaceId(),
                        ((CreateSpacePropertyResponse) answered).getProperty().getId()), false)));
        named(writes, "UpdateSpaceProperty", "space_property", UpdateSpacePropertyRequest.class,
                r -> ConfluenceEntities.propertyId(ConfluenceKinds.SPACE, r.getSpaceId(), r.getPropertyId()), false);
        named(writes, "DeleteSpaceProperty", "space_property", DeleteSpacePropertyRequest.class,
                r -> ConfluenceEntities.propertyId(ConfluenceKinds.SPACE, r.getSpaceId(), r.getPropertyId()), true);
    }

    /** The rpcs that delete an entity. */
    private static void deletes(Map<String, Writes> writes) {
        // The members of a group go with it: each was an entity of its own.
        writes.put("DeleteGroup", (asked, answered, named) -> {
            List<Written> written = new ArrayList<>();
            written.add(new Written("group", ((DeleteGroupRequest) asked).getGroupId(), true));
            named.members().forEach(member -> written.add(new Written("group_member", member, true)));
            return List.copyOf(written);
        });
        named(writes, "DeletePage", "page", DeletePageRequest.class, DeletePageRequest::getId, true);
        named(writes, "DeleteBlogPost", "blog_post", DeleteBlogPostRequest.class, DeleteBlogPostRequest::getId,
                true);
        named(writes, "DeleteFooterComment", "comment", DeleteFooterCommentRequest.class,
                DeleteFooterCommentRequest::getId, true);
        named(writes, "DeleteInlineComment", "comment", DeleteInlineCommentRequest.class,
                DeleteInlineCommentRequest::getId, true);
        named(writes, "DeleteDatabase", "database", DeleteDatabaseRequest.class, DeleteDatabaseRequest::getId, true);
        named(writes, "DeleteFolder", "folder", DeleteFolderRequest.class, DeleteFolderRequest::getId, true);
        named(writes, "DeleteWhiteboard", "whiteboard", DeleteWhiteboardRequest.class,
                DeleteWhiteboardRequest::getId, true);
        named(writes, "DeleteSmartLink", "smart_link", DeleteSmartLinkRequest.class, DeleteSmartLinkRequest::getId,
                true);
        named(writes, "DeleteAttachment", "attachment", DeleteAttachmentRequest.class,
                DeleteAttachmentRequest::getId, true);
    }

    /** An rpc whose response holds the entity it created or changed. */
    private static <R extends Message> void created(Map<String, Writes> writes, String rpc, String kind,
            Class<R> response, Function<R, String> id) {
        writes.put(rpc,
                (asked, answered, named) -> List.of(new Written(kind, id.apply(response.cast(answered)), false)));
    }

    /** An rpc whose request names the entity it changes or deletes. */
    private static <Q extends Message> void named(Map<String, Writes> writes, String rpc, String kind,
            Class<Q> request, Function<Q, String> id, boolean deleted) {
        writes.put(rpc,
                (asked, answered, named) -> List.of(new Written(kind, id.apply(request.cast(asked)), deleted)));
    }

    /**
     * The id of the action of an rpc.
     *
     * @param rpc the rpc's name, as {@code GetPage}
     * @return the name in lower case with underscores, as {@code get_page}
     */
    static String id(String rpc) {
        StringBuilder id = new StringBuilder();
        for (int i = 0; i < rpc.length(); i++) {
            char c = rpc.charAt(i);
            if (Character.isUpperCase(c) && i > 0) {
                id.append('_');
            }
            id.append(Character.toLowerCase(c));
        }
        return id.toString();
    }

    /**
     * The actions the connector declares, in the order of the service.
     *
     * @return one action for each rpc that reads, and one marked mutating
     *         for each rpc of {@link #WRITES}, {@link #NO_ENTITY}, {@link #ACCESS}, {@link #TASKS} and
     *         {@link #TRANSITIONS}
     */
    static List<CustomAction> declared() {
        List<CustomAction> actions = new ArrayList<>();
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            if (!METHODS.containsKey(id(rpc))) {
                continue;
            }
            actions.add(CustomAction.newBuilder()
                    .setCustomActionId(id(rpc))
                    .setDisplayName(displayName(rpc))
                    .setDescription("Runs the " + rpc + " rpc of ConfluenceService.")
                    .setMutating(MUTATING.contains(rpc))
                    .setRequestType(prototype(method.getRequestMarshaller()).getDescriptorForType().getFullName())
                    .setResponseType(prototype(method.getResponseMarshaller()).getDescriptorForType().getFullName())
                    .build());
        }
        return actions;
    }

    /**
     * The message types the declared actions take and answer.
     *
     * @return the descriptor of each request and response
     */
    static List<Descriptor> types() {
        List<Descriptor> types = new ArrayList<>();
        METHODS.values().forEach(method -> {
            types.add(prototype(method.getRequestMarshaller()).getDescriptorForType());
            types.add(prototype(method.getResponseMarshaller()).getDescriptorForType());
        });
        return types;
    }

    /**
     * The rpc of an action.
     *
     * @param actionId the id of a custom action
     * @return the rpc's method; null when the connector declares no such action
     */
    static MethodDescriptor<?, ?> method(String actionId) {
        return METHODS.get(actionId);
    }

    /**
     * Whether an action changes Confluence.
     *
     * @param method the rpc of a declared action
     * @return true for an rpc of {@link #MUTATING}
     */
    static boolean mutating(MethodDescriptor<?, ?> method) {
        return MUTATING.contains(method.getBareMethodName());
    }

    /**
     * The request of an action as the rpc's request message.
     *
     * @param method the rpc of the action
     * @param request the action's request
     * @return the message
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for another
     *         type, bytes that cannot be read, or a request that names a
     *         connection of its own
     */
    static Message request(MethodDescriptor<?, ?> method, Any request) {
        Message prototype = prototype(method.getRequestMarshaller());
        Descriptor type = prototype.getDescriptorForType();
        if (!request.getTypeUrl().endsWith("/" + type.getFullName())) {
            throw Status.INVALID_ARGUMENT.withDescription("request must be a " + type.getFullName())
                    .asRuntimeException();
        }
        Message message;
        try {
            message = prototype.getParserForType().parseFrom(request.getValue());
        } catch (InvalidProtocolBufferException e) {
            throw Status.INVALID_ARGUMENT.withDescription("request is not a readable " + type.getFullName())
                    .asRuntimeException();
        }
        FieldDescriptor connection = type.findFieldByName("connection_id");
        if (connection != null && !((String) message.getField(connection)).isEmpty()) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("request.connection_id stays empty: the call's connection is used")
                    .asRuntimeException();
        }
        return message;
    }

    /**
     * Runs one action on the calling thread and ends the call: each response
     * of the rpc is one result frame, and a failure ends the call with the
     * status of {@link ConnectorErrors}.
     *
     * @param vendor the {@code ConfluenceService} of the connection's site
     * @param method the rpc of the action
     * @param request the rpc's request, from {@link #request}
     * @param observer takes the frames and the end of the call
     * @param <Q> the rpc's request type
     * @param <R> the rpc's response type
     */
    static <Q, R> void invoke(ServerServiceDefinition vendor, MethodDescriptor<Q, R> method, Message request,
            StreamObserver<InvokeActionResponse> observer) {
        @SuppressWarnings("unchecked")
        ServerMethodDefinition<Q, R> definition =
                (ServerMethodDefinition<Q, R>) vendor.getMethod(method.getFullMethodName());
        @SuppressWarnings("unchecked")
        Q typed = (Q) request;
        AtomicReference<ConfluenceHandlers.Failure> failure = new AtomicReference<>();
        Call<Q, R> call = new Call<>(method, observer, failure);
        try {
            ScopedValue.where(ConfluenceHandlers.FAILURE_TAP, failure::set).run(() -> {
                ServerCall.Listener<Q> listener = definition.getServerCallHandler().startCall(call, new Metadata());
                listener.onMessage(typed);
                listener.onHalfClose();
            });
        } catch (RuntimeException e) {
            // A handler that has ended the call has nothing more to report.
            if (!call.closed) {
                throw e;
            }
        }
    }

    /**
     * Runs one action that changes Confluence on the calling thread.
     *
     * @param vendor the {@code ConfluenceService} of the connection's site
     * @param method the rpc of the action
     * @param request the rpc's request, from {@link #request}
     * @param named what the request names, from {@link #named}
     * @return the rpc's response as the action's result frame, and the entities the rpc wrote
     * @throws io.grpc.StatusRuntimeException when the rpc fails, with the status of {@link ConnectorErrors}
     */
    static Outcome change(ServerServiceDefinition vendor, MethodDescriptor<?, ?> method, Message request,
            Named named) {
        List<InvokeActionResponse> frames = new ArrayList<>();
        AtomicReference<Throwable> failed = new AtomicReference<>();
        invoke(vendor, method, request, new StreamObserver<>() {
            @Override
            public void onNext(InvokeActionResponse frame) {
                frames.add(frame);
            }

            @Override
            public void onError(Throwable t) {
                failed.set(t);
            }

            @Override
            public void onCompleted() {
                // The frames are read below.
            }
        });
        if (failed.get() != null) {
            throw ConnectorErrors.of(failed.get());
        }
        if (frames.size() != 1) {
            throw Status.INTERNAL.withDescription("the " + method.getBareMethodName() + " rpc answered "
                    + frames.size() + " messages").asRuntimeException();
        }
        Writes writes = WRITES.get(method.getBareMethodName());
        if (writes == null) {
            return new Outcome(frames.getFirst(), List.of());
        }
        Message response;
        try {
            response = prototype(method.getResponseMarshaller()).getParserForType()
                    .parseFrom(frames.getFirst().getResult().getValue());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(e);
        }
        List<Written> written = new ArrayList<>();
        for (Written entity : writes.of(request, response, named)) {
            written.add(entity.kind().equals(CONTENT)
                    ? new Written(named.contentKind(), entity.id(), entity.deleted()) : entity);
        }
        return new Outcome(frames.getFirst(), List.copyOf(written));
    }

    /**
     * Reads what the request of a changing rpc names and the write table
     * needs, before the rpc runs: nothing is written that no receipt could
     * name.
     *
     * @param method the rpc of the action
     * @param request the rpc's request, from {@link #request}
     * @param lookup the reads of the connection's site
     * @return what the request names; {@link Named#NOTHING} for an rpc the table names without a read
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException NOT_FOUND for a content item
     *         Confluence does not know; FAILED_PRECONDITION for an item
     *         Fetch does not read by id, and for a label or a property of an
     *         item whose labels and properties no pass reads
     */
    static Named named(MethodDescriptor<?, ?> method, Message request, Lookup lookup) throws InterruptedException {
        String rpc = method.getBareMethodName();
        if (BY_CONTENT_ID.contains(rpc)) {
            return new Named(lookup.contentKind(
                    WRITES.get(rpc).of(request, null, Named.NOTHING).getFirst().id()), "");
        }
        return switch (request) {
            case AddLabelsRequest add -> new Named(carrier(rpc, lookup.contentKind(add.getContentId())), "");
            case RemoveLabelRequest remove -> {
                String kind = carrier(rpc, lookup.contentKind(remove.getContentId()));
                yield new Named(kind, lookup.labelId(kind, remove.getContentId(), remove.getName()));
            }
            case CreateContentPropertyRequest create -> new Named(carrier(rpc, create.getContent()), "");
            case UpdateContentPropertyRequest update -> new Named(carrier(rpc, update.getContent()), "");
            case DeleteContentPropertyRequest delete -> new Named(carrier(rpc, delete.getContent()), "");
            case DeleteGroupRequest delete -> delete.getGroupId().isBlank() ? Named.NOTHING
                    : new Named("", "", lookup.groupMembers(delete.getGroupId()));
            default -> Named.NOTHING;
        };
    }

    /**
     * The item or space whose access control an rpc of {@link #ACCESS} rewrites.
     *
     * @param kind the owner as a pass names it in the ids of its access
     *        control ({@code page}, {@code blogpost}, {@code whiteboard},
     *        {@code database}, {@code folder} or {@code space})
     * @param id the id of that item or space
     */
    record Owner(String kind, String id) {
    }

    /**
     * The owner of the access control a changing rpc rewrites, read from
     * its request before the rpc runs.
     *
     * @param method the rpc of the action
     * @param request the rpc's request, from {@link #request}
     * @param lookup the reads of the connection's site
     * @return the owner; null for an rpc that is not of {@link #ACCESS}, and
     *         for a request that names no item or space, which the rpc refuses
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException NOT_FOUND for a space key
     *         Confluence does not know; FAILED_PRECONDITION for an item
     *         whose access control no pass reads
     */
    static Owner accessOwner(MethodDescriptor<?, ?> method, Message request, Lookup lookup)
            throws InterruptedException {
        String rpc = method.getBareMethodName();
        if (!ACCESS.contains(rpc)) {
            return null;
        }
        return switch (request) {
            case AddContentPermissionsRequest add -> restricted(rpc, add.getContent());
            case SetContentPermissionsRequest set -> restricted(rpc, set.getContent());
            case DeleteContentPermissionsRequest delete -> restricted(rpc, delete.getContent());
            case SetRestrictionStateRequest state -> restricted(rpc, state.getContent());
            case AddSpacePermissionRequest add -> ofSpaceKey(add.getSpaceKey(), lookup);
            case RemoveSpacePermissionRequest remove -> ofSpaceKey(remove.getSpaceKey(), lookup);
            case SetSpaceCustomContentPermissionsRequest set -> ofSpaceKey(set.getSpaceKey(), lookup);
            case SetSpaceRoleAssignmentsRequest set ->
                    set.getSpaceId().isBlank() ? null : new Owner("space", set.getSpaceId());
            default -> throw new IllegalStateException("no owner is read from the request of " + rpc);
        };
    }

    /**
     * The spaces of the connection whose access control an rpc of
     * {@link #TRANSITIONS} rewrites, read before the rpc runs.
     *
     * @param method the rpc of the action
     * @param request the rpc's request, from {@link #request}
     * @param lookup the reads of the connection's site
     * @return the spaces the request selects that the connection covers;
     *         empty for an rpc that is not of {@link #TRANSITIONS} and for
     *         a request that selects no spaces, which the rpc refuses
     * @throws InterruptedException when the calling thread is interrupted
     */
    static List<Owner> transitionOwners(MethodDescriptor<?, ?> method, Message request, Lookup lookup)
            throws InterruptedException {
        if (!TRANSITIONS.contains(method.getBareMethodName())) {
            return List.of();
        }
        BulkTransitionSpaceSelection selection = switch (request) {
            case BulkAssignSpaceRolesRequest assign -> assign.getSpaceSelection();
            case BulkRemoveSpaceAccessRequest remove -> remove.getSpaceSelection();
            default -> throw new IllegalStateException("no spaces are read from the request of "
                    + method.getBareMethodName());
        };
        Set<String> ids = new HashSet<>();
        Set<String> keys = new HashSet<>();
        for (BulkTransitionSpaceTarget space : selection.getSelectedSpacesList()) {
            if (!space.getId().isBlank()) {
                ids.add(space.getId());
            } else if (!space.getKey().isBlank()) {
                keys.add(space.getKey());
            }
        }
        Predicate<InScope> selected = switch (selection.getSpaceType()) {
            case BULK_TRANSITION_SPACE_TYPE_ALL -> space -> true;
            case BULK_TRANSITION_SPACE_TYPE_ALL_EXCEPT_PERSONAL -> space -> !space.personal();
            case BULK_TRANSITION_SPACE_TYPE_PERSONAL -> InScope::personal;
            case BULK_TRANSITION_SPACE_TYPE_SPECIFIC ->
                    space -> ids.contains(space.id()) || keys.contains(space.key());
            case BULK_TRANSITION_SPACE_TYPE_ALL_EXCEPT_SPECIFIC ->
                    space -> !ids.contains(space.id()) && !keys.contains(space.key());
            case BULK_TRANSITION_SPACE_TYPE_UNSPECIFIED, UNRECOGNIZED -> null;
        };
        if (selected == null) {
            return List.of();
        }
        List<Owner> owners = new ArrayList<>();
        for (InScope space : lookup.spaces()) {
            if (selected.test(space)) {
                owners.add(new Owner("space", space.id()));
            }
        }
        return List.copyOf(owners);
    }

    /** The native id of the entity a pass sends for a member of a group. */
    private static String member(String groupId, String accountId) {
        return "group:" + groupId + "/member/" + accountId;
    }

    private static Owner ofSpaceKey(String spaceKey, Lookup lookup) throws InterruptedException {
        return spaceKey.isBlank() ? null : new Owner("space", lookup.spaceId(spaceKey));
    }

    /** A page, blog post, whiteboard, database or folder: the items whose access control a pass reads. */
    private static Owner restricted(String rpc, ContentRef content) {
        if (content.getId().isBlank()) {
            return null;
        }
        ContentKind kind = ContentKind.of(content.getType()).orElse(null);
        if (kind == null) {
            return null;
        }
        if (!kind.restrictable()) {
            throw Status.FAILED_PRECONDITION.withDescription("the " + id(rpc) + " action names an item of kind "
                    + kind.kind() + ": a pass of this connector reads the access control of pages, blog posts,"
                    + " whiteboards, databases and folders only, so the action could send no receipt")
                    .asRuntimeException();
        }
        return new Owner(kind.wire(), content.getId());
    }

    /** The kind of the item a property rpc names; empty for a request that names no type, which the rpc refuses. */
    private static String carrier(String rpc, ContentRef content) {
        return switch (content.getType()) {
            case CONTENT_TYPE_UNSPECIFIED, UNRECOGNIZED -> "";
            case CONTENT_TYPE_PAGE -> "page";
            case CONTENT_TYPE_BLOG_POST -> "blog_post";
            default -> carrier(rpc, content.getType().name().substring("CONTENT_TYPE_".length())
                    .toLowerCase(Locale.ROOT));
        };
    }

    /** A page or a blog post: the items whose labels and properties a pass reads. */
    private static String carrier(String rpc, String kind) {
        if (!kind.equals("page") && !kind.equals("blog_post")) {
            throw Status.FAILED_PRECONDITION.withDescription("the " + id(rpc) + " action names an item of kind "
                    + kind + ": a pass of this connector reads the labels and properties of pages and blog"
                    + " posts only, so the action could send no receipt").asRuntimeException();
        }
        return kind;
    }

    /**
     * What an action that changes Confluence did.
     *
     * @param result the rpc's response as a result frame
     * @param written the entities the rpc wrote; empty for an rpc of {@link #NO_ENTITY}
     */
    record Outcome(InvokeActionResponse result, List<Written> written) {
    }

    private static Message prototype(MethodDescriptor.Marshaller<?> marshaller) {
        return (Message) ((MethodDescriptor.PrototypeMarshaller<?>) marshaller).getMessagePrototype();
    }

    private static String displayName(String rpc) {
        StringBuilder name = new StringBuilder();
        for (int i = 0; i < rpc.length(); i++) {
            char c = rpc.charAt(i);
            if (Character.isUpperCase(c) && i > 0) {
                name.append(' ').append(Character.toLowerCase(c));
            } else {
                name.append(c);
            }
        }
        return name.toString();
    }

    /** The rpc's call as its handler sees it: responses become result frames of the action's call. */
    private static final class Call<Q, R> extends ServerCall<Q, R> {

        private final MethodDescriptor<Q, R> method;
        private final StreamObserver<InvokeActionResponse> observer;
        private final AtomicReference<ConfluenceHandlers.Failure> failure;
        private volatile boolean closed;

        Call(MethodDescriptor<Q, R> method, StreamObserver<InvokeActionResponse> observer,
                AtomicReference<ConfluenceHandlers.Failure> failure) {
            this.method = method;
            this.observer = observer;
            this.failure = failure;
        }

        @Override
        public void request(int numMessages) {
            // The one request is handed over by invoke.
        }

        @Override
        public void sendHeaders(Metadata headers) {
            // The action's call sends its own.
        }

        @Override
        public void sendMessage(R message) {
            observer.onNext(InvokeActionResponse.newBuilder().setResult(Any.pack((Message) message)).build());
        }

        @Override
        public void close(Status status, Metadata trailers) {
            closed = true;
            if (status.isOk()) {
                observer.onCompleted();
                return;
            }
            ConfluenceHandlers.Failure mapped = failure.get();
            observer.onError(mapped != null && mapped.status().getCode() == status.getCode()
                    ? ConnectorErrors.of(mapped) : status.asRuntimeException(trailers));
        }

        @Override
        public boolean isCancelled() {
            return observer instanceof ServerCallStreamObserver<?> server && server.isCancelled();
        }

        @Override
        public MethodDescriptor<Q, R> getMethodDescriptor() {
            return method;
        }
    }
}
