package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.CopyPageResponse;
import ai.pipestream.confluence.v1.CreateBlogPostResponse;
import ai.pipestream.confluence.v1.CreateDatabaseResponse;
import ai.pipestream.confluence.v1.CreateFolderResponse;
import ai.pipestream.confluence.v1.CreateFooterCommentResponse;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentResponse;
import ai.pipestream.confluence.v1.CreatePageResponse;
import ai.pipestream.confluence.v1.CreateSmartLinkResponse;
import ai.pipestream.confluence.v1.CreateSpaceResponse;
import ai.pipestream.confluence.v1.CreateWhiteboardResponse;
import ai.pipestream.confluence.v1.DeleteAttachmentRequest;
import ai.pipestream.confluence.v1.DeleteBlogPostRequest;
import ai.pipestream.confluence.v1.DeleteContentVersionRequest;
import ai.pipestream.confluence.v1.DeleteDatabaseRequest;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeleteFooterCommentRequest;
import ai.pipestream.confluence.v1.DeleteInlineCommentRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeleteSmartLinkRequest;
import ai.pipestream.confluence.v1.DeleteWhiteboardRequest;
import ai.pipestream.confluence.v1.MovePageRequest;
import ai.pipestream.confluence.v1.PublishBlueprintDraftResponse;
import ai.pipestream.confluence.v1.RedactBlogPostRequest;
import ai.pipestream.confluence.v1.RedactPageRequest;
import ai.pipestream.confluence.v1.RemoveContentStateRequest;
import ai.pipestream.confluence.v1.RestoreContentVersionRequest;
import ai.pipestream.confluence.v1.SetContentStateRequest;
import ai.pipestream.confluence.v1.UpdateAttachmentPropertiesRequest;
import ai.pipestream.confluence.v1.UpdateBlogPostRequest;
import ai.pipestream.confluence.v1.UpdateFooterCommentRequest;
import ai.pipestream.confluence.v1.UpdateInlineCommentRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleRequest;
import ai.pipestream.confluence.v1.UpdateSpaceResponse;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * The custom actions of the connector platform: one for each rpc of
 * {@code ConfluenceService} that reads and for each rpc that changes
 * Confluence whose written entities are known ({@link #WRITES},
 * {@link #NO_ENTITY}), named after the rpc, with the rpc's request and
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

    /** The rpcs that change Confluence. One is a custom action when {@link #WRITES} or {@link #NO_ENTITY} has it. */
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
            "BulkAssignSpaceRoles", "BulkRemoveSpaceAccess", "InviteByEmail",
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

    /** What a changing rpc wrote, read from its request and its response. */
    private interface Writes {
        List<Written> of(Message request, Message response);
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
            "CreateRelation", "DeleteRelation");

    private static final Map<String, MethodDescriptor<?, ?>> METHODS = methods();

    /**
     * The changing rpcs whose actions send a receipt.
     *
     * @return the names of the rpcs of the write table
     */
    static Set<String> receipted() {
        return WRITES.keySet();
    }

    private ConfluenceActions() {
    }

    private static Map<String, MethodDescriptor<?, ?>> methods() {
        Map<String, MethodDescriptor<?, ?>> methods = new LinkedHashMap<>();
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            boolean writes = WRITES.containsKey(rpc) || NO_ENTITY.contains(rpc);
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
        created(writes, "CreatePage", "page", CreatePageResponse.class, r -> r.getPage().getId());
        created(writes, "CopyPage", "page", CopyPageResponse.class, r -> r.getPage().getId());
        created(writes, "PublishBlueprintDraft", "page", PublishBlueprintDraftResponse.class,
                r -> r.getPage().getId());
        created(writes, "CreateBlogPost", "blog_post", CreateBlogPostResponse.class, r -> r.getBlogPost().getId());
        created(writes, "CreateFooterComment", "comment", CreateFooterCommentResponse.class,
                r -> r.getComment().getId());
        writes.put("CreateInlineComment", (asked, answered) -> {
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
        return Map.copyOf(writes);
    }

    /** An rpc whose response holds the entity it created or changed. */
    private static <R extends Message> void created(Map<String, Writes> writes, String rpc, String kind,
            Class<R> response, Function<R, String> id) {
        writes.put(rpc, (asked, answered) -> List.of(new Written(kind, id.apply(response.cast(answered)), false)));
    }

    /** An rpc whose request names the entity it changes or deletes. */
    private static <Q extends Message> void named(Map<String, Writes> writes, String rpc, String kind,
            Class<Q> request, Function<Q, String> id, boolean deleted) {
        writes.put(rpc, (asked, answered) -> List.of(new Written(kind, id.apply(request.cast(asked)), deleted)));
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
     *         for each rpc of {@link #WRITES} and {@link #NO_ENTITY}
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
        AtomicReference<ConfluenceGrpcService.Failure> failure = new AtomicReference<>();
        Call<Q, R> call = new Call<>(method, observer, failure);
        try {
            ScopedValue.where(ConfluenceGrpcService.FAILURE_TAP, failure::set).run(() -> {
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
     * @param contentKind the kind of the item {@link #contentId} names; null when it names none
     * @return the rpc's response as the action's result frame, and the entities the rpc wrote
     * @throws io.grpc.StatusRuntimeException when the rpc fails, with the status of {@link ConnectorErrors}
     */
    static Outcome change(ServerServiceDefinition vendor, MethodDescriptor<?, ?> method, Message request,
            String contentKind) {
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
        for (Written entity : writes.of(request, response)) {
            written.add(entity.kind().equals(CONTENT) ? new Written(contentKind, entity.id(), entity.deleted())
                    : entity);
        }
        return new Outcome(frames.getFirst(), List.copyOf(written));
    }

    /**
     * The content item an rpc changes when its request names the item by id
     * alone, of whatever kind.
     *
     * @param method the rpc of the action
     * @param request the rpc's request, from {@link #request}
     * @return the item's id; null for an rpc whose entities' kinds the write table names
     */
    static String contentId(MethodDescriptor<?, ?> method, Message request) {
        String rpc = method.getBareMethodName();
        return BY_CONTENT_ID.contains(rpc) ? WRITES.get(rpc).of(request, null).getFirst().id() : null;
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
        private final AtomicReference<ConfluenceGrpcService.Failure> failure;
        private volatile boolean closed;

        Call(MethodDescriptor<Q, R> method, StreamObserver<InvokeActionResponse> observer,
                AtomicReference<ConfluenceGrpcService.Failure> failure) {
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
            ConfluenceGrpcService.Failure mapped = failure.get();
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
