package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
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

/**
 * The custom actions of the connector platform: one for each rpc of
 * {@code ConfluenceService} that reads, named after the rpc, with the rpc's
 * request and response messages as its types. An action runs the rpc's own
 * handler for the site of the connection.
 */
final class ConfluenceActions {

    /** The rpcs a generic action of the platform serves, by that action; never custom actions. */
    static final Map<String, String> GENERIC = Map.of(
            "Sync", "Extract",
            "ProbeConnection", "Probe",
            "UploadAttachment", "Write",
            "Mutate", "Write");

    /** The rpcs that change Confluence. None is a custom action yet. */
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

    private static final Map<String, MethodDescriptor<?, ?>> METHODS = methods();

    private ConfluenceActions() {
    }

    private static Map<String, MethodDescriptor<?, ?>> methods() {
        Map<String, MethodDescriptor<?, ?>> methods = new LinkedHashMap<>();
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            if (GENERIC.containsKey(rpc) || MUTATING.contains(rpc)) {
                continue;
            }
            if (!method.getType().clientSendsOneMessage()) {
                throw new IllegalStateException("rpc " + rpc + " takes a stream and is no custom action:"
                        + " name the generic action that serves it in ConfluenceActions.GENERIC");
            }
            methods.put(id(rpc), method);
        }
        return Map.copyOf(methods);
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
     * @return one action for each rpc that reads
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
     * Runs one action on the calling thread and ends the call: each response
     * of the rpc is one result frame, and a failure ends the call with the
     * status of {@link ConnectorErrors}.
     *
     * @param vendor the {@code ConfluenceService} of the connection's site
     * @param method the rpc of the action
     * @param request the action's request
     * @param observer takes the frames and the end of the call
     * @param <Q> the rpc's request type
     * @param <R> the rpc's response type
     */
    static <Q, R> void invoke(ServerServiceDefinition vendor, MethodDescriptor<Q, R> method, Any request,
            StreamObserver<InvokeActionResponse> observer) {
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
        @SuppressWarnings("unchecked")
        ServerMethodDefinition<Q, R> definition =
                (ServerMethodDefinition<Q, R>) vendor.getMethod(method.getFullMethodName());
        @SuppressWarnings("unchecked")
        Q typed = (Q) message;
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
