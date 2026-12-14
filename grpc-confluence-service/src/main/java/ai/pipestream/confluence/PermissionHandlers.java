package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.stub.StreamObserver;
import java.util.Locale;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;

/** Space and content permission reads. */
final class PermissionHandlers extends ConfluenceHandlers {

    PermissionHandlers(Shared shared) {
        super(shared);
    }

    void checkContentPermission(CheckContentPermissionRequest request,
            StreamObserver<CheckContentPermissionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String type = switch (request.getSubject().getPrincipalType()) {
                case CONTENT_PERMISSION_PRINCIPAL_TYPE_USER -> "user";
                case CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP -> "group";
                default -> throw invalid("subject.principal_type must be USER or GROUP");
            };
            if (request.getOperation() == ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED
                    || request.getOperation() == ContentPermissionOperation.UNRECOGNIZED) {
                throw invalid("operation must be READ or UPDATE");
            }
            ObjectNode body = JSON.createObjectNode();
            body.putObject("subject").put("type", type)
                    .put("identifier", requireId(request.getSubject().getPrincipalId(), "subject.principal_id"));
            body.put("operation", apiValue(request.getOperation(), "CONTENT_PERMISSION_OPERATION_"));
            JsonNode node = session.client().post("/rest/api/content/"
                    + requireId(request.getContentId(), "content_id") + "/permission/check", body);
            CheckContentPermissionResponse.Builder response = CheckContentPermissionResponse.newBuilder()
                    .setHasPermission(node.path("hasPermission").asBoolean(false));
            for (JsonNode error : node.path("errors")) {
                JsonNode message = error.path("message");
                PermissionCheckReason.Builder reason = PermissionCheckReason.newBuilder()
                        .setKey(message.path("key").asString(""))
                        .setTranslation(message.path("translation").asString(""));
                // Verbatim: a string argument is its text, any other value
                // (null, number, boolean, object, array) is its JSON text.
                for (JsonNode arg : message.path("args")) {
                    reason.addArgs(arg.isString() ? arg.asString() : ConfluenceClient.writeJson(arg));
                }
                response.addReasons(reason);
            }
            reply(observer, response.build());
        });
    }

    void getRestrictionState(GetRestrictionStateRequest request,
            StreamObserver<GetRestrictionStateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(ConfluenceRoutes.contentPath(request.getContent(),
                    ConfluenceRoutes.PERMISSION_TARGETS, "GetRestrictionState") + "/restriction-state");
            reply(observer, GetRestrictionStateResponse.newBuilder()
                    .setRestrictionState(session.mapper().toRestrictionState(node)).build());
        });
    }

    void listContentPermissions(ListContentPermissionsRequest request,
            StreamObserver<ListContentPermissionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(),
                    ConfluenceRoutes.PERMISSION_TARGETS, "ListContentPermissions") + "/permissions";
            Query query = limit(session);
            if (request.getOperation() != ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED) {
                query.put("operation", apiValue(request.getOperation(), "CONTENT_PERMISSION_OPERATION_"));
            }
            if (request.getPrincipalType()
                    != ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_UNSPECIFIED) {
                query.put("principal-type", apiValue(request.getPrincipalType(),
                        "CONTENT_PERMISSION_PRINCIPAL_TYPE_"));
            } else if (!request.getPrincipalId().isEmpty()) {
                throw invalid("principal_id requires principal_type");
            }
            query.put("principal-id", request.getPrincipalId());
            stream(session, path, query, observer, node -> ListContentPermissionsResponse.newBuilder()
                    .setPermission(session.mapper().toContentPermission(node)).build());
        });
    }

    void listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest request,
            StreamObserver<ListSpacePermissionAssignmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/permissions", limit(session), observer, node ->
                    ListSpacePermissionAssignmentsResponse.newBuilder()
                            .setAssignment(session.mapper().toSpacePermissionAssignment(node)).build());
        });
    }

    void listSpaceRoles(ListSpaceRolesRequest request,
            StreamObserver<ListSpaceRolesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("space-id", request.getSpaceId());
            roleFilters(query, request.getRoleType(), request.hasPrincipal(), request.getPrincipal());
            stream(session, "/api/v2/space-roles", query, observer, node ->
                    ListSpaceRolesResponse.newBuilder()
                            .setRole(session.mapper().toSpaceRole(node)).build());
        });
    }

    void listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest request,
            StreamObserver<ListSpaceRoleAssignmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("role-id", request.getRoleId());
            roleFilters(query, request.getRoleType(), request.hasPrincipal(), request.getPrincipal());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/role-assignments", query, observer, node ->
                    ListSpaceRoleAssignmentsResponse.newBuilder()
                            .setAssignment(session.mapper().toSpaceRoleAssignment(node)).build());
        });
    }

    /** {@code role-type} and the paired {@code principal-type}/{@code principal-id} (upper-case wire). */
    private static void roleFilters(Query query, RoleType roleType, boolean hasPrincipal,
            Principal principal) {
        if (roleType != RoleType.ROLE_TYPE_UNSPECIFIED) {
            query.put("role-type", apiValue(roleType, "ROLE_TYPE_").toUpperCase(Locale.ROOT));
        }
        if (hasPrincipal) {
            if (principal.getPrincipalType() == PrincipalType.PRINCIPAL_TYPE_UNSPECIFIED
                    || principal.getPrincipalId().isEmpty()) {
                throw invalid("principal needs both principal_type and principal_id");
            }
            query.put("principal-type", apiValue(principal.getPrincipalType(), "PRINCIPAL_TYPE_")
                    .toUpperCase(Locale.ROOT));
            query.put("principal-id", principal.getPrincipalId());
        }
    }
}
