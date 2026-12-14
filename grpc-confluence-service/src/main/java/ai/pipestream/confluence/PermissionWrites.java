package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.WriteRequests.CURRENT;
import static ai.pipestream.confluence.WriteRequests.CURRENT_OR_DRAFT;
import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.NO_QUERY;
import static ai.pipestream.confluence.WriteRequests.id;
import static ai.pipestream.confluence.WriteRequests.lower;
import static ai.pipestream.confluence.WriteRequests.put;
import static ai.pipestream.confluence.WriteRequests.roleAssignments;
import static ai.pipestream.confluence.WriteRequests.spacePath;
import static ai.pipestream.confluence.WriteRequests.status;
import static ai.pipestream.confluence.WriteRequests.upper;

/**
 * Writes to content permissions and restrictions, space permissions and roles, bulk permission
 * transitions and classification levels.
 */
final class PermissionWrites {

    private PermissionWrites() {
    }

    /** Content kinds with a classification-level write route. */
    private static final Set<ContentType> CLASSIFIED = EnumSet.of(ContentType.CONTENT_TYPE_PAGE,
            ContentType.CONTENT_TYPE_BLOG_POST, ContentType.CONTENT_TYPE_DATABASE,
            ContentType.CONTENT_TYPE_WHITEBOARD);

    static AddContentPermissionsResponse addContentPermissions(Session session,
            AddContentPermissionsRequest request) throws IOException, InterruptedException {
        JsonNode node = session.client().post(
                permissionOwner(request.getContent(), "AddContentPermissions") + "/permissions",
                selfLockout(request.getAllowSelfLockout()), grants(request.getPermissionsList()));
        AddContentPermissionsResponse.Builder response = AddContentPermissionsResponse.newBuilder();
        node.path("results").forEach(entry ->
                response.addPermissions(session.mapper().toContentPermission(entry)));
        return response.build();
    }

    static SetContentPermissionsResponse setContentPermissions(Session session,
            SetContentPermissionsRequest request) throws IOException, InterruptedException {
        JsonNode node = session.client().put(
                permissionOwner(request.getContent(), "SetContentPermissions") + "/permissions",
                selfLockout(request.getAllowSelfLockout()), grants(request.getPermissionsList()));
        SetContentPermissionsResponse.Builder response = SetContentPermissionsResponse.newBuilder();
        node.path("results").forEach(entry ->
                response.addPermissions(session.mapper().toContentPermission(entry)));
        return response.build();
    }

    static DeleteContentPermissionsResponse deleteContentPermissions(Session session,
            DeleteContentPermissionsRequest request) throws IOException, InterruptedException {
        Query query = new Query().flag("allow-self-lockout", request.getAllowSelfLockout());
        boolean byOperation = request.getOperation()
                != ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED;
        if (byOperation && !request.hasPrincipal()) {
            throw invalid("operation needs principal");
        }
        if (request.hasPrincipal()) {
            ContentPermissionPrincipal principal = request.getPrincipal();
            query.put("principal-type", lower(principal.getPrincipalType(),
                    "CONTENT_PERMISSION_PRINCIPAL_TYPE_", "principal.principal_type"));
            query.put("principal-id", requireId(principal.getPrincipalId(), "principal.principal_id"));
        }
        if (byOperation) {
            query.put("operation", lower(request.getOperation(), "CONTENT_PERMISSION_OPERATION_",
                    "operation"));
        }
        session.client().delete(
                permissionOwner(request.getContent(), "DeleteContentPermissions") + "/permissions",
                query.map());
        return DeleteContentPermissionsResponse.getDefaultInstance();
    }

    static SetRestrictionStateResponse setRestrictionState(Session session,
            SetRestrictionStateRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("state", upper(request.getState(), "CONTENT_RESTRICTION_STATE_", "state"));
        JsonNode node = session.client().put(
                permissionOwner(request.getContent(), "SetRestrictionState") + "/restriction-state",
                selfLockout(request.getAllowSelfLockout()), body);
        return SetRestrictionStateResponse.newBuilder()
                .setRestrictionState(session.mapper().toRestrictionState(node)).build();
    }

    static AddSpacePermissionResponse addSpacePermission(Session session,
            AddSpacePermissionRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.set("subject", subject(request.getPrincipal()));
        SpacePermissionOperation operation = request.getOperation();
        body.putObject("operation")
                .put("key", lower(operation.getKey(), "SPACE_PERMISSION_OPERATION_KEY_",
                        "operation.key"))
                .put("target", lower(operation.getTargetType(),
                        "SPACE_PERMISSION_OPERATION_TARGET_TYPE_", "operation.target_type"));
        JsonNode node = session.client().post(spacePath(request.getSpaceKey()) + "/permission",
                NO_QUERY, body);
        return AddSpacePermissionResponse.newBuilder()
                .setPermission(ConfluenceMapper.toClassicSpacePermission(node)).build();
    }

    static SetSpaceCustomContentPermissionsResponse setSpaceCustomContentPermissions(
            Session session, SetSpaceCustomContentPermissionsRequest request)
            throws IOException, InterruptedException {
        if (request.getOperationsCount() == 0) {
            throw invalid("operations is required");
        }
        ObjectNode body = NODES.objectNode();
        body.set("subject", subject(request.getPrincipal()));
        ArrayNode operations = body.putArray("operations");
        for (SpaceCustomContentPermission operation : request.getOperationsList()) {
            operations.addObject()
                    .put("key", lower(operation.getKey(), "SPACE_CUSTOM_CONTENT_OPERATION_",
                            "operations.key"))
                    .put("target", requireId(operation.getTarget(), "operations.target"))
                    .put("access", operation.getAccess());
        }
        session.client().post(spacePath(request.getSpaceKey()) + "/permission/custom-content",
                NO_QUERY, body);
        return SetSpaceCustomContentPermissionsResponse.getDefaultInstance();
    }

    static RemoveSpacePermissionResponse removeSpacePermission(Session session,
            RemoveSpacePermissionRequest request) throws IOException, InterruptedException {
        session.client().delete(spacePath(request.getSpaceKey()) + "/permission/"
                + id(request.getPermissionId(), "permission_id"), NO_QUERY);
        return RemoveSpacePermissionResponse.getDefaultInstance();
    }

    /** The {@code subject} of a classic space permission: a user or a group. */
    private static ObjectNode subject(SpacePermissionPrincipal principal) {
        String type = switch (principal.getType()) {
            case SPACE_PERMISSION_PRINCIPAL_TYPE_USER -> "user";
            case SPACE_PERMISSION_PRINCIPAL_TYPE_GROUP -> "group";
            default -> throw invalid("principal.type must be USER or GROUP");
        };
        return NODES.objectNode().put("type", type)
                .put("identifier", requireId(principal.getId(), "principal.id"));
    }

    static SetContentClassificationLevelResponse setContentClassificationLevel(Session session,
            SetContentClassificationLevelRequest request) throws IOException, InterruptedException {
        String route = "SetContentClassificationLevel";
        ObjectNode body = NODES.objectNode();
        body.put("id", requireId(request.getClassificationLevelId(), "classification_level_id"));
        body.put("status", classificationStatus(request.getContent(), request.getStatus(), route));
        session.client().put(ConfluenceRoutes.contentPath(request.getContent(), CLASSIFIED, route)
                + "/classification-level", NO_QUERY, body);
        return SetContentClassificationLevelResponse.getDefaultInstance();
    }

    static ResetContentClassificationLevelResponse resetContentClassificationLevel(Session session,
            ResetContentClassificationLevelRequest request) throws IOException, InterruptedException {
        String route = "ResetContentClassificationLevel";
        ObjectNode body = NODES.objectNode();
        body.put("status", classificationStatus(request.getContent(), request.getStatus(), route));
        session.client().post(ConfluenceRoutes.contentPath(request.getContent(), CLASSIFIED, route)
                + "/classification-level/reset", NO_QUERY, body);
        return ResetContentClassificationLevelResponse.getDefaultInstance();
    }

    static UpdateSpaceDefaultClassificationLevelResponse updateSpaceDefaultClassificationLevel(
            Session session, UpdateSpaceDefaultClassificationLevelRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("id", requireId(request.getClassificationLevelId(), "classification_level_id"));
        session.client().put("/api/v2/spaces/" + id(request.getSpaceId(), "space_id")
                + "/classification-level/default", NO_QUERY, body);
        return UpdateSpaceDefaultClassificationLevelResponse.getDefaultInstance();
    }

    static DeleteSpaceDefaultClassificationLevelResponse deleteSpaceDefaultClassificationLevel(
            Session session, DeleteSpaceDefaultClassificationLevelRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/spaces/" + id(request.getSpaceId(), "space_id")
                + "/classification-level/default", NO_QUERY);
        return DeleteSpaceDefaultClassificationLevelResponse.getDefaultInstance();
    }

    static CreateSpaceRoleResponse createSpaceRole(Session session, CreateSpaceRoleRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = role(request.getName(), request.getDescription(),
                request.getSpacePermissionsList());
        JsonNode node = session.client().post("/api/v2/space-roles", NO_QUERY, body);
        return CreateSpaceRoleResponse.newBuilder().setRole(session.mapper().toSpaceRole(node))
                .build();
    }

    static UpdateSpaceRoleResponse updateSpaceRole(Session session, UpdateSpaceRoleRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = role(request.getName(), request.getDescription(),
                request.getSpacePermissionsList());
        put(body, "anonymousReassignmentRoleId", request.getAnonymousReassignmentRoleId());
        put(body, "guestReassignmentRoleId", request.getGuestReassignmentRoleId());
        JsonNode node = session.client().put("/api/v2/space-roles/" + id(request.getId(), "id"),
                NO_QUERY, body);
        return UpdateSpaceRoleResponse.newBuilder().setRole(session.mapper().toSpaceRole(node))
                .setTaskId(node.path("taskId").asString("")).build();
    }

    static DeleteSpaceRoleResponse deleteSpaceRole(Session session, DeleteSpaceRoleRequest request)
            throws IOException, InterruptedException {
        JsonNode node = session.client().delete("/api/v2/space-roles/" + id(request.getId(), "id"),
                NO_QUERY);
        return DeleteSpaceRoleResponse.newBuilder().setTaskId(node.path("taskId").asString("")).build();
    }

    static SetSpaceRoleAssignmentsResponse setSpaceRoleAssignments(Session session,
            SetSpaceRoleAssignmentsRequest request) throws IOException, InterruptedException {
        JsonNode node = session.client().post("/api/v2/spaces/" + id(request.getSpaceId(), "space_id")
                + "/role-assignments", NO_QUERY, roleAssignments(request.getAssignmentsList()));
        SetSpaceRoleAssignmentsResponse.Builder response = SetSpaceRoleAssignmentsResponse.newBuilder();
        node.path("results").forEach(entry ->
                response.addAssignments(session.mapper().toSpaceRoleAssignment(entry)));
        return response.build();
    }

    static GenerateSpacePermissionTransitionCombinationsResponse generateSpacePermissionTransitionCombinations(
            Session session, GenerateSpacePermissionTransitionCombinationsRequest request)
            throws IOException, InterruptedException {
        JsonNode node = session.client().post("/api/v2/space-permissions/transition/combinations", NO_QUERY,
                null);
        return GenerateSpacePermissionTransitionCombinationsResponse.newBuilder().setTask(transitionTask(node))
                .build();
    }

    static BulkAssignSpaceRolesResponse bulkAssignSpaceRoles(Session session,
            BulkAssignSpaceRolesRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        ArrayNode assignments = body.putArray("assignments");
        for (BulkTransitionRoleAssignment assignment : request.getAssignmentsList()) {
            ObjectNode entry = assignments.addObject();
            entry.put("permissionCombinationId", assignment.getPermissionCombinationId());
            ArrayNode types = entry.putArray("principalTypeAssignments");
            for (BulkTransitionPrincipalTypeAssignment type
                    : assignment.getPrincipalTypeAssignmentsList()) {
                ObjectNode item = types.addObject();
                item.put("principalType", upper(type.getPrincipalType(),
                        "BULK_TRANSITION_PRINCIPAL_TYPE_", "principal_type"));
                item.put("removeAccess", type.getRemoveAccess());
                if (type.hasRoleId()) {
                    item.put("roleId", type.getRoleId());
                }
            }
        }
        body.set("spaceSelection", spaceSelection(request.getSpaceSelection()));
        JsonNode node = session.client().post("/api/v2/space-permissions/transition/role-assignments",
                NO_QUERY, body);
        return BulkAssignSpaceRolesResponse.newBuilder().setTask(transitionTask(node)).build();
    }

    static BulkRemoveSpaceAccessResponse bulkRemoveSpaceAccess(Session session,
            BulkRemoveSpaceAccessRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        ArrayNode ids = body.putArray("permissionCombinationIds");
        request.getPermissionCombinationIdsList().forEach(ids::add);
        body.set("spaceSelection", spaceSelection(request.getSpaceSelection()));
        JsonNode node = session.client().post("/api/v2/space-permissions/transition/access-removals",
                NO_QUERY, body);
        return BulkRemoveSpaceAccessResponse.newBuilder().setTask(transitionTask(node)).build();
    }

    private static String classificationStatus(ContentRef content, ContentStatus status,
            String route) {
        boolean drafts = content.getType() == ContentType.CONTENT_TYPE_PAGE
                || content.getType() == ContentType.CONTENT_TYPE_BLOG_POST;
        return status(status, drafts ? CURRENT_OR_DRAFT : CURRENT, route);
    }

    private static String permissionOwner(ContentRef content, String route) {
        id(content.getId(), "content id");
        return ConfluenceRoutes.contentPath(content, ConfluenceRoutes.PERMISSION_TARGETS, route);
    }

    private static Map<String, String> selfLockout(boolean allow) {
        return new Query().flag("allow-self-lockout", allow).map();
    }

    private static ObjectNode grants(List<ContentPermissionGrant> grants) {
        ObjectNode body = NODES.objectNode();
        ArrayNode permissions = body.putArray("permissions");
        for (ContentPermissionGrant grant : grants) {
            ObjectNode entry = permissions.addObject();
            entry.put("operation", lower(grant.getOperation(), "CONTENT_PERMISSION_OPERATION_",
                    "operation"));
            ArrayNode principals = entry.putArray("principals");
            for (ContentPermissionPrincipal principal : grant.getPrincipalsList()) {
                principals.addObject()
                        .put("principalType", lower(principal.getPrincipalType(),
                                "CONTENT_PERMISSION_PRINCIPAL_TYPE_", "principal_type"))
                        .put("principalId", requireId(principal.getPrincipalId(), "principal_id"));
            }
        }
        return body;
    }

    private static ObjectNode role(String name, String description, List<String> permissions) {
        ObjectNode body = NODES.objectNode();
        body.put("name", name);
        body.put("description", description);
        ArrayNode ids = body.putArray("spacePermissions");
        permissions.forEach(ids::add);
        return body;
    }

    private static ObjectNode spaceSelection(BulkTransitionSpaceSelection selection) {
        ObjectNode json = NODES.objectNode();
        json.put("spaceType", upper(selection.getSpaceType(), "BULK_TRANSITION_SPACE_TYPE_",
                "space_selection.space_type"));
        if (selection.getSelectedSpacesCount() > 0) {
            ArrayNode spaces = json.putArray("selectedSpaces");
            for (BulkTransitionSpaceTarget space : selection.getSelectedSpacesList()) {
                spaces.addObject().put("id", space.getId()).put("key", space.getKey());
            }
        }
        return json;
    }

    private static BulkTransitionTask transitionTask(JsonNode node) {
        return BulkTransitionTask.newBuilder()
                .setTaskId(node.path("taskId").asString(""))
                .setStatus(ConfluenceMapper.wireEnum(BulkTransitionTaskStatus.class,
                        "BULK_TRANSITION_TASK_STATUS_", node.path("status").asString(""),
                        BulkTransitionTaskStatus.BULK_TRANSITION_TASK_STATUS_UNSPECIFIED))
                .setStatusUrl(node.path("statusUrl").asString(""))
                .build();
    }
}
