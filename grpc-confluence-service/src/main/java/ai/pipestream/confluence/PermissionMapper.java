package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SpacePermission;
import ai.pipestream.confluence.v1.AdminKeyResponse;
import ai.pipestream.confluence.v1.BulkTransitionCombinationEntry;
import ai.pipestream.confluence.v1.BulkTransitionDecodedPermission;
import ai.pipestream.confluence.v1.BulkTransitionPrincipalType;
import ai.pipestream.confluence.v1.BulkTransitionTaskStatusResponse;
import ai.pipestream.confluence.v1.BulkTransitionTaskStatus;
import ai.pipestream.confluence.v1.ClassificationLevel;
import ai.pipestream.confluence.v1.ClassificationLevelColor;
import ai.pipestream.confluence.v1.ClassificationLevelStatus;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentPermissionOperation;
import ai.pipestream.confluence.v1.ContentPermissionPrincipal;
import ai.pipestream.confluence.v1.ContentPermissionPrincipalType;
import ai.pipestream.confluence.v1.ContentRestrictionState;
import ai.pipestream.confluence.v1.DataPolicyMetadata;
import ai.pipestream.confluence.v1.Principal;
import ai.pipestream.confluence.v1.PrincipalType;
import ai.pipestream.confluence.v1.RestrictionState;
import ai.pipestream.confluence.v1.RoleType;
import ai.pipestream.confluence.v1.SpacePermissionAssignment;
import ai.pipestream.confluence.v1.SpacePermissionOperation;
import ai.pipestream.confluence.v1.SpacePermissionOperationKey;
import ai.pipestream.confluence.v1.SpacePermissionOperationTargetType;
import ai.pipestream.confluence.v1.SpacePermissionPrincipal;
import ai.pipestream.confluence.v1.SpacePermissionPrincipalType;
import ai.pipestream.confluence.v1.SpaceRole;
import ai.pipestream.confluence.v1.SpaceRoleAssignment;
import ai.pipestream.confluence.v1.SpaceRoleMode;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.MapperSupport.hasText;
import static ai.pipestream.confluence.MapperSupport.scalar;
import static ai.pipestream.confluence.MapperSupport.setTimestamp;
import static ai.pipestream.confluence.MapperSupport.snake;
import static ai.pipestream.confluence.MapperSupport.text;
import static ai.pipestream.confluence.MapperSupport.wireEnum;

/**
 * Maps permission answers: content permissions and restrictions, space permissions, roles and
 * their assignments, bulk permission transitions, classification levels, data policy metadata and
 * the admin key.
 */
final class PermissionMapper {

    private PermissionMapper() {
    }

    /**
     * Maps a REST v2 {@code ClassificationLevel} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static ClassificationLevel toClassificationLevel(JsonNode node) {
        ClassificationLevel.Builder b = ClassificationLevel.newBuilder()
                .setId(text(node, "id"))
                .setStatus(wireEnum(ClassificationLevelStatus.class, "CLASSIFICATION_LEVEL_STATUS_",
                        text(node, "status"),
                        ClassificationLevelStatus.CLASSIFICATION_LEVEL_STATUS_UNSPECIFIED))
                .setOrder(node.path("order").isNumber() ? node.path("order").doubleValue() : 0d)
                .setName(text(node, "name"))
                .setDescription(text(node, "description"))
                .setGuideline(text(node, "guideline"))
                .setColor(wireEnum(ClassificationLevelColor.class, "CLASSIFICATION_LEVEL_COLOR_",
                        text(node, "color"),
                        ClassificationLevelColor.CLASSIFICATION_LEVEL_COLOR_UNSPECIFIED));
        return b.build();
    }

    /**
     * Maps a {@code restriction-state} response.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static RestrictionState toRestrictionState(JsonNode node) {
        RestrictionState.Builder b = RestrictionState.newBuilder()
                .setState(wireEnum(ContentRestrictionState.class, "CONTENT_RESTRICTION_STATE_",
                        text(node, "state"), ContentRestrictionState.CONTENT_RESTRICTION_STATE_UNSPECIFIED));
        setTimestamp(node, "createdAt", b::setCreatedAt);
        String createdBy = createdBy(node);
        if (!createdBy.isEmpty()) {
            b.setCreatedBy(createdBy);
        }
        return b.build();
    }

    /** {@code createdBy}, falling back to its deprecated alias {@code createdByAaid}. */
    private static String createdBy(JsonNode node) {
        return hasText(node, "createdBy") ? text(node, "createdBy") : text(node, "createdByAaid");
    }

    /**
     * Maps one direct content permission entry ({@code /{content-type}/{id}/permissions}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static ContentPermission toContentPermission(JsonNode node) {
        JsonNode principal = node.path("principal");
        ContentPermission.Builder b = ContentPermission.newBuilder()
                .setOperation(wireEnum(ContentPermissionOperation.class, "CONTENT_PERMISSION_OPERATION_",
                        text(node, "operation"), ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED))
                .setPrincipal(ContentPermissionPrincipal.newBuilder()
                        .setPrincipalType(wireEnum(ContentPermissionPrincipalType.class,
                                "CONTENT_PERMISSION_PRINCIPAL_TYPE_", text(principal, "principalType"),
                                ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_UNSPECIFIED))
                        .setPrincipalId(text(principal, "principalId")))
                .setCreatedBy(createdBy(node));
        setTimestamp(node, "createdAt", b::setCreatedAt);
        return b.build();
    }

    /**
     * Maps one space permission assignment ({@code /spaces/{id}/permissions}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static SpacePermissionAssignment toSpacePermissionAssignment(JsonNode node) {
        JsonNode principal = node.path("principal");
        JsonNode operation = node.path("operation");
        return SpacePermissionAssignment.newBuilder()
                .setId(text(node, "id"))
                .setPrincipal(SpacePermissionPrincipal.newBuilder()
                        .setType(wireEnum(SpacePermissionPrincipalType.class,
                                "SPACE_PERMISSION_PRINCIPAL_TYPE_", text(principal, "type"),
                                SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_UNSPECIFIED))
                        .setId(text(principal, "id")))
                .setOperation(SpacePermissionOperation.newBuilder()
                        .setKey(wireEnum(SpacePermissionOperationKey.class,
                                "SPACE_PERMISSION_OPERATION_KEY_", text(operation, "key"),
                                SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_UNSPECIFIED))
                        .setTargetType(wireEnum(SpacePermissionOperationTargetType.class,
                                "SPACE_PERMISSION_OPERATION_TARGET_TYPE_", snake(text(operation, "targetType")),
                                SpacePermissionOperationTargetType.SPACE_PERMISSION_OPERATION_TARGET_TYPE_UNSPECIFIED)))
                .build();
    }

    /**
     * Maps one space role ({@code /space-roles}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static SpaceRole toSpaceRole(JsonNode node) {
        SpaceRole.Builder b = SpaceRole.newBuilder()
                .setId(text(node, "id"))
                .setType(wireEnum(RoleType.class, "ROLE_TYPE_", text(node, "type"),
                        RoleType.ROLE_TYPE_UNSPECIFIED))
                .setName(text(node, "name"))
                .setDescription(text(node, "description"));
        node.path("spacePermissions").forEach(permission -> {
            if (permission.isString()) {
                b.addSpacePermissions(permission.asString());
            }
        });
        return b.build();
    }

    /**
     * Maps one space role assignment ({@code /spaces/{id}/role-assignments}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static SpaceRoleAssignment toSpaceRoleAssignment(JsonNode node) {
        return SpaceRoleAssignment.newBuilder()
                .setPrincipal(toPrincipal(node.path("principal")))
                .setRoleId(text(node, "roleId"))
                .build();
    }

    private static Principal toPrincipal(JsonNode node) {
        return Principal.newBuilder()
                .setPrincipalType(wireEnum(PrincipalType.class, "PRINCIPAL_TYPE_",
                        text(node, "principalType"), PrincipalType.PRINCIPAL_TYPE_UNSPECIFIED))
                .setPrincipalId(text(node, "principalId"))
                .build();
    }

    /**
     * Maps the {@code /space-role-mode} response.
     *
     * @param node the API object
     * @return the mode; UNSPECIFIED when unknown
     */
    static SpaceRoleMode toSpaceRoleMode(JsonNode node) {
        return wireEnum(SpaceRoleMode.class, "SPACE_ROLE_MODE_", text(node, "mode"),
                SpaceRoleMode.SPACE_ROLE_MODE_UNSPECIFIED);
    }

    /**
     * Maps the {@code /data-policies/metadata} response.
     *
     * @param node the API object
     * @return the proto
     */
    static DataPolicyMetadata toDataPolicyMetadata(JsonNode node) {
        return DataPolicyMetadata.newBuilder()
                .setAnyContentBlocked(node.path("anyContentBlocked").asBoolean(false))
                .build();
    }

    /**
     * Maps one space permission definition ({@code /space-permissions} item).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static SpacePermission toSpacePermission(JsonNode node) {
        SpacePermission.Builder b = SpacePermission.newBuilder()
                .setId(text(node, "id"))
                .setDisplayName(text(node, "displayName"))
                .setDescription(text(node, "description"));
        node.path("requiredPermissionIds").forEach(id -> {
            if (id.isString()) {
                b.addRequiredPermissionIds(id.asString());
            }
        });
        return b.build();
    }

    /**
     * Maps the caller's admin key ({@code GET /admin-key}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static AdminKeyResponse toAdminKey(JsonNode node) {
        AdminKeyResponse.Builder b = AdminKeyResponse.newBuilder()
                .setAccountId(text(node, "accountId"));
        setTimestamp(node, "expirationTime", b::setExpirationTime);
        return b.build();
    }

    /**
     * Maps one unassigned permission combination
     * ({@code /space-permissions/transition/combinations} item).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static BulkTransitionCombinationEntry toBulkTransitionCombination(JsonNode node) {
        BulkTransitionCombinationEntry.Builder b = BulkTransitionCombinationEntry.newBuilder()
                .setCombinationId(text(node, "combinationId"))
                .setSpaceCount(node.path("spaceCount").asLong(0))
                .setPrincipalCount(node.path("principalCount").asLong(0));
        node.path("permissions").forEach(permission -> b.addPermissions(
                BulkTransitionDecodedPermission.newBuilder()
                        .setId(text(permission, "id"))
                        .setDisplayName(text(permission, "displayName"))));
        node.path("principalTypes").forEach(type -> {
            if (type.isString()) {
                b.addPrincipalTypes(type.asString());
                b.addTypedPrincipalTypes(wireEnum(BulkTransitionPrincipalType.class,
                        "BULK_TRANSITION_PRINCIPAL_TYPE_", type.asString(),
                        BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_UNSPECIFIED));
            }
        });
        return b.build();
    }

    /**
     * Maps a transition task status
     * ({@code /space-permissions/transition/tasks/{taskId}}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static BulkTransitionTaskStatusResponse toBulkTransitionTaskStatus(JsonNode node) {
        BulkTransitionTaskStatusResponse.Builder b = BulkTransitionTaskStatusResponse.newBuilder()
                .setTaskId(text(node, "taskId"))
                .setStatus(wireEnum(BulkTransitionTaskStatus.class, "BULK_TRANSITION_TASK_STATUS_",
                        text(node, "status"), BulkTransitionTaskStatus.BULK_TRANSITION_TASK_STATUS_UNSPECIFIED));
        if (node.path("errorMessage").isString()) {
            b.setErrorMessage(node.path("errorMessage").asString());
        }
        return b.build();
    }

    /**
     * Maps a v1 {@code SpacePermissionV2}: a classic space permission.
     *
     * @param node the API object
     * @return the permission
     */
    static SpacePermissionAssignment toClassicSpacePermission(JsonNode node) {
        JsonNode subject = node.path("subject");
        JsonNode operation = node.path("operation");
        return SpacePermissionAssignment.newBuilder()
                .setId(scalar(node.path("id")))
                .setPrincipal(SpacePermissionPrincipal.newBuilder()
                        .setType(wireEnum(SpacePermissionPrincipalType.class,
                                "SPACE_PERMISSION_PRINCIPAL_TYPE_", text(subject, "type"),
                                SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_UNSPECIFIED))
                        .setId(text(subject, "identifier")))
                .setOperation(SpacePermissionOperation.newBuilder()
                        .setKey(wireEnum(SpacePermissionOperationKey.class,
                                "SPACE_PERMISSION_OPERATION_KEY_", text(operation, "key"),
                                SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_UNSPECIFIED))
                        .setTargetType(wireEnum(SpacePermissionOperationTargetType.class,
                                "SPACE_PERMISSION_OPERATION_TARGET_TYPE_", text(operation, "target"),
                                SpacePermissionOperationTargetType
                                        .SPACE_PERMISSION_OPERATION_TARGET_TYPE_UNSPECIFIED)))
                .build();
    }
}
