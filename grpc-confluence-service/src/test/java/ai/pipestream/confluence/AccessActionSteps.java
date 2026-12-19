package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddContentPermissionsRequest;
import ai.pipestream.confluence.v1.BulkAssignSpaceRolesRequest;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessRequest;
import ai.pipestream.confluence.v1.BulkTransitionCombinationEntry;
import ai.pipestream.confluence.v1.BulkTransitionPrincipalType;
import ai.pipestream.confluence.v1.BulkTransitionPrincipalTypeAssignment;
import ai.pipestream.confluence.v1.BulkTransitionRoleAssignment;
import ai.pipestream.confluence.v1.BulkTransitionSpaceSelection;
import ai.pipestream.confluence.v1.BulkTransitionSpaceTarget;
import ai.pipestream.confluence.v1.BulkTransitionSpaceType;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentPermissionGrant;
import ai.pipestream.confluence.v1.ContentPermissionOperation;
import ai.pipestream.confluence.v1.ContentPermissionPrincipal;
import ai.pipestream.confluence.v1.ContentPermissionPrincipalType;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentRestrictionState;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.DeleteContentPermissionsRequest;
import ai.pipestream.confluence.v1.GenerateSpacePermissionTransitionCombinationsRequest;
import ai.pipestream.confluence.v1.GenerateSpacePermissionTransitionCombinationsResponse;
import ai.pipestream.confluence.v1.GetSpacePermissionTransitionTaskRequest;
import ai.pipestream.confluence.v1.GetSpacePermissionTransitionTaskResponse;
import ai.pipestream.confluence.v1.ListGroupsRequest;
import ai.pipestream.confluence.v1.ListGroupsResponse;
import ai.pipestream.confluence.v1.ListSpacePermissionTransitionCombinationsRequest;
import ai.pipestream.confluence.v1.ListSpacePermissionTransitionCombinationsResponse;
import ai.pipestream.confluence.v1.ListSpaceRoleAssignmentsRequest;
import ai.pipestream.confluence.v1.ListSpaceRoleAssignmentsResponse;
import ai.pipestream.confluence.v1.ListSpaceRolesRequest;
import ai.pipestream.confluence.v1.ListSpaceRolesResponse;
import ai.pipestream.confluence.v1.Principal;
import ai.pipestream.confluence.v1.PrincipalType;
import ai.pipestream.confluence.v1.SetContentPermissionsRequest;
import ai.pipestream.confluence.v1.SetRestrictionStateRequest;
import ai.pipestream.confluence.v1.SpaceRoleAssignment;
import ai.pipestream.integration.v1.EntityRef;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * The action steps on access control: content permissions, space permission assignments and the
 * bulk space role transitions.
 */
final class AccessActionSteps extends ActionProofSteps {

    AccessActionSteps(ActionProofSteps shared) {
        super(shared);
    }

    /** The access control of the page: each action sends the receipt of every access entity it changed. */
    void accessSteps(String pageId, String me) throws Exception {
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
    void ownAssignments(String spaceId, String me) {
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
    void bulk(String spaceId) {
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
}
