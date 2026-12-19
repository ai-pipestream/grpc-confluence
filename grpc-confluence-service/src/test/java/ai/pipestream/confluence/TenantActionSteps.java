package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.CreateGroupRequest;
import ai.pipestream.confluence.v1.CreateSpaceRequest;
import ai.pipestream.confluence.v1.CreateSpaceRoleRequest;
import ai.pipestream.confluence.v1.CreateSpaceRoleResponse;
import ai.pipestream.confluence.v1.DeleteGroupRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRoleRequest;
import ai.pipestream.confluence.v1.ListSpacePermissionsRequest;
import ai.pipestream.confluence.v1.ListSpacePermissionsResponse;
import ai.pipestream.confluence.v1.ListSpaceRolesRequest;
import ai.pipestream.confluence.v1.ListSpaceRolesResponse;
import ai.pipestream.confluence.v1.RemoveGroupMemberRequest;
import ai.pipestream.confluence.v1.UpdateSpaceRoleRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.WriteReceipt;
import io.grpc.StatusRuntimeException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** The action steps on a space, a group and a space role of the run's own. */
final class TenantActionSteps extends ActionProofSteps {

    private final AccessActionSteps access;

    TenantActionSteps(ActionProofSteps shared, AccessActionSteps access) {
        super(shared);
        this.access = access;
    }

    /**
     * Makes a space, takes one role assignment from it and sets it again, or
     * makes one and takes it away when the space lists the caller's alone,
     * each through its action, and has the space deleted.
     *
     * @param me the account id of the caller
     */
    void ownSpace(String me) {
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
            access.ownAssignments(spaceId, me);
            access.bulk(spaceId);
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

    /**
     * Makes a group, adds the caller to it, removes the caller, adds the
     * caller again and deletes the group, each through its action, and
     * notes how long Confluence takes to serve each change.
     *
     * @param me the account id of the caller
     */
    void ownGroup(String me) throws InterruptedException {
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

    /** Makes, changes and deletes a space role: each action answers its result alone. */
    void ownRole() throws InterruptedException {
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
}
