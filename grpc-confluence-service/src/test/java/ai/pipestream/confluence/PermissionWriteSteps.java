package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.List;

/** The write steps of content permissions, restrictions and classification levels. */
final class PermissionWriteSteps extends WriteSteps {

    PermissionWriteSteps(WriteSteps shared) {
        super(shared);
    }

    void permissions(Page page, String self) {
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

    void classification(Page page, Space space, boolean admin) {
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

    private List<String> permissionHolders(ContentRef ref) {
        List<String> holders = new ArrayList<>();
        stub().listContentPermissions(ListContentPermissionsRequest.newBuilder().setContent(ref).build())
                .forEachRemaining(row -> holders.add(row.getPermission().getPrincipal().getPrincipalId()));
        return holders;
    }
}
