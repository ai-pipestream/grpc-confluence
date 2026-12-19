package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import com.google.protobuf.Timestamp;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;

/** The tenant-level write steps, the app properties and the audit log. */
final class SiteWriteSteps extends WriteSteps {

    private final SpaceWriteSteps spaces;

    SiteWriteSteps(WriteSteps shared, SpaceWriteSteps spaces) {
        super(shared);
        this.spaces = spaces;
    }

    void tenantLevel(Space space, boolean admin) {
        if (!admin) {
            skipAll("tenant-level, not run", "CreateSpace", "UpdateSpace", "UpdateSpaceSettings",
                    "AddSpaceLabels", "RemoveSpaceLabel", "RemoveSpacePermission", "AddSpacePermission",
                    "SetSpaceCustomContentPermissions", "CreateContentTemplate",
                    "UpdateContentTemplate", "DeleteContentTemplate", "SetSpaceTheme",
                    "ResetSpaceTheme", "UpdateCustomLookAndFeel", "SelectLookAndFeel",
                    "ResetCustomLookAndFeel", "DeleteSpace", "CreateSpaceRole",
                    "UpdateSpaceRole", "DeleteSpaceRole", "SetSpaceRoleAssignments", "InviteByEmail",
                    "EnableAdminKey", "DisableAdminKey", "GenerateSpacePermissionTransitionCombinations",
                    "BulkAssignSpaceRoles", "BulkRemoveSpaceAccess");
            return;
        }
        AtomicReference<Space> ownSpace = new AtomicReference<>();
        step("CreateSpace", "CreateSpace", () -> {
            String key = "LW" + run.substring(run.length() - 8).toUpperCase(Locale.ROOT);
            Space created = stub().createSpace(CreateSpaceRequest.newBuilder().setName(run)
                    .setKey(key).setDescription("Created by the live write run " + run).build())
                    .getSpace();
            ownSpace.set(created);
            cleanups.add(() -> {
                if (ownSpace.get() != null) {
                    remove("space " + created.getKey(), () -> stub().deleteSpace(
                            DeleteSpaceRequest.newBuilder().setKey(created.getKey()).build()));
                }
            });
            Space read = stub().getSpace(GetSpaceRequest.newBuilder().setId(created.getId()).build())
                    .getSpace();
            check(read.getKey().equals(key), "the key read back is " + read.getKey());
            return "space " + created.getKey();
        });
        spaces.ownSpaceSettings(ownSpace);
        spaces.ownSpacePermissions(ownSpace);
        spaces.ownSpaceTemplates(ownSpace);
        spaces.ownSpaceLookAndFeel(ownSpace);
        spaces.ownSpaceTransitions(ownSpace);
        step("DeleteSpace", "DeleteSpace", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String task = stub().deleteSpace(DeleteSpaceRequest.newBuilder()
                    .setKey(created.getKey()).build()).getTaskId();
            check(!task.isEmpty(), "no task id was answered");
            ownSpace.set(null);
            awaitTask(task);
            for (int attempt = 0; attempt < 30; attempt++) {
                try {
                    stub().getSpace(GetSpaceRequest.newBuilder().setId(created.getId()).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                        return "task " + task + "; the space is gone";
                    }
                    throw e;
                }
                backend.tape().pause(Duration.ofSeconds(2));
            }
            leftBehind.add("space " + created.getKey() + ": still there a minute after task " + task);
            throw new AssertionError("the space is still there a minute after the delete");
        });
        // Confluence refuses a role name as long as the run's own name.
        String roleName = "lw-" + run.substring(run.length() - 8);
        AtomicReference<SpaceRole> role = new AtomicReference<>();
        step("CreateSpaceRole", "CreateSpaceRole", () -> {
            List<String> permissions = new ArrayList<>();
            Iterator<ListSpacePermissionsResponse> available = stub().listSpacePermissions(
                    ListSpacePermissionsRequest.getDefaultInstance());
            if (available.hasNext()) {
                permissions.add(available.next().getPermission().getId());
            }
            SpaceRole created = stub().createSpaceRole(CreateSpaceRoleRequest.newBuilder()
                    .setName(roleName).setDescription("live write run")
                    .addAllSpacePermissions(permissions).build()).getRole();
            role.set(created);
            cleanups.add(() -> {
                if (role.get() != null) {
                    remove("space role " + created.getId(), () -> stub().deleteSpaceRole(
                            DeleteSpaceRoleRequest.newBuilder().setId(created.getId()).build()));
                }
            });
            SpaceRole read = stub().getSpaceRole(GetSpaceRoleRequest.newBuilder()
                    .setId(created.getId()).build()).getRole();
            check(read.getName().equals(roleName), "the name read back is " + read.getName());
            return "role " + created.getId();
        });
        step("UpdateSpaceRole", "UpdateSpaceRole", () -> {
            SpaceRole created = require(role.get(), "no space role was created");
            UpdateSpaceRoleResponse updated = stub().updateSpaceRole(UpdateSpaceRoleRequest.newBuilder()
                    .setId(created.getId()).setName(roleName).setDescription("live write run, edited")
                    .addAllSpacePermissions(created.getSpacePermissionsList()).build());
            return "task " + updated.getTaskId();
        });
        step("SetSpaceRoleAssignments", "SetSpaceRoleAssignments (re-sets one existing assignment)", () -> {
            Iterator<ListSpaceRoleAssignmentsResponse> existing = stub().listSpaceRoleAssignments(
                    ListSpaceRoleAssignmentsRequest.newBuilder().setSpaceId(space.getId()).build());
            if (!existing.hasNext()) {
                throw new Skip("the space has no role assignment to re-set");
            }
            SpaceRoleAssignment assignment = existing.next().getAssignment();
            SetSpaceRoleAssignmentsResponse response = stub().setSpaceRoleAssignments(
                    SetSpaceRoleAssignmentsRequest.newBuilder().setSpaceId(space.getId())
                            .addAssignments(assignment).build());
            return response.getAssignmentsCount() + " assignment(s) answered";
        });
        step("DeleteSpaceRole", "DeleteSpaceRole", () -> {
            SpaceRole created = require(role.get(), "no space role was created");
            String task = stub().deleteSpaceRole(DeleteSpaceRoleRequest.newBuilder()
                    .setId(created.getId()).build()).getTaskId();
            role.set(null);
            String state = awaitTask(task);
            Iterator<ListSpaceRolesResponse> roles = stub().listSpaceRoles(
                    ListSpaceRolesRequest.getDefaultInstance());
            while (roles.hasNext()) {
                if (roles.next().getRole().getId().equals(created.getId())) {
                    leftBehind.add("space role " + created.getId() + ": still listed after task " + task);
                    throw new AssertionError("the role is still listed after " + state);
                }
            }
            return state + "; the role is no longer listed";
        });
        step("InviteByEmail", "InviteByEmail", () -> {
            String invitee = backend.inviteEmail();
            if (invitee == null) {
                throw new Skip("no address to invite (set CONFLUENCE_LIVE_WRITE_INVITE_EMAIL)");
            }
            stub().inviteByEmail(InviteByEmailRequest.newBuilder().addEmails(invitee).build());
            return "one address invited";
        });
        boolean enabled = step("EnableAdminKey", "EnableAdminKey", () -> {
            stub().enableAdminKey(EnableAdminKeyRequest.newBuilder().setDurationInMinutes(1).build());
            cleanups.add(() -> remove("admin key", () -> stub().disableAdminKey(
                    DisableAdminKeyRequest.getDefaultInstance())));
            stub().getAdminKey(GetAdminKeyRequest.getDefaultInstance());
            return "admin key read back";
        });
        step("DisableAdminKey", "DisableAdminKey", () -> {
            if (!enabled) {
                throw new Skip("no admin key was enabled");
            }
            stub().disableAdminKey(DisableAdminKeyRequest.getDefaultInstance());
            expectNotFound(() -> stub().getAdminKey(GetAdminKeyRequest.getDefaultInstance()));
            return "admin key gone";
        });
    }

    /** Sets, reads, lists, replaces and deletes one app property of the Forge app. */
    void appProperties() {
        String key = run + "-app";
        AtomicBoolean stored =
                new AtomicBoolean();
        cleanups.add(() -> {
            if (stored.get()) {
                try {
                    stub().deleteAppProperty(DeleteAppPropertyRequest.newBuilder().setKey(key).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                        leftBehind.add("app property " + key + ": " + describe(e));
                    }
                }
            }
        });
        step("SetAppProperty", "SetAppProperty (create)", () -> {
            SetAppPropertyResponse set = stub().setAppProperty(SetAppPropertyRequest.newBuilder()
                    .setKey(key).setValue(plainValue("one")).build());
            stored.set(true);
            check(set.getCreated(), "the property was not reported as created");
            return "created";
        });
        step("GetAppProperty", "GetAppProperty", () -> {
            AppProperty read = stub().getAppProperty(GetAppPropertyRequest.newBuilder()
                    .setKey(key).build()).getProperty();
            check(read.getCustomKey().equals(key), "the key read back differs: " + read.getCustomKey());
            check(read.getValue().equals(plainValue("one")), "the value read back differs: " + read.getValue());
            return "value identical";
        });
        step("ListAppProperties", "ListAppProperties", () -> {
            List<AppProperty> listed = new ArrayList<>();
            stub().listAppProperties(ListAppPropertiesRequest.getDefaultInstance())
                    .forEachRemaining(response -> listed.add(response.getProperty()));
            check(listed.stream().anyMatch(property -> property.getCustomKey().equals(key)
                    && property.getValue().equals(plainValue("one"))),
                    "the property is not listed with its value");
            return "listed among " + listed.size();
        });
        step("SetAppProperty", "SetAppProperty (replace)", () -> {
            SetAppPropertyResponse set = stub().setAppProperty(SetAppPropertyRequest.newBuilder()
                    .setKey(key).setValue(plainValue("two")).build());
            check(!set.getCreated(), "the replaced property was reported as created");
            AppProperty read = stub().getAppProperty(GetAppPropertyRequest.newBuilder()
                    .setKey(key).build()).getProperty();
            check(read.getValue().equals(plainValue("two")), "the value read back differs: " + read.getValue());
            return "replaced; value identical";
        });
        step("SetAppProperty", "SetAppProperty (exact decimal is INVALID_ARGUMENT)", () -> {
            expectCode(Status.Code.INVALID_ARGUMENT, () -> stub().setAppProperty(
                    SetAppPropertyRequest.newBuilder().setKey(key + "-decimal")
                            .setValue(PropertyValue.newBuilder()
                                    .setDecimalValue("1.00000000000000000001")).build()));
            return "INVALID_ARGUMENT, nothing sent";
        });
        step("DeleteAppProperty", "DeleteAppProperty", () -> {
            stub().deleteAppProperty(DeleteAppPropertyRequest.newBuilder().setKey(key).build());
            stored.set(false);
            return "deleted";
        });
        step("GetAppProperty", "GetAppProperty (deleted is NOT_FOUND)", () -> {
            expectCode(Status.Code.NOT_FOUND, () -> stub().getAppProperty(
                    GetAppPropertyRequest.newBuilder().setKey(key).build()));
            return "NOT_FOUND";
        });
        step("DeleteAppProperty", "DeleteAppProperty (missing is NOT_FOUND)", () -> {
            expectCode(Status.Code.NOT_FOUND, () -> stub().deleteAppProperty(
                    DeleteAppPropertyRequest.newBuilder().setKey(key).build()));
            return "NOT_FOUND";
        });
    }

    /** The audit log writes: the retention period set to what it is, and one record of the run. */
    void auditLog(Page parent, boolean admin) {
        if (!admin) {
            skipAll("tenant-level, not run", "SetAuditRetentionPeriod", "CreateAuditRecord");
            return;
        }
        step("SetAuditRetentionPeriod", "SetAuditRetentionPeriod (to its current value)", () -> {
            AuditRetentionPeriod current = stub().getAuditRetentionPeriod(
                    GetAuditRetentionPeriodRequest.getDefaultInstance()).getPeriod();
            AuditRetentionPeriod answered = stub().setAuditRetentionPeriod(
                    SetAuditRetentionPeriodRequest.newBuilder().setPeriod(current).build())
                    .getPeriod();
            check(answered.equals(current), "the period answered is " + describe(answered));
            AuditRetentionPeriod read = stub().getAuditRetentionPeriod(
                    GetAuditRetentionPeriodRequest.getDefaultInstance()).getPeriod();
            check(read.equals(current), "the period read back is " + describe(read));
            return "the period stays " + describe(current);
        });
        step("CreateAuditRecord", "CreateAuditRecord", () -> {
            String summary = "Audit record of " + run;
            Instant before = Instant.now().minusSeconds(120);
            // The caller's own name: a recording replaces a display name, also in the request.
            String author = stub().batchGetUsers(BatchGetUsersRequest.newBuilder()
                    .addAccountIds(parent.getAuthorId()).build()).getUsers(0).getDisplayName();
            AuditRecord made = stub().createAuditRecord(CreateAuditRecordRequest.newBuilder()
                    .setAuthorDisplayName(author).setRemoteAddress("203.0.113.7")
                    .setSummary(summary)
                    .setDescription("Created by a live test of the Confluence connector.")
                    .setCategory("Connector live test")
                    .setAffectedObject(AuditAffectedObject.newBuilder().setName(run)
                            .setObjectType("Page"))
                    .addChangedValues(AuditChangedValue.newBuilder().setName("Status")
                            .setOldValue("draft").setNewValue("current"))
                    .addAssociatedObjects(AuditAffectedObject.newBuilder().setName(backend.spaceKey())
                            .setObjectType("Space")).build()).getRecord();
            check(made.getSummary().equals(summary), "the summary answered is " + made.getSummary());
            check(made.getCategory().equals("Connector live test"),
                    "the category answered is " + made.getCategory());
            String answered = "answered with category \"" + made.getCategory() + "\", "
                    + made.getChangedValuesCount() + " changed value(s), "
                    + made.getAssociatedObjectsCount() + " associated object(s), author "
                    + (made.hasAuthor() ? "set" : "unset") + ", created_at "
                    + (made.hasCreatedAt() ? "set" : "unset");
            if (!backend.tape().live()) {
                return answered;
            }
            // Not recorded: the log holds the names and addresses of everyone who acted on the site.
            backend.tape().mute(true);
            try {
                for (int attempt = 0; attempt < 15; attempt++) {
                    Iterator<ListAuditRecordsResponse> records = stub().listAuditRecords(
                            ListAuditRecordsRequest.newBuilder()
                                    .setStartDate(Timestamp.newBuilder()
                                            .setSeconds(before.getEpochSecond()))
                                    .setMaxResults(2000).build());
                    while (records.hasNext()) {
                        if (records.next().getRecord().getSummary().equals(summary)) {
                            return answered + "; found in the audit log";
                        }
                    }
                    backend.tape().pause(Duration.ofSeconds(2));
                }
            } finally {
                backend.tape().mute(false);
            }
            throw new AssertionError("the record is not in the audit log 30 seconds after the create");
        });
    }
}
