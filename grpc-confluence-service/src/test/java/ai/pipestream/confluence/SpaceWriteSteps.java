package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The write steps of space properties and of the run's own space: settings, permissions,
 * templates, look and feel and role transitions.
 */
final class SpaceWriteSteps extends WriteSteps {

    SpaceWriteSteps(WriteSteps shared) {
        super(shared);
    }

    /** Space permissions the run's own space can lose for a moment. */
    private static final Set<SpacePermissionOperationKey> SPARE_SPACE_OPERATIONS = Set.of(
            SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_EXPORT,
            SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_ARCHIVE,
            SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_RESTRICT_CONTENT);

    void spaceProperties(Space space) {
        AtomicReference<SpaceProperty> created = new AtomicReference<>();
        step("CreateSpaceProperty", "CreateSpaceProperty", () -> {
            Runnable create = () -> {
                SpaceProperty made = stub().createSpaceProperty(CreateSpacePropertyRequest.newBuilder()
                        .setSpaceId(space.getId()).setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                        .setCustomKey(run).setValue(plainValue("one")).build()).getProperty();
                created.set(made);
                cleanups.add(() -> {
                    try {
                        stub().deleteSpaceProperty(DeleteSpacePropertyRequest.newBuilder()
                                .setSpaceId(space.getId()).setPropertyId(made.getId()).build());
                    } catch (StatusRuntimeException e) {
                        if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                            leftBehind.add("space property " + made.getId() + ": " + describe(e));
                        }
                    }
                });
            };
            if (backend.nonAdmin()) {
                return AdminOnly.CREATE_SPACE_PROPERTY.refused(create);
            }
            create.run();
            SpaceProperty property = created.get();
            SpaceProperty read = stub().getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build()).getProperty();
            check(read.getValue().equals(plainValue("one")), "the value read back differs: " + read.getValue());
            return "property " + property.getId() + "; value identical";
        });
        step("UpdateSpaceProperty", "UpdateSpaceProperty", () -> {
            SpaceProperty property = require(created.get(), "no space property was created");
            stub().updateSpaceProperty(UpdateSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId())
                    .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(run)
                    .setValue(plainValue("two"))
                    .setExpectedVersion(property.getVersion().getNumber()).build());
            SpaceProperty read = stub().getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build()).getProperty();
            check(read.getValue().equals(plainValue("two")), "the value read back differs: " + read.getValue());
            return "version " + read.getVersion().getNumber();
        });
        step("DeleteSpaceProperty", "DeleteSpaceProperty", () -> {
            SpaceProperty property = require(created.get(), "no space property was created");
            stub().deleteSpaceProperty(DeleteSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build());
            expectNotFound(() -> stub().getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                    .setSpaceId(space.getId()).setPropertyId(property.getId()).build()));
            return "property gone";
        });
    }

    /** Renames the run's own space and changes its settings and labels. */
    void ownSpaceSettings(AtomicReference<Space> ownSpace) {
        step("UpdateSpace", "UpdateSpace (name and description)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String name = run + " renamed";
            Space updated = stub().updateSpace(UpdateSpaceRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setName(name)
                    .setDescription("Renamed by the live write run " + run).build()).getSpace();
            check(updated.getName().equals(name), "the name answered is " + updated.getName());
            Space read = stub().getSpace(GetSpaceRequest.newBuilder().setId(created.getId())
                    .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_PLAIN).build())
                    .getSpace();
            check(read.getName().equals(name), "the name read back is " + read.getName());
            check(read.getDescription().getPlain().getValue().contains("Renamed by the live write run"),
                    "the description read back is " + read.getDescription().getPlain().getValue());
            return "name and description read back";
        });
        AtomicReference<SpaceSettings> before = new AtomicReference<>();
        step("GetSpaceSettings", "GetSpaceSettings", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SpaceSettings settings = stub().getSpaceSettings(GetSpaceSettingsRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build()).getSettings();
            before.set(settings);
            return "route override: " + settings.getRouteOverrideEnabled() + "; content mode: "
                    + settings.getContentMode();
        });
        step("UpdateSpaceSettings", "UpdateSpaceSettings (route override)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            boolean wanted = !require(before.get(), "the settings were not read").getRouteOverrideEnabled();
            SpaceSettings updated = stub().updateSpaceSettings(UpdateSpaceSettingsRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setRouteOverrideEnabled(wanted).build()).getSettings();
            check(updated.getRouteOverrideEnabled() == wanted, "the setting answered is "
                    + updated.getRouteOverrideEnabled());
            SpaceSettings read = stub().getSpaceSettings(GetSpaceSettingsRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build()).getSettings();
            check(read.getRouteOverrideEnabled() == wanted, "the setting read back is "
                    + read.getRouteOverrideEnabled());
            return "route override " + !wanted + " -> " + wanted + ", read back";
        });
        String label = "live-space-" + run.substring(run.length() - 8);
        boolean labelled = step("AddSpaceLabels", "AddSpaceLabels", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            AddSpaceLabelsResponse added = stub().addSpaceLabels(AddSpaceLabelsRequest.newBuilder()
                    .setSpaceKey(created.getKey())
                    .addLabels(LabelInput.newBuilder().setName(label))
                    .addLabels(LabelInput.newBuilder().setPrefix(LabelPrefix.LABEL_PREFIX_GLOBAL)
                            .setName(label + "-b"))
                    .build());
            List<String> answered = added.getLabelsList().stream().map(Label::getName).toList();
            check(answered.containsAll(List.of(label, label + "-b")), "the labels answered are " + answered);
            List<String> read = spaceLabels(created.getId());
            check(read.containsAll(List.of(label, label + "-b")), "the labels read back are " + read);
            return added.getLabelsCount() + " label(s) on the space";
        });
        step("RemoveSpaceLabel", "RemoveSpaceLabel", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            if (!labelled) {
                throw new Skip("no label was added");
            }
            stub().removeSpaceLabel(RemoveSpaceLabelRequest.newBuilder().setSpaceKey(created.getKey())
                    .setName(label).setPrefix(LabelPrefix.LABEL_PREFIX_GLOBAL).build());
            List<String> read = spaceLabels(created.getId());
            check(!read.contains(label) && read.contains(label + "-b"), "labels after the removal: " + read);
            return "label gone, the other kept";
        });
    }

    private List<String> spaceLabels(String spaceId) {
        return stub().getSpace(GetSpaceRequest.newBuilder().setId(spaceId)
                .setInclude(SpaceIncludes.newBuilder().setLabels(true)).build()).getSpace()
                .getLabelsList().stream().map(Label::getName).toList();
    }

    /**
     * Removes one permission of the run's own space and adds it again. A site on space roles
     * may refuse these routes; the steps are then SKIPPED.
     */
    void ownSpacePermissions(AtomicReference<Space> ownSpace) {
        AtomicReference<SpacePermissionAssignment> removed = new AtomicReference<>();
        optional("RemoveSpacePermission", "RemoveSpacePermission", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SpacePermissionAssignment target = null;
            for (SpacePermissionAssignment assignment : spacePermissions(created.getId())) {
                SpacePermissionOperationKey key = assignment.getOperation().getKey();
                boolean spare = key == SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_EXPORT;
                if (spare || (target == null && SPARE_SPACE_OPERATIONS.contains(key))) {
                    target = assignment;
                    if (spare) {
                        break;
                    }
                }
            }
            SpacePermissionAssignment chosen = require(target,
                    "the space lists no permission the run can do without");
            stub().removeSpacePermission(RemoveSpacePermissionRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setPermissionId(chosen.getId()).build());
            removed.set(chosen);
            check(spacePermissions(created.getId()).stream()
                    .noneMatch(assignment -> assignment.getId().equals(chosen.getId())),
                    "the permission is still listed");
            return chosen.getOperation().getKey() + " on " + chosen.getOperation().getTargetType()
                    + " of a " + chosen.getPrincipal().getType() + " is no longer listed";
        });
        optional("AddSpacePermission", "AddSpacePermission (the removed one again)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SpacePermissionAssignment wanted = require(removed.get(), "no permission was removed");
            SpacePermissionAssignment added = stub().addSpacePermission(AddSpacePermissionRequest
                    .newBuilder().setSpaceKey(created.getKey()).setPrincipal(wanted.getPrincipal())
                    .setOperation(wanted.getOperation()).build()).getPermission();
            check(!added.getId().isEmpty(), "no permission id was answered");
            check(spacePermissions(created.getId()).stream().anyMatch(assignment ->
                    assignment.getPrincipal().equals(wanted.getPrincipal())
                            && assignment.getOperation().equals(wanted.getOperation())),
                    "the permission is not listed again");
            return "permission " + added.getId() + " listed again";
        });
        optional("SetSpaceCustomContentPermissions", "SetSpaceCustomContentPermissions", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String type = require(backend.customContentType(), "no custom content type to name");
            stub().setSpaceCustomContentPermissions(SetSpaceCustomContentPermissionsRequest.newBuilder()
                    .setSpaceKey(created.getKey())
                    .setPrincipal(SpacePermissionPrincipal.newBuilder()
                            .setType(SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_USER)
                            .setId(created.getAuthorId()))
                    .addOperations(SpaceCustomContentPermission.newBuilder()
                            .setKey(SpaceCustomContentOperation.SPACE_CUSTOM_CONTENT_OPERATION_READ)
                            .setTarget(type).setAccess(true))
                    .build());
            return "read access to the custom content type set for the caller";
        });
    }

    private List<SpacePermissionAssignment> spacePermissions(String spaceId) {
        List<SpacePermissionAssignment> assignments = new ArrayList<>();
        stub().listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest.newBuilder()
                .setSpaceId(spaceId).build())
                .forEachRemaining(row -> assignments.add(row.getAssignment()));
        return assignments;
    }

    /** Creates, changes and deletes a page template of the run's own space. */
    void ownSpaceTemplates(AtomicReference<Space> ownSpace) {
        AtomicReference<String> templateId = new AtomicReference<>();
        String name = run + " template";
        step("CreateContentTemplate", "CreateContentTemplate", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            ContentTemplate made = stub().createContentTemplate(CreateContentTemplateRequest
                    .newBuilder().setName(name).setBody(storage("<p>template of " + run + "</p>"))
                    .setDescription("Created by the live write run")
                    .addLabels(LabelInput.newBuilder().setName("live-template"))
                    .setSpaceKey(created.getKey()).build()).getTemplate();
            check(!made.getTemplateId().isEmpty(), "no template id was answered");
            templateId.set(made.getTemplateId());
            cleanups.add(() -> {
                if (templateId.get() != null && ownSpace.get() != null) {
                    remove("template " + made.getTemplateId(), () -> stub().deleteContentTemplate(
                            DeleteContentTemplateRequest.newBuilder()
                                    .setTemplateId(made.getTemplateId()).build()));
                }
            });
            ContentTemplate read = stub().getContentTemplate(GetContentTemplateRequest.newBuilder()
                    .setTemplateId(made.getTemplateId()).setIncludeBody(true).build()).getTemplate();
            check(read.getName().equals(name), "the name read back is " + read.getName());
            check(read.getBody().getStorage().getValue().contains("template of " + run),
                    "the body read back is " + read.getBody().getStorage().getValue());
            check(templateIds(created.getKey()).contains(made.getTemplateId()),
                    "the space does not list the template");
            return "template " + made.getTemplateId() + " (" + read.getTemplateType() + "), labels "
                    + read.getLabelsList().stream().map(Label::getName).toList();
        });
        step("UpdateContentTemplate", "UpdateContentTemplate", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String id = require(templateId.get(), "no template was created");
            ContentTemplate updated = stub().updateContentTemplate(UpdateContentTemplateRequest
                    .newBuilder().setTemplateId(id).setName(name + " edited")
                    .setBody(storage("<p>edited template of " + run + "</p>"))
                    .setDescription("Edited by the live write run")
                    .setSpaceKey(created.getKey()).build()).getTemplate();
            check(updated.getName().equals(name + " edited"),
                    "the name answered is " + updated.getName());
            ContentTemplate read = stub().getContentTemplate(GetContentTemplateRequest.newBuilder()
                    .setTemplateId(id).setIncludeBody(true).build()).getTemplate();
            check(read.getName().equals(name + " edited"), "the name read back is " + read.getName());
            check(read.getBody().getStorage().getValue().contains("edited template"),
                    "the body read back is " + read.getBody().getStorage().getValue());
            return "name, description and body read back";
        });
        step("DeleteContentTemplate", "DeleteContentTemplate", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            String id = require(templateId.get(), "no template was created");
            stub().deleteContentTemplate(DeleteContentTemplateRequest.newBuilder()
                    .setTemplateId(id).build());
            templateId.set(null);
            check(!templateIds(created.getKey()).contains(id), "the space still lists the template");
            return "the space no longer lists the template";
        });
    }

    private List<String> templateIds(String spaceKey) {
        List<String> ids = new ArrayList<>();
        stub().listContentTemplates(ListContentTemplatesRequest.newBuilder().setSpaceKey(spaceKey)
                .build()).forEachRemaining(row -> ids.add(row.getTemplate().getTemplateId()));
        return ids;
    }

    /** The theme and the look and feel of the run's own space. */
    void ownSpaceLookAndFeel(AtomicReference<Space> ownSpace) {
        optional("SetSpaceTheme", "SetSpaceTheme", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            Iterator<ListThemesResponse> themes = stub().listThemes(
                    ListThemesRequest.getDefaultInstance());
            if (!themes.hasNext()) {
                throw new Skip("the site lists no theme");
            }
            String themeKey = themes.next().getTheme().getThemeKey();
            Theme set = stub().setSpaceTheme(SetSpaceThemeRequest.newBuilder()
                    .setSpaceKey(created.getKey()).setThemeKey(themeKey).build()).getTheme();
            check(set.getThemeKey().equals(themeKey), "the theme answered is " + set.getThemeKey());
            Theme read = stub().getSpaceTheme(GetSpaceThemeRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build()).getTheme();
            check(read.getThemeKey().equals(themeKey), "the theme read back is " + read.getThemeKey());
            return "theme " + themeKey + " read back";
        });
        optional("ResetSpaceTheme", "ResetSpaceTheme", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            stub().resetSpaceTheme(ResetSpaceThemeRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build());
            try {
                Theme read = stub().getSpaceTheme(GetSpaceThemeRequest.newBuilder()
                        .setSpaceKey(created.getKey()).build()).getTheme();
                return "the space then reads theme \"" + read.getThemeKey() + "\"";
            } catch (StatusRuntimeException e) {
                check(e.getStatus().getCode() == Status.Code.NOT_FOUND, "the read answered "
                        + describe(e));
                return "the space then has no theme of its own (NOT_FOUND)";
            }
        });
        String colour = "#123456";
        optional("UpdateCustomLookAndFeel", "UpdateCustomLookAndFeel (own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            LookAndFeelSettings before = lookAndFeel(created.getKey());
            LookAndFeel base = before.hasCustom() ? before.getCustom() : before.getGlobal();
            LookAndFeel answered = stub().updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest
                    .newBuilder().setSpaceKey(created.getKey())
                    .setLookAndFeel(base.toBuilder()
                            .setHeadings(LookAndFeelColor.newBuilder().setColor(colour)))
                    .build()).getLookAndFeel();
            check(answered.getHeadings().getColor().equalsIgnoreCase(colour),
                    "the heading colour answered is " + answered.getHeadings().getColor());
            LookAndFeel read = lookAndFeel(created.getKey()).getCustom();
            check(read.getHeadings().getColor().equalsIgnoreCase(colour),
                    "the heading colour read back is " + read.getHeadings().getColor());
            check(read.getLinks().equals(base.getLinks()), "the link colour changed to "
                    + read.getLinks().getColor());
            return "heading colour " + colour + " read back; selected was " + before.getSelected();
        });
        optional("SelectLookAndFeel", "SelectLookAndFeel (own space, global then custom)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            SelectLookAndFeelResponse global = stub().selectLookAndFeel(SelectLookAndFeelRequest
                    .newBuilder().setSpaceKey(created.getKey())
                    .setType(LookAndFeelType.LOOK_AND_FEEL_TYPE_GLOBAL).build());
            check(global.getType() == LookAndFeelType.LOOK_AND_FEEL_TYPE_GLOBAL,
                    "the selection answered is " + global.getType());
            LookAndFeelType read = lookAndFeel(created.getKey()).getSelected();
            check(read == LookAndFeelType.LOOK_AND_FEEL_TYPE_GLOBAL,
                    "the selection read back is " + read);
            try {
                stub().selectLookAndFeel(SelectLookAndFeelRequest.newBuilder()
                        .setSpaceKey(created.getKey())
                        .setType(LookAndFeelType.LOOK_AND_FEEL_TYPE_CUSTOM).build());
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.ABORTED) {
                    throw e;
                }
                return "global read back; custom refused: " + describe(e);
            }
            LookAndFeelType custom = lookAndFeel(created.getKey()).getSelected();
            check(custom == LookAndFeelType.LOOK_AND_FEEL_TYPE_CUSTOM,
                    "the selection read back after the second change is " + custom);
            return "global, then custom, each read back";
        });
        optional("ResetCustomLookAndFeel", "ResetCustomLookAndFeel (own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            stub().resetCustomLookAndFeel(ResetCustomLookAndFeelRequest.newBuilder()
                    .setSpaceKey(created.getKey()).build());
            LookAndFeelSettings read = lookAndFeel(created.getKey());
            check(!read.getCustom().getHeadings().getColor().equalsIgnoreCase(colour),
                    "the custom heading colour is still " + colour);
            return "the custom heading colour is back to \""
                    + read.getCustom().getHeadings().getColor() + "\"";
        });
    }

    private LookAndFeelSettings lookAndFeel(String spaceKey) {
        return stub().getLookAndFeelSettings(GetLookAndFeelSettingsRequest.newBuilder()
                .setSpaceKey(spaceKey).build()).getSettings();
    }

    /**
     * Refreshes the site's space permission combinations (a site on space
     * roles answers NOT_FOUND, a SKIPPED row), then assigns a role
     * for the first combination and removes its access, both in the run's own
     * space alone; each waits for its transition task.
     */
    void ownSpaceTransitions(AtomicReference<Space> ownSpace) {
        optional("GenerateSpacePermissionTransitionCombinations", "GenerateSpacePermissionTransitionCombinations",
                () -> awaitTransition(stub().generateSpacePermissionTransitionCombinations(
                        GenerateSpacePermissionTransitionCombinationsRequest.getDefaultInstance()).getTask()
                        .getTaskId()));
        AtomicReference<BulkTransitionCombinationEntry> combination = new AtomicReference<>();
        step("BulkAssignSpaceRoles", "BulkAssignSpaceRoles (the run's own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            Iterator<ListSpacePermissionTransitionCombinationsResponse> listed = stub()
                    .listSpacePermissionTransitionCombinations(
                            ListSpacePermissionTransitionCombinationsRequest.getDefaultInstance());
            if (!listed.hasNext()) {
                throw new Skip("the site lists no permission combination that no role covers");
            }
            BulkTransitionCombinationEntry entry = listed.next().getCombination();
            listed.forEachRemaining(rest -> { });
            combination.set(entry);
            Iterator<ListSpaceRolesResponse> roles = stub().listSpaceRoles(ListSpaceRolesRequest.getDefaultInstance());
            String role = roles.hasNext() ? roles.next().getRole().getId() : "";
            roles.forEachRemaining(rest -> { });
            if (role.isEmpty()) {
                throw new Skip("the site lists no space role");
            }
            BulkTransitionRoleAssignment.Builder assignment = BulkTransitionRoleAssignment.newBuilder()
                    .setPermissionCombinationId(entry.getCombinationId());
            entry.getTypedPrincipalTypesList().stream()
                    .filter(type -> type != BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_UNSPECIFIED)
                    .forEach(type -> assignment.addPrincipalTypeAssignments(BulkTransitionPrincipalTypeAssignment
                            .newBuilder().setPrincipalType(type).setRoleId(role)));
            if (assignment.getPrincipalTypeAssignmentsCount() == 0) {
                throw new Skip("the combination names no principal type");
            }
            return awaitTransition(stub().bulkAssignSpaceRoles(BulkAssignSpaceRolesRequest.newBuilder()
                    .addAssignments(assignment).setSpaceSelection(only(created)).build()).getTask().getTaskId());
        });
        step("BulkRemoveSpaceAccess", "BulkRemoveSpaceAccess (the run's own space)", () -> {
            Space created = require(ownSpace.get(), "no space was created");
            BulkTransitionCombinationEntry entry = combination.get();
            if (entry == null) {
                throw new Skip("no permission combination was listed for the role assignment");
            }
            return awaitTransition(stub().bulkRemoveSpaceAccess(BulkRemoveSpaceAccessRequest.newBuilder()
                    .addPermissionCombinationIds(entry.getCombinationId()).setSpaceSelection(only(created))
                    .build()).getTask().getTaskId());
        });
    }

    /** The selection of one space. */
    private static BulkTransitionSpaceSelection only(Space space) {
        return BulkTransitionSpaceSelection.newBuilder()
                .setSpaceType(BulkTransitionSpaceType.BULK_TRANSITION_SPACE_TYPE_SPECIFIC)
                .addSelectedSpaces(BulkTransitionSpaceTarget.newBuilder().setId(space.getId())).build();
    }

    /** Reads a space permission transition task until it has completed. */
    private String awaitTransition(String taskId) throws InterruptedException {
        check(!taskId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 60; attempt++) {
            BulkTransitionTaskStatusResponse task = stub().getSpacePermissionTransitionTask(
                    GetSpacePermissionTransitionTaskRequest.newBuilder().setTaskId(taskId).build()).getTask();
            switch (task.getStatus()) {
                case BULK_TRANSITION_TASK_STATUS_COMPLETED -> {
                    return "task " + taskId + " completed";
                }
                case BULK_TRANSITION_TASK_STATUS_FAILED -> throw new AssertionError("task " + taskId
                        + " failed: " + task.getErrorMessage());
                default -> backend.tape().pause(Duration.ofSeconds(2));
            }
        }
        throw new AssertionError("task " + taskId + " did not complete in two minutes");
    }
}
