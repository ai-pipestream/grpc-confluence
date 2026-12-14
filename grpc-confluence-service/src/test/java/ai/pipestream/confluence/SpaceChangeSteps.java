package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/** The change steps of the run's own space: create, role assignments and delete. */
final class SpaceChangeSteps extends ChangeSteps {

    SpaceChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    private boolean rolesSet;
    private boolean roleChanged;

    String createSpace() {
        fixture.ownSpace = stub().createSpace(CreateSpaceRequest.newBuilder().setName(run).setKey(ownSpaceKey)
                .setDescription("Created by the live change run " + run).build()).getSpace();
        cleanups.add(() -> {
            if (fixture.ownSpace != null) {
                try {
                    stub().deleteSpace(DeleteSpaceRequest.newBuilder().setKey(ownSpaceKey).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                        throw e;
                    }
                }
            }
        });
        return "space " + fixture.ownSpace.getKey();
    }

    String spaceCreatedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED),
                c -> c.getEntity().hasSpace() && c.getEntity().getEntityId().equals(fixture.ownSpace.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT);
        check(change.getEntity().getSpace().getKey().equals(ownSpaceKey),
                "re-read key " + change.getEntity().getSpace().getKey());
        return event(change) + " -> space upsert";
    }

    String deleteSpace() {
        String task = stub().deleteSpace(DeleteSpaceRequest.newBuilder().setKey(ownSpaceKey).build())
                .getTaskId();
        return task.isEmpty() ? "deleted" : "delete task answered";
    }

    String spaceDeletedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED),
                c -> c.getEntity().getEntityId().equals(fixture.ownSpace.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        fixture.ownSpace = null;
        return event(change) + " -> space delete";
    }

    // --- space permissions -----------------------------------------------------------------

    String setSpaceRoles() throws Skip {
        if (fixture.ownSpace == null) {
            throw new Skip("the own space was not created");
        }
        List<SpaceRoleAssignment> existing = new ArrayList<>();
        int answered;
        try {
            stub().listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(fixture.ownSpace.getId()).build())
                    .forEachRemaining(next -> existing.add(next.getAssignment()));
            if (existing.isEmpty()) {
                throw new Skip("the space has no role assignment to re-set");
            }
            answered = stub().setSpaceRoleAssignments(SetSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(fixture.ownSpace.getId()).addAssignments(existing.getFirst()).build())
                    .getAssignmentsCount();
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        rolesSet = true;
        return "one of " + existing.size() + " assignment(s) set again; " + answered + " answered";
    }

    /** Gives one principal of the own space, not the caller, another role. */
    String changeSpaceRole() throws Skip {
        if (fixture.ownSpace == null) {
            throw new Skip("the own space was not created");
        }
        try {
            List<SpaceRoleAssignment> existing = new ArrayList<>();
            stub().listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(fixture.ownSpace.getId()).build())
                    .forEachRemaining(next -> existing.add(next.getAssignment()));
            SpaceRoleAssignment target = null;
            for (SpaceRoleAssignment assignment : existing) {
                if (!assignment.getPrincipal().getPrincipalId().equals(fixture.page.getAuthorId())) {
                    target = assignment;
                    break;
                }
            }
            if (target == null) {
                throw new Skip("the space has no role assignment of another principal");
            }
            String other = null;
            for (Iterator<ListSpaceRolesResponse> roles = stub().listSpaceRoles(
                    ListSpaceRolesRequest.getDefaultInstance()); roles.hasNext();) {
                String id = roles.next().getRole().getId();
                if (!id.equals(target.getRoleId())) {
                    other = id;
                    break;
                }
            }
            if (other == null) {
                throw new Skip("the site has no second space role");
            }
            stub().setSpaceRoleAssignments(SetSpaceRoleAssignmentsRequest.newBuilder()
                    .setSpaceId(fixture.ownSpace.getId())
                    .addAssignments(target.toBuilder().setRoleId(other)).build());
            roleChanged = true;
            return "a " + target.getPrincipal().getPrincipalType() + " moved from role "
                    + target.getRoleId() + " to role " + other;
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
    }

    String spaceRoleChangeEvent() throws Exception {
        if (!roleChanged) {
            throw new Skip("no role assignment was changed");
        }
        ConfluenceChange change = expectUnsure(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED),
                "space permissions",
                c -> c.getEntity().hasSpace() && c.getEntity().getEntityId().equals(fixture.ownSpace.getId()));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> space upsert with its permissions read again";
    }

    String spacePermissionsEvent() throws Exception {
        if (!rolesSet) {
            throw new Skip("no role assignment was set");
        }
        ConfluenceChange change = expectUnsure(event -> isSpace(event,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED),
                "space permissions",
                c -> c.getEntity().hasSpace() && c.getEntity().getEntityId().equals(fixture.ownSpace.getId()));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> space upsert with its permissions read again";
    }
}
