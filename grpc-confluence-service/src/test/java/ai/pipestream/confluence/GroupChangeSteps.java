package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.integration.v1.AclCompleteness;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Predicate;

/** The change steps of a throwaway group: create, members and delete. */
final class GroupChangeSteps extends ChangeSteps {

    GroupChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    /** Most reads of a group or its members while a write to it is not yet read back. */
    private static final int GROUP_READS = 60;
    private static final Duration GROUP_READ_PAUSE = Duration.ofSeconds(3);
    private String groupId;
    private boolean groupDeleted;

    // --- groups ----------------------------------------------------------------------------

    /**
     * Creates the group and reads it back. The create does not always answer
     * who manages the group or its usage; what it does answer must be read
     * back the same. The directory can answer a write late, so each read is
     * retried.
     */
    String createGroup() throws InterruptedException {
        Group group = stub().createGroup(CreateGroupRequest.newBuilder().setName(groupName).build())
                .getGroup();
        check(!group.getId().isEmpty(), "the group answered no id");
        groupId = group.getId();
        String id = groupId;
        cleanups.add(() -> {
            if (!groupDeleted) {
                try {
                    stub().deleteGroup(DeleteGroupRequest.newBuilder().setGroupId(id).build());
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND
                            && e.getStatus().getCode() != Status.Code.INVALID_ARGUMENT) {
                        throw e;
                    }
                }
            }
        });
        check(group.getName().equals(groupName), "the group is named " + group.getName());
        String answered = "managed by " + group.getManagedBy() + ", usage " + group.getUsageType();
        String last = "nothing";
        int reads = 0;
        boolean same = false;
        while (!same && reads < GROUP_READS) {
            if (reads > 0) {
                events.pause(GROUP_READ_PAUSE);
            }
            reads++;
            try {
                Group read = stub().getGroup(GetGroupRequest.newBuilder().setGroupId(groupId).build())
                        .getGroup();
                last = "name " + (read.getName().equals(groupName) ? "as created" : "different")
                        + ", managed by " + read.getManagedBy() + ", usage " + read.getUsageType();
                same = read.getName().equals(groupName)
                        && read.getManagedBy() != GroupManagedBy.GROUP_MANAGED_BY_UNSPECIFIED
                        && (group.getManagedBy() == GroupManagedBy.GROUP_MANAGED_BY_UNSPECIFIED
                                || read.getManagedBy() == group.getManagedBy())
                        && (group.getUsageType() == GroupUsageType.GROUP_USAGE_TYPE_UNSPECIFIED
                                || read.getUsageType() == group.getUsageType());
            } catch (StatusRuntimeException e) {
                last = String.valueOf(e.getStatus().getCode());
            }
        }
        check(same, "CreateGroup answered " + answered + "; after " + reads + " read(s) GetGroup answers "
                + last);
        int listings = 0;
        int listed = 0;
        int older = 0;
        boolean found = false;
        while (!found && listings < GROUP_READS) {
            if (listings > 0) {
                events.pause(GROUP_READ_PAUSE);
            }
            listings++;
            listed = 0;
            older = 0;
            Iterator<ListGroupsResponse> groups = stub().listGroups(ListGroupsRequest.getDefaultInstance());
            while (groups.hasNext()) {
                Group next = groups.next().getGroup();
                listed++;
                found |= next.getId().equals(groupId);
                if (next.getName().startsWith(RUN_PREFIX) && !next.getId().equals(groupId)) {
                    older++;
                }
            }
        }
        check(found, "after " + listings + " listing(s) ListGroups answers " + listed
                + " group(s) without the new one");
        return "create answered " + answered + "; GetGroup answers " + last + " after " + reads
                + " read(s); listed among "
                + listed + " group(s) after " + listings + " listing(s); " + older
                + " group(s) of earlier runs listed";
    }

    private Predicate<ConfluenceEvent> groupEvent(ConfluenceEventAction action) {
        return event -> event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_GROUP
                && event.getAction() == action && event.getContentId().equals(groupId);
    }

    /** A created group is re-read; Forge does not always deliver the event. */
    String groupCreatedEvent() throws Exception {
        Predicate<ConfluenceEvent> match = groupEvent(
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED);
        try {
            events.await(match);
        } catch (AssertionError e) {
            throw new Lost("Forge delivered no group created event: " + e.getMessage());
        }
        Predicate<ConfluenceChange> wanted = c -> c.getEntity().hasGroup()
                && c.getEntity().getEntityId().equals(groupId);
        ConfluenceChange change = find(drain(match, wanted), match, wanted);
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        check(change.getEntity().getGroup().getName().equals(groupName), "re-read name differs");
        check(change.getEntity().getSecurityCompleteness() == AclCompleteness.ACL_COMPLETENESS_COMPLETE,
                "members are " + change.getEntity().getSecurityCompleteness());
        return event(change) + " -> group upsert with its members read";
    }

    private List<String> members() {
        List<String> ids = new ArrayList<>();
        stub().listGroupMembers(ListGroupMembersRequest.newBuilder().setGroupId(groupId).build())
                .forEachRemaining(member -> ids.add(member.getUser().getAccountId()));
        return ids;
    }

    /** Reads the members until they are {@code wanted}; answers the reads it took. */
    private int awaitMembers(List<String> wanted, String when) throws InterruptedException {
        List<String> listed = List.of();
        for (int reads = 1; reads <= GROUP_READS; reads++) {
            if (reads > 1) {
                events.pause(GROUP_READ_PAUSE);
            }
            listed = members();
            if (listed.equals(wanted)) {
                return reads;
            }
        }
        throw new AssertionError(when + " the group has " + listed.size() + " member(s) after "
                + GROUP_READS + " reads, " + (listed.containsAll(wanted) ? "with" : "without")
                + " the caller");
    }

    /** Adds the caller to the group and removes it; the removal is sent even when the add is not read back. */
    String groupMembers() throws Exception {
        if (!memberSteps) {
            throw new Skip("not enabled; set " + ENV_GROUP_MEMBER + "=1");
        }
        String account = fixture.page.getAuthorId();
        stub().addGroupMember(AddGroupMemberRequest.newBuilder().setGroupId(groupId)
                .setAccountId(account).build());
        int added;
        try {
            added = awaitMembers(List.of(account), "after the add");
        } finally {
            stub().removeGroupMember(RemoveGroupMemberRequest.newBuilder().setGroupId(groupId)
                    .setAccountId(account).build());
        }
        int removed = awaitMembers(List.of(), "after the remove");
        return "the caller added (listed after " + added + " read(s)) and removed (gone after "
                + removed + " read(s))";
    }

    /** Deletes the group; it can still read back for a while, so the read is retried. */
    String deleteGroup() throws InterruptedException {
        stub().deleteGroup(DeleteGroupRequest.newBuilder().setGroupId(groupId).build());
        groupDeleted = true;
        for (int attempt = 0; attempt < GROUP_READS; attempt++) {
            if (attempt > 0) {
                events.pause(GROUP_READ_PAUSE);
            }
            try {
                stub().getGroup(GetGroupRequest.newBuilder().setGroupId(groupId).build());
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                check(code == Status.Code.NOT_FOUND || code == Status.Code.INVALID_ARGUMENT,
                        "GetGroup of the deleted group answered " + code);
                return "group deleted; GetGroup answers " + code + " after " + (attempt + 1)
                        + " read(s)";
            }
        }
        throw new AssertionError("the deleted group still reads back after " + GROUP_READS
                + " reads");
    }

    String groupDeletedEvent() throws Exception {
        Predicate<ConfluenceEvent> match = groupEvent(
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED);
        Predicate<ConfluenceChange> wanted = c -> c.getEntity().hasGroup()
                && c.getEntity().getEntityId().equals(groupId)
                && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE;
        Drained drained = drainUntil(match, wanted);
        ConfluenceChange change = find(drained, match, wanted);
        check(change.getEntity().getGroup().getName().equals(groupName), "the delete names "
                + change.getEntity().getGroup().getName());
        String late = "";
        for (ForgeEventQueue.Queued queued : drained.taken()) {
            if (groupEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED).test(queued.event())) {
                late = "; the created event was queued with it, " + lag(queued) + " after it happened";
            }
        }
        return event(change) + " -> group delete" + late;
    }
}
