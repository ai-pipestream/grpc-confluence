package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import java.util.List;

/**
 * The live coverage reads of users, data policies, app properties, space properties, permission
 * assignments, groups, search and content states.
 */
final class SpaceCoverage extends LiveCoverageCalls {

    SpaceCoverage(LiveCoverageCalls shared) {
        super(shared);
    }

    /** The page author as a user, a permission check for them and the access check of the configured account; answers their account id. */
    String users(Space space, Page page, String pageId) {
        // --------------------------------------------------------- users --
        String accountId = page != null && !page.getAuthorId().isBlank() ? page.getAuthorId()
                : space.getAuthorId();
        if (accountId.isBlank()) {
            skip("BatchGetUsers", "no account id discovered");
        } else {
            discovered.put("user (page author)", accountId);
            unary("BatchGetUsers", "BatchGetUsers [page author]",
                    s -> s.batchGetUsers(BatchGetUsersRequest.newBuilder().addAccountIds(accountId).build()),
                    r -> r.getUsersCount() + " user(s)"
                            + (r.getUsersCount() > 0 ? ", " + r.getUsers(0).getAccountType().name() : ""));
        }
        if (accountId.isBlank() || pageId == null) {
            skip("CheckContentPermission", "no page and account id discovered");
        } else {
            unary("CheckContentPermission", "CheckContentPermission [page, its author, read]",
                    s -> s.checkContentPermission(CheckContentPermissionRequest.newBuilder().setContentId(pageId)
                            .setSubject(ContentPermissionPrincipal.newBuilder()
                                    .setPrincipalType(
                                            ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                                    .setPrincipalId(accountId))
                            .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ).build()),
                    r -> (r.getHasPermission() ? "allowed" : "refused") + ", " + r.getReasonsCount()
                            + " reason(s)");
        }
        unary("CheckAccessByEmail", "CheckAccessByEmail [the configured account]",
                s -> s.checkAccessByEmail(CheckAccessByEmailRequest.newBuilder().addEmails(email).build()),
                r -> r.getEmailsWithoutAccessCount() + " without access, " + r.getInvalidEmailsCount()
                        + " invalid");
        return accountId;
    }

    /** The data policy reads and the app properties. */
    void dataPolicyAndApp(String spaceId) {
        // -------------------------------------------- data policy and app --
        stream("ListDataPolicySpaces", "ListDataPolicySpaces", 1,
                s -> s.listDataPolicySpaces(ListDataPolicySpacesRequest.newBuilder().addIds(spaceId).build()),
                list -> "");
        unary("GetDataPolicyMetadata", "GetDataPolicyMetadata",
                s -> s.getDataPolicyMetadata(GetDataPolicyMetadataRequest.getDefaultInstance()),
                r -> "");
        List<ListAppPropertiesResponse> appProps = stream("ListAppProperties", "ListAppProperties",
                LIST_CAP, s -> s.listAppProperties(ListAppPropertiesRequest.getDefaultInstance()),
                list -> "");
        String appKey = appProps == null || appProps.isEmpty()
                || appProps.get(0).getProperty().getCustomKey().isBlank() ? "pipestream-coverage-probe"
                : appProps.get(0).getProperty().getCustomKey();
        unary("GetAppProperty", "GetAppProperty [" + appKey + "]",
                s -> s.getAppProperty(GetAppPropertyRequest.newBuilder().setKey(appKey).build()),
                r -> "");
    }

    /** The properties and permission assignments of the space, its groups, and content and user search. */
    void spaceSubResources(String spaceId, String spaceKey) {
        // ------------------------------------------- space sub-resources --
        List<ListSpacePropertiesResponse> spaceProps = stream("ListSpaceProperties", "ListSpaceProperties",
                LIST_CAP, s -> s.listSpaceProperties(ListSpacePropertiesRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                list -> join(list, r -> r.getProperty().getId()));
        if (spaceProps == null || spaceProps.isEmpty()) {
            skip("GetSpaceProperty", "the space has no space property");
        } else {
            String propertyId = spaceProps.get(0).getProperty().getId();
            unary("GetSpaceProperty", "GetSpaceProperty",
                    s -> s.getSpaceProperty(GetSpacePropertyRequest.newBuilder().setSpaceId(spaceId)
                            .setPropertyId(propertyId).build()),
                    r -> "id " + r.getProperty().getId());
        }
        List<ListSpacePermissionAssignmentsResponse> assignments = stream("ListSpacePermissionAssignments",
                "ListSpacePermissionAssignments", LIST_CAP,
                s -> s.listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                list -> "");
        groupsAndMembers(assignments);
        stream("SearchContent", "SearchContent [pages of the space, two per call]", LIST_CAP,
                s -> s.searchContent(SearchContentRequest.newBuilder()
                        .setCql("space = \"" + spaceKey + "\" and type = page")
                        .setPageSize(2).setMaxResults(LIST_CAP)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_SPACE)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_VERSION)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_CONTAINER)
                        .build()),
                list -> join(list, r -> r.hasResult() ? r.getResult().getContent().getId()
                        : "page of " + r.getPage().getTotalSize()));
        stream("SearchUsers", "SearchUsers [type = user]", LIST_CAP,
                s -> s.searchUsers(SearchUsersRequest.newBuilder().setCql("type = user")
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> list.size() + " messages");
    }

    /** The content states of the page, the site and the space. */
    void contentStates(String spaceKey, String pageId) {
        unary("GetContentState", "GetContentState",
                s -> s.getContentState(GetContentStateRequest.newBuilder().setContentId(pageId).build()),
                r -> r.getAssignment().hasState() ? "state " + r.getAssignment().getState().getId()
                        : "no state");
        unary("GetAvailableContentStates", "GetAvailableContentStates",
                s -> s.getAvailableContentStates(GetAvailableContentStatesRequest.newBuilder()
                        .setContentId(pageId).build()),
                r -> r.getSpaceContentStatesCount() + " space state(s), "
                        + r.getCustomContentStatesCount() + " custom state(s)");
        stream("ListCustomContentStates", "ListCustomContentStates", LIST_CAP,
                s -> s.listCustomContentStates(ListCustomContentStatesRequest.getDefaultInstance()),
                list -> "");
        List<ListSpaceContentStatesResponse> spaceStates = stream("ListSpaceContentStates",
                "ListSpaceContentStates", LIST_CAP,
                s -> s.listSpaceContentStates(ListSpaceContentStatesRequest.newBuilder()
                        .setSpaceKey(spaceKey).build()),
                list -> join(list, r -> String.valueOf(r.getState().getId())));
        unary("GetContentStateSettings", "GetContentStateSettings",
                s -> s.getContentStateSettings(GetContentStateSettingsRequest.newBuilder()
                        .setSpaceKey(spaceKey).build()),
                r -> "states allowed: " + r.getSettings().getContentStatesAllowed());
        if (spaceStates == null || spaceStates.isEmpty()) {
            skip("ListContentWithState", "the space suggests no content state");
        } else {
            long stateId = spaceStates.get(0).getState().getId();
            stream("ListContentWithState", "ListContentWithState [first space state]", LIST_CAP,
                    s -> s.listContentWithState(ListContentWithStateRequest.newBuilder()
                            .setSpaceKey(spaceKey).setStateId(stateId).setPageSize(2)
                            .setMaxResults(LIST_CAP).build()),
                    list -> join(list, r -> r.getContent().getId()));
        }
    }

    /**
     * ListGroups, then GetGroup, ListGroupMembers and ListUserGroups from the
     * first group a space permission names.
     */
    private void groupsAndMembers(List<ListSpacePermissionAssignmentsResponse> assignments) {
        stream("ListGroups", "ListGroups", LIST_CAP,
                s -> s.listGroups(ListGroupsRequest.getDefaultInstance()), list -> list.size() + " groups");
        String groupId = assignments == null ? null : assignments.stream()
                .map(ListSpacePermissionAssignmentsResponse::getAssignment)
                .filter(a -> a.getPrincipal().getType()
                        == SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_GROUP)
                .map(a -> a.getPrincipal().getId()).findFirst().orElse(null);
        if (groupId == null) {
            skip("GetGroup", "no space permission names a group");
            skip("ListGroupMembers", "no space permission names a group");
            skip("ListUserGroups", "no space permission names a group");
            return;
        }
        unary("GetGroup", "GetGroup", s -> s.getGroup(GetGroupRequest.newBuilder().setGroupId(groupId).build()),
                r -> "\"" + r.getGroup().getName() + "\"");
        List<ListGroupMembersResponse> members = stream("ListGroupMembers", "ListGroupMembers", LIST_CAP,
                s -> s.listGroupMembers(ListGroupMembersRequest.newBuilder().setGroupId(groupId).build()),
                list -> list.size() + " members");
        if (members == null || members.isEmpty()) {
            skip("ListUserGroups", "the group has no members");
            return;
        }
        String accountId = members.get(0).getUser().getAccountId();
        stream("ListUserGroups", "ListUserGroups", LIST_CAP,
                s -> s.listUserGroups(ListUserGroupsRequest.newBuilder().setAccountId(accountId).build()),
                list -> list.size() + " groups");
    }
}
