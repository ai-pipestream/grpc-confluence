package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.List;
import java.util.Map;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.NO_QUERY;
import static ai.pipestream.confluence.WriteRequests.id;

/** Writes to groups, group members and user properties, and invitations by email. */
final class PeopleWrites {

    private PeopleWrites() {
    }

    /** {@code POST /user/access/invite-by-email} takes at most this many emails per call. */
    private static final int INVITE_MAX_EMAILS = PeopleHandlers.CHECK_ACCESS_MAX_EMAILS;

    static CreateGroupResponse createGroup(Session session, CreateGroupRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("name", requireId(request.getName(), "name"));
        JsonNode node = session.client().post("/rest/api/group", NO_QUERY, body);
        if (node.path("id").asString("").isEmpty()) {
            throw ConfluenceClient.MalformedResponseException.missing("/rest/api/group", "id", node);
        }
        return CreateGroupResponse.newBuilder().setGroup(ConfluenceMapper.toGroup(node)).build();
    }

    static DeleteGroupResponse deleteGroup(Session session, DeleteGroupRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/rest/api/group/by-id",
                Map.of("id", requireId(request.getGroupId(), "group_id")));
        return DeleteGroupResponse.getDefaultInstance();
    }

    static AddGroupMemberResponse addGroupMember(Session session, AddGroupMemberRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("accountId", requireId(request.getAccountId(), "account_id"));
        session.client().post("/rest/api/group/userByGroupId",
                Map.of("groupId", requireId(request.getGroupId(), "group_id")), body);
        return AddGroupMemberResponse.getDefaultInstance();
    }

    static RemoveGroupMemberResponse removeGroupMember(Session session,
            RemoveGroupMemberRequest request) throws IOException, InterruptedException {
        session.client().delete("/rest/api/group/userByGroupId", new Query()
                .put("groupId", requireId(request.getGroupId(), "group_id"))
                .put("accountId", requireId(request.getAccountId(), "account_id")).map());
        return RemoveGroupMemberResponse.getDefaultInstance();
    }

    static CreateUserPropertyResponse createUserProperty(Session session,
            CreateUserPropertyRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.set("value", userPropertyValue(request.getValue()));
        session.client().post(userPropertyPath(request.getUserId(), request.getKey()),
                NO_QUERY, body);
        return CreateUserPropertyResponse.getDefaultInstance();
    }

    static UpdateUserPropertyResponse updateUserProperty(Session session,
            UpdateUserPropertyRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.set("value", userPropertyValue(request.getValue()));
        session.client().put(userPropertyPath(request.getUserId(), request.getKey()),
                NO_QUERY, body);
        return UpdateUserPropertyResponse.getDefaultInstance();
    }

    static DeleteUserPropertyResponse deleteUserProperty(Session session,
            DeleteUserPropertyRequest request) throws IOException, InterruptedException {
        session.client().delete(userPropertyPath(request.getUserId(), request.getKey()),
                NO_QUERY);
        return DeleteUserPropertyResponse.getDefaultInstance();
    }

    /** The JSON object of a user property; any other kind of value is refused. */
    private static JsonNode userPropertyValue(PropertyValue value) {
        if (value.getValueCase() != PropertyValue.ValueCase.OBJECT_VALUE) {
            throw invalid("value must be an object_value");
        }
        return PropertyJson.toJson(value, "value");
    }

    /** The v1 route of a user's properties. */
    static String userPropertiesPath(String userId) {
        return "/rest/api/user/" + id(userId, "user_id") + "/property";
    }

    /** The v1 route of one property of a user. */
    static String userPropertyPath(String userId, String key) {
        return userPropertiesPath(userId) + "/" + id(key, "key");
    }

    static InviteByEmailResponse inviteByEmail(Session session, InviteByEmailRequest request)
            throws IOException, InterruptedException {
        List<String> emails = request.getEmailsList();
        if (emails.isEmpty()) {
            throw invalid("emails is required");
        }
        for (int from = 0; from < emails.size(); from += INVITE_MAX_EMAILS) {
            ObjectNode body = NODES.objectNode();
            ArrayNode chunk = body.putArray("emails");
            emails.subList(from, Math.min(emails.size(), from + INVITE_MAX_EMAILS)).forEach(chunk::add);
            session.client().post("/api/v2/user/access/invite-by-email", NO_QUERY, body);
        }
        return InviteByEmailResponse.getDefaultInstance();
    }
}
