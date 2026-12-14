package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;

/** Users, groups, user properties and access checks by email. */
final class PeopleHandlers extends ConfluenceHandlers {

    PeopleHandlers(Shared shared) {
        super(shared);
    }

    /** {@code POST /users-bulk} accepts at most this many account ids per call. */
    static final int USERS_BULK_MAX_IDS = 250;
    /** {@code POST /user/access/check-access-by-email} accepts at most this many emails per call. */
    static final int CHECK_ACCESS_MAX_EMAILS = 100;

    void batchGetUsers(BatchGetUsersRequest request,
            StreamObserver<BatchGetUsersResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> ids = distinctNonBlank(request.getAccountIdsList());
            BatchGetUsersResponse.Builder response = BatchGetUsersResponse.newBuilder();
            for (int from = 0; from < ids.size(); from += USERS_BULK_MAX_IDS) {
                ObjectNode body = JSON.createObjectNode();
                ArrayNode accountIds = body.putArray("accountIds");
                ids.subList(from, Math.min(ids.size(), from + USERS_BULK_MAX_IDS))
                        .forEach(accountIds::add);
                JsonNode result = session.client().post("/api/v2/users-bulk", body);
                // POST /users-bulk declares no cursor or limit, so its shared
                // MultiEntityLinks.next has no defined continuation for a POST.
                // Fail loudly rather than answer with a silently partial set.
                if (session.client().nextPageUrl(result).isPresent()) {
                    throw Status.INTERNAL.withDescription("POST /users-bulk answered with a "
                            + "_links.next continuation, which the v2 spec does not define for this "
                            + "route; refusing to return a partial user set").asRuntimeException();
                }
                result.path("results").forEach(node ->
                        response.addUsers(requireValid(session.mapper().toUser(node))));
            }
            reply(observer, response.build());
        });
    }

    void getGroup(GetGroupRequest request, StreamObserver<GetGroupResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/group/by-id",
                    Map.of("id", requireId(request.getGroupId(), "group_id")));
            reply(observer, GetGroupResponse.newBuilder().setGroup(ConfluenceMapper.toGroup(node)).build());
        });
    }

    void listGroups(ListGroupsRequest request, StreamObserver<ListGroupsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String accessType = switch (request.getAccessType()) {
                case GROUP_ACCESS_TYPE_UNSPECIFIED -> null;
                case GROUP_ACCESS_TYPE_USER -> "user";
                case GROUP_ACCESS_TYPE_ADMIN -> "admin";
                case GROUP_ACCESS_TYPE_SITE_ADMIN -> "site-admin";
                case UNRECOGNIZED -> throw invalid("access_type is not a known value");
            };
            walkOffsets(session, "/rest/api/group",
                    new ConfluenceRoutes.Query().put("accessType", accessType).map(),
                    node -> observer.onNext(ListGroupsResponse.newBuilder()
                            .setGroup(ConfluenceMapper.toGroup(node)).build()));
            observer.onCompleted();
        });
    }

    void listGroupMembers(ListGroupMembersRequest request,
            StreamObserver<ListGroupMembersResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkOffsets(session, "/rest/api/group/" + requireId(request.getGroupId(), "group_id")
                    + "/membersByGroupId", Map.of(), node -> observer.onNext(
                    ListGroupMembersResponse.newBuilder().setUser(session.mapper().toUser(node)).build()));
            observer.onCompleted();
        });
    }

    void listUserGroups(ListUserGroupsRequest request,
            StreamObserver<ListUserGroupsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkOffsets(session, "/rest/api/user/memberof",
                    Map.of("accountId", requireId(request.getAccountId(), "account_id")), node ->
                    observer.onNext(ListUserGroupsResponse.newBuilder().setGroup(ConfluenceMapper.toGroup(node)).build()));
            observer.onCompleted();
        });
    }

    /**
     * Walks a v1 offset-paged list route ({@code start}/{@code limit}) until a page shorter
     * than the limit Confluence applied.
     */
    private void walkOffsets(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode) throws IOException, InterruptedException {
        int pageSize = session.config().pageSize();
        for (int start = 0; ; ) {
            requireNotCancelled();
            Map<String, String> params = new TreeMap<>(query);
            params.put("start", String.valueOf(start));
            params.put("limit", String.valueOf(pageSize));
            JsonNode page = session.client().getList(path, params);
            JsonNode results = page.path("results");
            results.forEach(onNode);
            if (lastOffsetPage(page, pageSize)) {
                return;
            }
            start += results.size();
        }
    }

    void searchGroups(SearchGroupsRequest request,
            StreamObserver<SearchGroupsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = new Query().put("query", requireId(request.getQuery(), "query"))
                    .flag("shouldReturnTotalSize", request.getReturnTotalSize());
            walkV1(session, "/rest/api/group/picker", query.map(), request.getPageSize(),
                    request.getMaxResults(), 200,
                    node -> observer.onNext(SearchGroupsResponse.newBuilder()
                            .setGroup(ConfluenceMapper.toGroup(node)).build()),
                    first -> {
                        if (request.getReturnTotalSize() && first.path("totalSize").isNumber()) {
                            observer.onNext(SearchGroupsResponse.newBuilder()
                                    .setTotalSize(first.path("totalSize").asLong()).build());
                        }
                    });
            observer.onCompleted();
        });
    }

    void getAnonymousUser(GetAnonymousUserRequest request,
            StreamObserver<GetAnonymousUserResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/user/anonymous", new Query()
                    .put("expand", request.getIncludeOperations() ? "operations" : null).map());
            reply(observer, GetAnonymousUserResponse.newBuilder()
                    .setUser(ConfluenceMapper.toAnonymousUser(node)).build());
        });
    }

    void listUserPropertyKeys(ListUserPropertyKeysRequest request,
            StreamObserver<ListUserPropertyKeysResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, ConfluenceWriter.userPropertiesPath(request.getUserId()), Map.of(),
                    request.getPageSize(), request.getMaxResults(), 5,
                    node -> observer.onNext(ListUserPropertyKeysResponse.newBuilder()
                            .setKey(node.path("key").asString("")).build()), null);
            observer.onCompleted();
        });
    }

    void getUserProperty(GetUserPropertyRequest request,
            StreamObserver<GetUserPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(ConfluenceWriter.userPropertyPath(
                    request.getUserId(), request.getKey()));
            reply(observer, GetUserPropertyResponse.newBuilder()
                    .setProperty(ConfluenceMapper.toUserProperty(node)).build());
        });
    }

    void searchUsers(SearchUsersRequest request,
            StreamObserver<SearchUsersResponse> observer) {
        handle(observer, () -> {
            Map<String, String> query = CqlSearch.userQuery(request);
            Session session = session(request.getConnectionId());
            CqlSearch search = new CqlSearch(session.client(), session.mapper());
            searchPages(search, CqlSearch.USER_ROUTE, query, "", request.getMaxResults(),
                    node -> observer.onNext(SearchUsersResponse.newBuilder()
                            .setResult(search.toResult(node)).build()),
                    page -> observer.onNext(SearchUsersResponse.newBuilder().setPage(page).build()));
            observer.onCompleted();
        });
    }

    void checkAccessByEmail(CheckAccessByEmailRequest request,
            StreamObserver<CheckAccessByEmailResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> emails = distinctNonBlank(request.getEmailsList());
            CheckAccessByEmailResponse.Builder response = CheckAccessByEmailResponse.newBuilder();
            for (int from = 0; from < emails.size(); from += CHECK_ACCESS_MAX_EMAILS) {
                ObjectNode body = JSON.createObjectNode();
                ArrayNode chunk = body.putArray("emails");
                emails.subList(from, Math.min(emails.size(), from + CHECK_ACCESS_MAX_EMAILS))
                        .forEach(chunk::add);
                JsonNode result = session.client().post("/api/v2/user/access/check-access-by-email", body);
                result.path("emailsWithoutAccess").forEach(email -> {
                    if (email.isString()) {
                        response.addEmailsWithoutAccess(email.asString());
                    }
                });
                result.path("invalidEmails").forEach(email -> {
                    if (email.isString()) {
                        response.addInvalidEmails(email.asString());
                    }
                });
            }
            reply(observer, response.build());
        });
    }
}
