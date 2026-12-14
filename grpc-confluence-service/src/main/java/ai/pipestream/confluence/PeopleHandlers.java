package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import ai.pipestream.sync.v1.AclCompleteness;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;

/** Users, groups, tasks and content access checks. */
final class PeopleHandlers extends ConfluenceHandlers {

    private final ContentTreeHandlers tree;

    PeopleHandlers(Shared shared, ContentTreeHandlers tree) {
        super(shared);
        this.tree = tree;
    }

    /** {@code POST /users-bulk} accepts at most this many account ids per call. */
    static final int USERS_BULK_MAX_IDS = 250;

    void listTasks(ListTasksRequest request, StreamObserver<ListTasksResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session)
                    .list("task-id", request.getTaskIdsList())
                    .list("space-id", request.getSpaceIdsList())
                    .list("page-id", request.getPageIdsList())
                    .list("blogpost-id", request.getBlogPostIdsList())
                    .list("created-by", request.getCreatedByList())
                    .list("assigned-to", request.getAssignedToList())
                    .list("completed-by", request.getCompletedByList());
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY, "GET /tasks");
            if (request.getExcludeBlankTasks()) {
                query.put("include-blank-tasks", "false");
            }
            if (request.getStatus() != TaskStatus.TASK_STATUS_UNSPECIFIED) {
                query.put("status", apiValue(request.getStatus(), "TASK_STATUS_"));
            }
            epochMillis(query, "created-at-from", request.hasCreatedAtFrom(), request.getCreatedAtFrom());
            epochMillis(query, "created-at-to", request.hasCreatedAtTo(), request.getCreatedAtTo());
            epochMillis(query, "due-at-from", request.hasDueAtFrom(), request.getDueAtFrom());
            epochMillis(query, "due-at-to", request.hasDueAtTo(), request.getDueAtTo());
            epochMillis(query, "completed-at-from", request.hasCompletedAtFrom(),
                    request.getCompletedAtFrom());
            epochMillis(query, "completed-at-to", request.hasCompletedAtTo(), request.getCompletedAtTo());
            stream(session, "/api/v2/tasks", query, observer, node -> ListTasksResponse.newBuilder()
                    .setTask(requireValid(session.mapper().toTask(node))).build());
        });
    }

    void getTask(GetTaskRequest request, StreamObserver<GetTaskResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY,
                    "GET /tasks/{id}");
            JsonNode node = session.client().get("/api/v2/tasks/" + requireId(request.getId(), "id"),
                    query.map());
            reply(observer, GetTaskResponse.newBuilder()
                    .setTask(requireValid(session.mapper().toTask(node))).build());
        });
    }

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

    void getContentAccess(GetContentAccessRequest request,
            StreamObserver<GetContentAccessResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path = ConfluenceRoutes.contentPath(content, ConfluenceRoutes.PERMISSION_TARGETS,
                    "GetContentAccess");
            String spaceId = session.client().get(path).path("spaceId").asString("");
            if (spaceId.isEmpty()) {
                throw Status.INTERNAL.withDescription("GetContentAccess: " + path
                        + " answered without a spaceId").asRuntimeException();
            }
            GetContentAccessResponse.Builder response = GetContentAccessResponse.newBuilder()
                    .setSpaceId(spaceId);
            walk(session, "/api/v2/spaces/" + spaceId + "/permissions",
                    Map.of("limit", String.valueOf(MAX_LIMIT)), node ->
                    response.addSpacePermissions(session.mapper().toSpacePermissionAssignment(node)));
            walkIfFound(session, "/api/v2/spaces/" + spaceId + "/role-assignments",
                    Map.of("limit", String.valueOf(MAX_LIMIT)), node ->
                    response.addSpaceRoleAssignments(session.mapper().toSpaceRoleAssignment(node)));
            List<ContentRef> owners = new ArrayList<>();
            owners.add(content);
            if (ConfluenceRoutes.TREE_NODES.contains(content.getType())) {
                List<ContentRef> ancestors = new ArrayList<>();
                tree.listAncestors(ListAncestorsRequest.newBuilder().setContent(content)
                        .setConnectionId(request.getConnectionId()).build(), collector(item -> {
                            ContentType type = ancestorContentType(item.getAncestor().getType());
                            if (type != null) {
                                ancestors.add(ContentRef.newBuilder().setType(type)
                                        .setId(item.getAncestor().getId()).build());
                            }
                        }));
                owners.addAll(ancestors.reversed());
            }
            for (ContentRef owner : owners) {
                String ownerPath = ConfluenceRoutes.contentPath(owner, ConfluenceRoutes.PERMISSION_TARGETS,
                        "GetContentAccess");
                RestrictionState state = session.mapper().toRestrictionState(
                        session.client().get(ownerPath + "/restriction-state"));
                ContentAccessOwner.Builder entry = ContentAccessOwner.newBuilder().setContent(owner)
                        .setRestrictionState(state);
                if (state.getState() != ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN) {
                    walk(session, ownerPath + "/permissions", Map.of("limit", String.valueOf(MAX_LIMIT)),
                            node -> entry.addPermissions(session.mapper().toContentPermission(node)));
                }
                response.addOwners(entry);
            }
            reply(observer, response.setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE)
                    .build());
        });
    }

    /** The content kind of an ancestor that can carry restrictions; null for others. */
    private static ContentType ancestorContentType(AncestorType type) {
        return switch (type) {
            case ANCESTOR_TYPE_PAGE -> ContentType.CONTENT_TYPE_PAGE;
            case ANCESTOR_TYPE_WHITEBOARD -> ContentType.CONTENT_TYPE_WHITEBOARD;
            case ANCESTOR_TYPE_DATABASE -> ContentType.CONTENT_TYPE_DATABASE;
            case ANCESTOR_TYPE_FOLDER -> ContentType.CONTENT_TYPE_FOLDER;
            default -> null;
        };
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

    /** A stream observer that hands each item to {@code onItem} and rethrows an error. */
    private static <T> StreamObserver<T> collector(Consumer<T> onItem) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                onItem.accept(value);
            }

            @Override
            public void onError(Throwable t) {
                if (t instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new IllegalStateException(t);
            }

            @Override
            public void onCompleted() {
            }
        };
    }

    void getSpaceRoleMode(GetSpaceRoleModeRequest request,
            StreamObserver<GetSpaceRoleModeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/space-role-mode");
            reply(observer, GetSpaceRoleModeResponse.newBuilder()
                    .setMode(ConfluenceMapper.toSpaceRoleMode(node)).build());
        });
    }

    void getLongRunningTask(GetLongRunningTaskRequest request,
            StreamObserver<GetLongRunningTaskResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/longtask/"
                    + requireId(request.getTaskId(), "task_id"));
            reply(observer, GetLongRunningTaskResponse.newBuilder()
                    .setTask(ConfluenceMapper.toLongRunningTask(node)).build());
        });
    }
}
