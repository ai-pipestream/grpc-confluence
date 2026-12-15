package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import ai.pipestream.integration.v1.AclCompleteness;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/**
 * Content permissions and restrictions, space permissions and roles, permission transitions,
 * classification levels and data policies.
 */
final class PermissionHandlers extends ConfluenceHandlers {

    private final ContentTreeHandlers tree;

    PermissionHandlers(Shared shared, ContentTreeHandlers tree) {
        super(shared);
        this.tree = tree;
    }

    void listClassificationLevels(ListClassificationLevelsRequest request,
            StreamObserver<ListClassificationLevelsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode body = session.client().get("/api/v2/classification-levels");
            // The route answers a bare array; tolerate a {results:[...]} wrapper too.
            JsonNode levels = body.isArray() ? body : body.path("results");
            ListClassificationLevelsResponse.Builder response = ListClassificationLevelsResponse.newBuilder();
            levels.forEach(node -> response.addLevels(requireValid(
                    PermissionMapper.toClassificationLevel(node))));
            reply(observer, response.build());
        });
    }

    void getClassificationLevel(GetClassificationLevelRequest request,
            StreamObserver<GetClassificationLevelResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = new Query();
            String path;
            switch (request.getTargetCase()) {
                case CONTENT -> {
                    ContentRef content = request.getContent();
                    path = ConfluenceRoutes.contentPath(content, EnumSet.of(
                            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                            ContentType.CONTENT_TYPE_DATABASE, ContentType.CONTENT_TYPE_WHITEBOARD),
                            "GetClassificationLevel") + "/classification-level";
                    String route = "GET /" + ConfluenceRoutes.segment(content.getType())
                            + "/{id}/classification-level";
                    boolean statusRoute = content.getType() == ContentType.CONTENT_TYPE_PAGE
                            || content.getType() == ContentType.CONTENT_TYPE_BLOG_POST;
                    if (request.getStatus() != ContentStatus.CONTENT_STATUS_UNSPECIFIED) {
                        reject(!statusRoute, "status", route);
                        query.put("status", ConfluenceRoutes.status(
                                request.getStatus().getValueDescriptor().getName(), "CONTENT_STATUS_",
                                values("current", "draft", "archived"), route));
                    }
                }
                case SPACE_ID -> {
                    path = "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                            + "/classification-level/default";
                    reject(request.getStatus() != ContentStatus.CONTENT_STATUS_UNSPECIFIED, "status",
                            "GET /spaces/{id}/classification-level/default");
                }
                default -> throw invalid("content or space_id is required");
            }
            JsonNode node = session.client().get(path, query.map());
            if (node.path("id").asString("").isEmpty()) {
                throw Status.NOT_FOUND.withDescription("no classification level applied")
                        .asRuntimeException();
            }
            reply(observer, GetClassificationLevelResponse.newBuilder()
                    .setLevel(requireValid(PermissionMapper.toClassificationLevel(node))).build());
        });
    }

    void listDataPolicySpaces(ListDataPolicySpacesRequest request,
            StreamObserver<ListDataPolicySpacesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session)
                    .list("ids", request.getIdsList())
                    .list("keys", request.getKeysList())
                    .put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.SPACE_SORT,
                            "GET /data-policies/spaces"));
            stream(session, "/api/v2/data-policies/spaces", query, observer, node ->
                    ListDataPolicySpacesResponse.newBuilder()
                            .setDataPolicy(requireValid(session.mapper().toDataPolicy(node))).build());
        });
    }

    void getDataPolicyMetadata(GetDataPolicyMetadataRequest request,
            StreamObserver<GetDataPolicyMetadataResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/data-policies/metadata");
            reply(observer, GetDataPolicyMetadataResponse.newBuilder()
                    .setDataPolicyMetadata(PermissionMapper.toDataPolicyMetadata(node)).build());
        });
    }

    void checkContentPermission(CheckContentPermissionRequest request,
            StreamObserver<CheckContentPermissionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String type = switch (request.getSubject().getPrincipalType()) {
                case CONTENT_PERMISSION_PRINCIPAL_TYPE_USER -> "user";
                case CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP -> "group";
                default -> throw invalid("subject.principal_type must be USER or GROUP");
            };
            if (request.getOperation() == ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED
                    || request.getOperation() == ContentPermissionOperation.UNRECOGNIZED) {
                throw invalid("operation must be READ or UPDATE");
            }
            ObjectNode body = JSON.createObjectNode();
            body.putObject("subject").put("type", type)
                    .put("identifier", requireId(request.getSubject().getPrincipalId(), "subject.principal_id"));
            body.put("operation", apiValue(request.getOperation(), "CONTENT_PERMISSION_OPERATION_"));
            JsonNode node = session.client().post("/rest/api/content/"
                    + requireId(request.getContentId(), "content_id") + "/permission/check", body);
            CheckContentPermissionResponse.Builder response = CheckContentPermissionResponse.newBuilder()
                    .setHasPermission(node.path("hasPermission").asBoolean(false));
            for (JsonNode error : node.path("errors")) {
                JsonNode message = error.path("message");
                PermissionCheckReason.Builder reason = PermissionCheckReason.newBuilder()
                        .setKey(message.path("key").asString(""))
                        .setTranslation(message.path("translation").asString(""));
                // Verbatim: a string argument is its text, any other value
                // (null, number, boolean, object, array) is its JSON text.
                for (JsonNode arg : message.path("args")) {
                    reason.addArgs(arg.isString() ? arg.asString() : ConfluenceClient.writeJson(arg));
                }
                response.addReasons(reason);
            }
            reply(observer, response.build());
        });
    }

    void getRestrictionState(GetRestrictionStateRequest request,
            StreamObserver<GetRestrictionStateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(ConfluenceRoutes.contentPath(request.getContent(),
                    ConfluenceRoutes.PERMISSION_TARGETS, "GetRestrictionState") + "/restriction-state");
            reply(observer, GetRestrictionStateResponse.newBuilder()
                    .setRestrictionState(PermissionMapper.toRestrictionState(node)).build());
        });
    }

    void listContentPermissions(ListContentPermissionsRequest request,
            StreamObserver<ListContentPermissionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(),
                    ConfluenceRoutes.PERMISSION_TARGETS, "ListContentPermissions") + "/permissions";
            Query query = limit(session);
            if (request.getOperation() != ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED) {
                query.put("operation", apiValue(request.getOperation(), "CONTENT_PERMISSION_OPERATION_"));
            }
            if (request.getPrincipalType()
                    != ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_UNSPECIFIED) {
                query.put("principal-type", apiValue(request.getPrincipalType(),
                        "CONTENT_PERMISSION_PRINCIPAL_TYPE_"));
            } else if (!request.getPrincipalId().isEmpty()) {
                throw invalid("principal_id requires principal_type");
            }
            query.put("principal-id", request.getPrincipalId());
            stream(session, path, query, observer, node -> ListContentPermissionsResponse.newBuilder()
                    .setPermission(PermissionMapper.toContentPermission(node)).build());
        });
    }

    void listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest request,
            StreamObserver<ListSpacePermissionAssignmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/permissions", limit(session), observer, node ->
                    ListSpacePermissionAssignmentsResponse.newBuilder()
                            .setAssignment(PermissionMapper.toSpacePermissionAssignment(node)).build());
        });
    }

    void listSpaceRoles(ListSpaceRolesRequest request,
            StreamObserver<ListSpaceRolesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("space-id", request.getSpaceId());
            roleFilters(query, request.getRoleType(), request.hasPrincipal(), request.getPrincipal());
            stream(session, "/api/v2/space-roles", query, observer, node ->
                    ListSpaceRolesResponse.newBuilder()
                            .setRole(PermissionMapper.toSpaceRole(node)).build());
        });
    }

    void listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest request,
            StreamObserver<ListSpaceRoleAssignmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("role-id", request.getRoleId());
            roleFilters(query, request.getRoleType(), request.hasPrincipal(), request.getPrincipal());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/role-assignments", query, observer, node ->
                    ListSpaceRoleAssignmentsResponse.newBuilder()
                            .setAssignment(PermissionMapper.toSpaceRoleAssignment(node)).build());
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
                    response.addSpacePermissions(PermissionMapper.toSpacePermissionAssignment(node)));
            walkIfFound(session, "/api/v2/spaces/" + spaceId + "/role-assignments",
                    Map.of("limit", String.valueOf(MAX_LIMIT)), node ->
                    response.addSpaceRoleAssignments(PermissionMapper.toSpaceRoleAssignment(node)));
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
                RestrictionState state = PermissionMapper.toRestrictionState(
                        session.client().get(ownerPath + "/restriction-state"));
                ContentAccessOwner.Builder entry = ContentAccessOwner.newBuilder().setContent(owner)
                        .setRestrictionState(state);
                if (state.getState() != ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN) {
                    walk(session, ownerPath + "/permissions", Map.of("limit", String.valueOf(MAX_LIMIT)),
                            node -> entry.addPermissions(PermissionMapper.toContentPermission(node)));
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

    /** {@code role-type} and the paired {@code principal-type}/{@code principal-id} (upper-case wire). */
    private static void roleFilters(Query query, RoleType roleType, boolean hasPrincipal,
            Principal principal) {
        if (roleType != RoleType.ROLE_TYPE_UNSPECIFIED) {
            query.put("role-type", apiValue(roleType, "ROLE_TYPE_").toUpperCase(Locale.ROOT));
        }
        if (hasPrincipal) {
            if (principal.getPrincipalType() == PrincipalType.PRINCIPAL_TYPE_UNSPECIFIED
                    || principal.getPrincipalId().isEmpty()) {
                throw invalid("principal needs both principal_type and principal_id");
            }
            query.put("principal-type", apiValue(principal.getPrincipalType(), "PRINCIPAL_TYPE_")
                    .toUpperCase(Locale.ROOT));
            query.put("principal-id", principal.getPrincipalId());
        }
    }

    void getSpaceRoleMode(GetSpaceRoleModeRequest request,
            StreamObserver<GetSpaceRoleModeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/space-role-mode");
            reply(observer, GetSpaceRoleModeResponse.newBuilder()
                    .setMode(PermissionMapper.toSpaceRoleMode(node)).build());
        });
    }

    void getSpaceRole(GetSpaceRoleRequest request, StreamObserver<GetSpaceRoleResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/space-roles/" + requireId(request.getId(), "id"));
            reply(observer, GetSpaceRoleResponse.newBuilder()
                    .setRole(PermissionMapper.toSpaceRole(node)).build());
        });
    }

    void listSpacePermissions(ListSpacePermissionsRequest request,
            StreamObserver<ListSpacePermissionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/space-permissions", limit(session), observer, node ->
                    ListSpacePermissionsResponse.newBuilder()
                            .setPermission(PermissionMapper.toSpacePermission(node)).build());
        });
    }

    /**
     * The combinations route pages through a body-level {@code cursor}
     * (not {@code _links.next}): each page's cursor is sent back as the
     * {@code cursor} query parameter until the API answers none.
     */
    void listSpacePermissionTransitionCombinations(
            ListSpacePermissionTransitionCombinationsRequest request,
            StreamObserver<ListSpacePermissionTransitionCombinationsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = "/api/v2/space-permissions/transition/combinations";
            Set<String> seen = new HashSet<>();
            String cursor = null;
            do {
                Query query = limit(session).put("cursor", cursor);
                JsonNode page = session.client().getList(path, query.map());
                Timestamp generatedAt =
                        MapperSupport.timestamp(page.path("generatedAt").asString(""));
                for (JsonNode node : page.path("results")) {
                    ListSpacePermissionTransitionCombinationsResponse.Builder out =
                            ListSpacePermissionTransitionCombinationsResponse.newBuilder()
                                    .setCombination(PermissionMapper.toBulkTransitionCombination(node));
                    if (generatedAt != null) {
                        out.setGeneratedAt(generatedAt);
                    }
                    observer.onNext(out.build());
                }
                JsonNode next = page.path("cursor");
                cursor = next.isString() && !next.asString().isBlank() ? next.asString() : null;
                if (cursor != null && !seen.add(cursor)) {
                    throw Status.INTERNAL.withDescription("GET " + path
                            + " repeated the cursor " + cursor + "; refusing to loop").asRuntimeException();
                }
            } while (cursor != null);
            observer.onCompleted();
        });
    }

    void getSpacePermissionTransitionTask(GetSpacePermissionTransitionTaskRequest request,
            StreamObserver<GetSpacePermissionTransitionTaskResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/space-permissions/transition/tasks/"
                    + requireId(request.getTaskId(), "task_id"));
            reply(observer, GetSpacePermissionTransitionTaskResponse.newBuilder()
                    .setTask(requireValid(PermissionMapper.toBulkTransitionTaskStatus(node))).build());
        });
    }
}
