package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/** Labels, versions, likes, operations, properties, classification levels and content types of content and spaces; space roles, the admin key and CQL page search. */
final class ContentDetailHandlers extends ConfluenceHandlers {

    ContentDetailHandlers(Shared shared) {
        super(shared);
    }

    /** {@code POST /content/convert-ids-to-types} accepts at most this many ids per call. */
    static final int CONVERT_IDS_MAX_IDS = 100;
    /** {@code POST /user/access/check-access-by-email} accepts at most this many emails per call. */
    static final int CHECK_ACCESS_MAX_EMAILS = 100;

    void listLabels(ListLabelsRequest request, StreamObserver<ListLabelsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session);
            String path;
            String route;
            Set<String> prefixes;
            switch (request.getScopeCase()) {
                case SPACE_ID -> {
                    path = "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id") + "/labels";
                    route = "GET /spaces/{id}/labels";
                    prefixes = values("my", "team");
                }
                case CONTENT_SPACE_ID -> {
                    path = "/api/v2/spaces/" + requireId(request.getContentSpaceId(), "content_space_id")
                            + "/content/labels";
                    route = "GET /spaces/{id}/content/labels";
                    prefixes = values("my", "team");
                }
                case CONTENT -> {
                    path = ConfluenceRoutes.contentPath(request.getContent(), EnumSet.of(
                            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT),
                            "ListLabels") + "/labels";
                    route = "GET /" + ConfluenceRoutes.segment(request.getContent().getType())
                            + "/{id}/labels";
                    prefixes = values("my", "team", "global", "system");
                }
                default -> {
                    path = "/api/v2/labels";
                    route = "GET /labels";
                    prefixes = values("my", "team", "global", "system");
                }
            }
            List<String> wirePrefixes = new ArrayList<>();
            for (LabelPrefix prefix : request.getPrefixesList()) {
                wirePrefixes.add(ConfluenceRoutes.status(prefix.getValueDescriptor().getName(),
                        "LABEL_PREFIX_", prefixes, route));
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.LABEL_SORT, route));
            Consumer<JsonNode> emit = node -> observer.onNext(ListLabelsResponse.newBuilder()
                    .setLabel(requireValid(session.mapper().toLabel(node))).build());
            if (path.equals("/api/v2/labels")) {
                query.list("label-id", request.getLabelIdsList()).list("prefix", wirePrefixes);
                walk(session, path, query.map(), emit);
            } else {
                reject(!request.getLabelIdsList().isEmpty(), "label_ids", route);
                // The scoped routes take a single prefix: one walk per distinct
                // prefix, in request order. A label has one prefix, so the runs
                // are disjoint and their concatenation is the union.
                List<String> distinct = distinctNonBlank(wirePrefixes);
                if (distinct.isEmpty()) {
                    walk(session, path, query.map(), emit);
                }
                for (String prefix : distinct) {
                    Map<String, String> params = new TreeMap<>(query.map());
                    params.put("prefix", prefix);
                    walk(session, path, params, emit);
                }
            }
            observer.onCompleted();
        });
    }

    void listVersions(ListVersionsRequest request,
            StreamObserver<ListVersionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path = ConfluenceRoutes.contentPath(content, EnumSet.of(
                    ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                    ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_FOOTER_COMMENT,
                    ContentType.CONTENT_TYPE_INLINE_COMMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT),
                    "ListVersions") + "/versions";
            String route = "GET /" + ConfluenceRoutes.segment(content.getType()) + "/{id}/versions";
            Query query = limit(session).put("sort",
                    ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.VERSION_SORT, route));
            if (content.getType() == ContentType.CONTENT_TYPE_ATTACHMENT) {
                reject(request.getBodyFormat() != BodyFormat.BODY_FORMAT_UNSPECIFIED, "body_format", route);
            } else {
                listBodyFormat(query, request.getBodyFormat(),
                        content.getType() == ContentType.CONTENT_TYPE_CUSTOM_CONTENT
                                ? ConfluenceRoutes.CUSTOM_BODY : ConfluenceRoutes.PRIMARY_BODY, route);
            }
            stream(session, path, query, observer, node -> ListVersionsResponse.newBuilder()
                    .setVersion(requireValid(session.mapper().toVersionEntry(node))).build());
        });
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
                    session.mapper().toClassificationLevel(node))));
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
                    .setLevel(requireValid(session.mapper().toClassificationLevel(node))).build());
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
                    .setDataPolicyMetadata(session.mapper().toDataPolicyMetadata(node)).build());
        });
    }

    void listContentProperties(ListContentPropertiesRequest request,
            StreamObserver<ListContentPropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path;
            if (content.getType() == ContentType.CONTENT_TYPE_FOOTER_COMMENT
                    || content.getType() == ContentType.CONTENT_TYPE_INLINE_COMMENT) {
                // Both comment kinds share one properties route.
                path = "/api/v2/comments/" + requireId(content.getId(), "content id");
            } else {
                path = ConfluenceRoutes.contentPath(content, EnumSet.of(
                        ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                        ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT,
                        ContentType.CONTENT_TYPE_WHITEBOARD, ContentType.CONTENT_TYPE_DATABASE,
                        ContentType.CONTENT_TYPE_FOLDER, ContentType.CONTENT_TYPE_SMART_LINK),
                        "ListContentProperties");
            }
            Query query = limit(session).put("key", request.getKey()).put("sort",
                    ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.PROPERTY_SORT,
                            "GET /{content-type}/{id}/properties"));
            stream(session, path + "/properties", query, observer, node ->
                    ListContentPropertiesResponse.newBuilder()
                            .setProperty(requireValid(session.mapper().toContentProperty(node))).build());
        });
    }

    void listSpaceProperties(ListSpacePropertiesRequest request,
            StreamObserver<ListSpacePropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("key", request.getKey());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/properties", query, observer, node -> ListSpacePropertiesResponse.newBuilder()
                    .setProperty(requireValid(session.mapper().toSpaceProperty(node))).build());
        });
    }

    void resolveContentTypes(ResolveContentTypesRequest request,
            StreamObserver<ResolveContentTypesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> ids = distinctNonBlank(request.getIdsList());
            ResolveContentTypesResponse.Builder response = ResolveContentTypesResponse.newBuilder();
            for (int from = 0; from < ids.size(); from += CONVERT_IDS_MAX_IDS) {
                ObjectNode body = JSON.createObjectNode();
                ArrayNode contentIds = body.putArray("contentIds");
                ids.subList(from, Math.min(ids.size(), from + CONVERT_IDS_MAX_IDS))
                        .forEach(contentIds::add);
                response.addAllResults(session.mapper().toResolvedContentTypes(
                        session.client().post("/api/v2/content/convert-ids-to-types", body)));
            }
            reply(observer, response.build());
        });
    }

    /** Content kinds with a {@code /versions/{version-number}} route. */
    private static final Set<ContentType> VERSIONED = EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_FOOTER_COMMENT,
            ContentType.CONTENT_TYPE_INLINE_COMMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT);
    /** Content kinds with {@code /likes/users} and {@code /likes/count} routes. */
    private static final Set<ContentType> LIKEABLE = EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_FOOTER_COMMENT, ContentType.CONTENT_TYPE_INLINE_COMMENT);
    /** Content kinds with an {@code /operations} route (every built-in kind). */
    private static final Set<ContentType> OPERABLE = EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT,
            ContentType.CONTENT_TYPE_FOOTER_COMMENT, ContentType.CONTENT_TYPE_INLINE_COMMENT,
            ContentType.CONTENT_TYPE_WHITEBOARD, ContentType.CONTENT_TYPE_DATABASE,
            ContentType.CONTENT_TYPE_FOLDER, ContentType.CONTENT_TYPE_SMART_LINK);
    /** Content kinds with a {@code /properties} route (comments share {@code /comments}). */
    private static final Set<ContentType> PROPERTY_HOLDERS = EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT,
            ContentType.CONTENT_TYPE_WHITEBOARD, ContentType.CONTENT_TYPE_DATABASE,
            ContentType.CONTENT_TYPE_FOLDER, ContentType.CONTENT_TYPE_SMART_LINK);

    void getVersion(GetVersionRequest request, StreamObserver<GetVersionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getNumber() <= 0) {
                throw invalid("number must be a positive version number");
            }
            String path = ConfluenceRoutes.contentPath(request.getContent(), VERSIONED, "GetVersion")
                    + "/versions/" + request.getNumber();
            reply(observer, GetVersionResponse.newBuilder().setVersion(requireValid(
                    session.mapper().toDetailedVersion(session.client().get(path)))).build());
        });
    }

    void listLikes(ListLikesRequest request, StreamObserver<ListLikesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(), LIKEABLE, "ListLikes")
                    + "/likes/users";
            stream(session, path, limit(session), observer, node -> ListLikesResponse.newBuilder()
                    .setLike(requireValid(session.mapper().toLike(node))).build());
        });
    }

    void getLikeCount(GetLikeCountRequest request,
            StreamObserver<GetLikeCountResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(), LIKEABLE, "GetLikeCount")
                    + "/likes/count";
            JsonNode count = session.client().get(path).path("count");
            if (!count.isIntegralNumber()) {
                throw Status.INTERNAL.withDescription("GET " + path + " answered without an integer count")
                        .asRuntimeException();
            }
            reply(observer, GetLikeCountResponse.newBuilder().setCount(count.longValue()).build());
        });
    }

    void listOperations(ListOperationsRequest request,
            StreamObserver<ListOperationsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = switch (request.getTargetCase()) {
                case CONTENT -> ConfluenceRoutes.contentPath(request.getContent(), OPERABLE,
                        "ListOperations");
                case SPACE_ID -> "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id");
                case TARGET_NOT_SET -> throw invalid("content or space_id is required");
            };
            reply(observer, ListOperationsResponse.newBuilder().addAllOperations(
                    session.mapper().toOperations(session.client().get(path + "/operations"))).build());
        });
    }

    void getContentProperty(GetContentPropertyRequest request,
            StreamObserver<GetContentPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path;
            if (content.getType() == ContentType.CONTENT_TYPE_FOOTER_COMMENT
                    || content.getType() == ContentType.CONTENT_TYPE_INLINE_COMMENT) {
                // Both comment kinds share one properties route.
                path = "/api/v2/comments/" + requireId(content.getId(), "content id");
            } else {
                path = ConfluenceRoutes.contentPath(content, PROPERTY_HOLDERS, "GetContentProperty");
            }
            JsonNode node = session.client().get(path + "/properties/"
                    + requireId(request.getPropertyId(), "property_id"));
            reply(observer, GetContentPropertyResponse.newBuilder()
                    .setProperty(requireValid(session.mapper().toContentProperty(node))).build());
        });
    }

    void getSpaceProperty(GetSpacePropertyRequest request,
            StreamObserver<GetSpacePropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/properties/" + requireId(request.getPropertyId(), "property_id"));
            reply(observer, GetSpacePropertyResponse.newBuilder()
                    .setProperty(requireValid(session.mapper().toSpaceProperty(node))).build());
        });
    }

    void listAppProperties(ListAppPropertiesRequest request,
            StreamObserver<ListAppPropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/app/properties", limit(session), observer, node ->
                    ListAppPropertiesResponse.newBuilder()
                            .setProperty(requireValid(session.mapper().toAppProperty(node))).build());
        });
    }

    void getAppProperty(GetAppPropertyRequest request,
            StreamObserver<GetAppPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String key = URLEncoder.encode(requireId(request.getKey(), "key"),
                    StandardCharsets.UTF_8).replace("+", "%20");
            JsonNode node = session.client().get("/api/v2/app/properties/" + key);
            reply(observer, GetAppPropertyResponse.newBuilder()
                    .setProperty(requireValid(session.mapper().toAppProperty(node))).build());
        });
    }

    void getSpaceRole(GetSpaceRoleRequest request, StreamObserver<GetSpaceRoleResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/space-roles/" + requireId(request.getId(), "id"));
            reply(observer, GetSpaceRoleResponse.newBuilder()
                    .setRole(session.mapper().toSpaceRole(node)).build());
        });
    }

    void listSpacePermissions(ListSpacePermissionsRequest request,
            StreamObserver<ListSpacePermissionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/space-permissions", limit(session), observer, node ->
                    ListSpacePermissionsResponse.newBuilder()
                            .setPermission(session.mapper().toSpacePermission(node)).build());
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
                        ConfluenceMapper.timestamp(page.path("generatedAt").asString(""));
                for (JsonNode node : page.path("results")) {
                    ListSpacePermissionTransitionCombinationsResponse.Builder out =
                            ListSpacePermissionTransitionCombinationsResponse.newBuilder()
                                    .setCombination(session.mapper().toBulkTransitionCombination(node));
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
                    .setTask(requireValid(session.mapper().toBulkTransitionTaskStatus(node))).build());
        });
    }

    void getAdminKey(GetAdminKeyRequest request, StreamObserver<GetAdminKeyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetAdminKeyResponse.newBuilder().setAdminKey(requireValid(
                    session.mapper().toAdminKey(session.client().get("/api/v2/admin-key")))).build());
        });
    }

    void searchContent(SearchContentRequest request,
            StreamObserver<SearchContentResponse> observer) {
        handle(observer, () -> {
            Map<String, String> query = CqlSearch.contentQuery(request);
            Session session = session(request.getConnectionId());
            CqlSearch search = new CqlSearch(session.client(), session.mapper());
            searchPages(search, CqlSearch.CONTENT_ROUTE, query, request.getCursor(),
                    request.getMaxResults(),
                    node -> observer.onNext(SearchContentResponse.newBuilder()
                            .setResult(search.toResult(node)).build()),
                    page -> observer.onNext(SearchContentResponse.newBuilder().setPage(page).build()));
            observer.onCompleted();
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

    /**
     * Streams the results of a search page by page, each page followed by
     * its {@link SearchPage}, until the last page or {@code maxResults}
     * results (0 = no cap).
     */
    private static void searchPages(CqlSearch search, String route, Map<String, String> query,
            String cursor, int maxResults, Consumer<JsonNode> onResult, Consumer<SearchPage> onPage)
            throws IOException, InterruptedException {
        long[] sent = {0};
        search.walk(route, query, cursor, (results, page) -> {
            requireNotCancelled();
            for (JsonNode node : results) {
                if (maxResults > 0 && sent[0] == maxResults) {
                    break;
                }
                onResult.accept(node);
                sent[0]++;
            }
            onPage.accept(page);
            return maxResults == 0 || sent[0] < maxResults;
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
