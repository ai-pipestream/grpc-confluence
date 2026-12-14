package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.EnumSet;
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

/**
 * Pages and blog posts, with their versions, labels, properties and operations; inline tasks;
 * content types; CQL content search.
 */
final class ContentHandlers extends ConfluenceHandlers {

    ContentHandlers(Shared shared) {
        super(shared);
    }

    /** {@code POST /content/convert-ids-to-types} accepts at most this many ids per call. */
    static final int CONVERT_IDS_MAX_IDS = 100;

    private static final Set<String> PAGE_INCLUDES = Set.of("include-labels",
            "include-properties", "include-operations", "include-likes", "include-versions",
            "include-favorited-by-current-user-status", "include-webresources",
            "include-collaborators", "include-direct-children");
    private static final Set<String> BLOG_POST_INCLUDES = Set.of("include-labels",
            "include-properties", "include-operations", "include-likes", "include-versions",
            "include-favorited-by-current-user-status", "include-webresources",
            "include-collaborators");

    /** Statuses {@code GET /pages/{id}} accepts. */
    private static final Set<String> PAGE_SINGLE_STATUSES =
            values("current", "archived", "trashed", "deleted", "historical", "draft");
    /** Statuses {@code GET /pages} and {@code GET /spaces/{id}/pages} accept. */
    private static final Set<String> PAGE_LIST_STATUSES =
            values("current", "archived", "deleted", "trashed");
    /** Statuses {@code GET /blogposts/{id}} accepts. */
    private static final Set<String> BLOG_POST_SINGLE_STATUSES =
            values("current", "trashed", "deleted", "historical", "draft");
    /** Statuses {@code GET /blogposts} accepts. */
    private static final Set<String> BLOG_POST_LIST_STATUSES =
            values("current", "deleted", "trashed");

    void getPage(GetPageRequest request, StreamObserver<GetPageResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String route = "GET /pages/{id}";
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.SINGLE_BODY, route)
                    .flag("get-draft", request.getGetDraft())
                    .put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                            PAGE_SINGLE_STATUSES, route));
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), PAGE_INCLUDES);
            JsonNode node = requireBodySlots(session.client().get(
                    "/api/v2/pages/" + requireId(request.getId(), "id"), query.map()), route);
            reply(observer, GetPageResponse.newBuilder()
                    .setPage(requireValid(session.mapper().toPage(node))).build());
        });
    }

    void getBlogPost(GetBlogPostRequest request,
            StreamObserver<GetBlogPostResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String route = "GET /blogposts/{id}";
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.SINGLE_BODY, route)
                    .flag("get-draft", request.getGetDraft())
                    .put("status", ConfluenceRoutes.blogPostStatuses(request.getStatusesList(),
                            BLOG_POST_SINGLE_STATUSES, route));
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), BLOG_POST_INCLUDES);
            JsonNode node = requireBodySlots(session.client().get(
                    "/api/v2/blogposts/" + requireId(request.getId(), "id"), query.map()), route);
            reply(observer, GetBlogPostResponse.newBuilder()
                    .setBlogPost(requireValid(session.mapper().toBlogPost(node))).build());
        });
    }

    void listPages(ListPagesRequest request, StreamObserver<ListPagesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> spaceIds = spaceIds(request.getSpaceId(), request.getSpaceIdsList());
            Query query = limit(session);
            String path;
            String route;
            if (!request.getLabelId().isBlank()) {
                route = "GET /labels/{id}/pages";
                path = "/api/v2/labels/" + request.getLabelId() + "/pages";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getStatusesList().isEmpty(), "statuses", route);
                reject(!request.getTitle().isEmpty(), "title", route);
                reject(request.getSubtype() != PageSubtype.PAGE_SUBTYPE_UNSPECIFIED, "subtype", route);
                reject(request.getRootOnly(), "root_only", route);
                query.list("space-id", spaceIds);
            } else if (request.getRootOnly()) {
                route = "GET /spaces/{id}/pages";
                path = "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id (root_only)")
                        + "/pages";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getSpaceIdsList().isEmpty(), "space_ids", route);
                reject(request.getSubtype() != PageSubtype.PAGE_SUBTYPE_UNSPECIFIED, "subtype", route);
                query.put("depth", "root")
                        .put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                                PAGE_LIST_STATUSES, route))
                        .put("title", request.getTitle());
            } else {
                route = "GET /pages";
                path = "/api/v2/pages";
                query.list("id", request.getIdsList())
                        .list("space-id", spaceIds)
                        .put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                                PAGE_LIST_STATUSES, route))
                        .put("title", request.getTitle());
                if (request.getSubtype() != PageSubtype.PAGE_SUBTYPE_UNSPECIFIED) {
                    query.put("subtype", apiValue(request.getSubtype(), "PAGE_SUBTYPE_"));
                }
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.PAGE_SORT, route));
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY, route);
            walk(session, path, query.map(), node -> observer.onNext(ListPagesResponse.newBuilder()
                    .setPage(requireValid(session.mapper().toPage(node))).build()));
            observer.onCompleted();
        });
    }

    void listBlogPosts(ListBlogPostsRequest request,
            StreamObserver<ListBlogPostsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> spaceIds = spaceIds(request.getSpaceId(), request.getSpaceIdsList());
            Query query = limit(session).list("space-id", spaceIds);
            String path;
            String route;
            if (!request.getLabelId().isBlank()) {
                route = "GET /labels/{id}/blogposts";
                path = "/api/v2/labels/" + request.getLabelId() + "/blogposts";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getStatusesList().isEmpty(), "statuses", route);
                reject(!request.getTitle().isEmpty(), "title", route);
            } else {
                route = "GET /blogposts";
                path = "/api/v2/blogposts";
                query.list("id", request.getIdsList())
                        .put("status", ConfluenceRoutes.blogPostStatuses(request.getStatusesList(),
                                BLOG_POST_LIST_STATUSES, route))
                        .put("title", request.getTitle());
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(),
                    ConfluenceRoutes.BLOG_POST_SORT, route));
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY, route);
            walk(session, path, query.map(), node -> observer.onNext(
                    ListBlogPostsResponse.newBuilder()
                            .setBlogPost(requireValid(session.mapper().toBlogPost(node))).build()));
            observer.onCompleted();
        });
    }

    /** {@code space_id} or {@code space_ids}; both set is ambiguous. */
    private static List<String> spaceIds(String spaceId, List<String> spaceIds) {
        if (spaceId.isBlank()) {
            return spaceIds;
        }
        if (!spaceIds.isEmpty()) {
            throw invalid("set space_id or space_ids, not both");
        }
        return List.of(spaceId);
    }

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
                    .setLabel(requireValid(ContentMetadataMapper.toLabel(node))).build());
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
                    .setVersion(requireValid(ContentMetadataMapper.toVersionEntry(node))).build());
        });
    }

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
                    .setTask(requireValid(ContentMetadataMapper.toTask(node))).build());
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
                    .setTask(requireValid(ContentMetadataMapper.toTask(node))).build());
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
                            .setProperty(requireValid(ContentMetadataMapper.toContentProperty(node))).build());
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
                response.addAllResults(ContentMetadataMapper.toResolvedContentTypes(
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
                    ContentMetadataMapper.toDetailedVersion(session.client().get(path)))).build());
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
                    ContentMetadataMapper.toOperations(session.client().get(path + "/operations"))).build());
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
                    .setProperty(requireValid(ContentMetadataMapper.toContentProperty(node))).build());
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
}
