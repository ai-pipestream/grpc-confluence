package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/** Page and blog post reads. */
final class PageHandlers extends ConfluenceHandlers {

    PageHandlers(Shared shared) {
        super(shared);
    }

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
}
