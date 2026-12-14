package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/** Footer and inline comment reads. */
final class CommentHandlers extends ConfluenceHandlers {

    CommentHandlers(Shared shared) {
        super(shared);
    }

    private static final Set<String> COMMENT_INCLUDES = Set.of("include-properties",
            "include-operations", "include-likes", "include-versions");

    /** Statuses {@code GET /pages/{id}/{footer,inline}-comments} accept. */
    private static final Set<String> PAGE_COMMENT_STATUSES =
            values("current", "archived", "trashed", "deleted", "historical", "draft");
    /** Statuses {@code GET /blogposts/{id}/{footer,inline}-comments} accept. */
    private static final Set<String> BLOG_POST_COMMENT_STATUSES =
            values("current", "deleted", "trashed", "historical", "draft");

    /** One comment route to walk and the kind its comments carry. */
    private record CommentRoute(String path, String route, CommentKind kind) {
    }

    /**
     * Scope resolution follows the request docs: {@code parent_comment_id},
     * else {@code container}, else the workspace. Kind UNSPECIFIED means
     * both kinds where a route serves both (footer first), except that
     * resolution filters only exist on inline comments and so select the
     * inline route alone; for replies it means footer, then inline when the
     * footer route does not know the comment.
     */
    void listComments(ListCommentsRequest request,
            StreamObserver<ListCommentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            CommentKind kind = request.getKind();
            boolean resolution = !request.getResolutionStatusesList().isEmpty();
            if (resolution && kind == CommentKind.COMMENT_KIND_FOOTER) {
                throw invalid("resolution_statuses only apply to inline comments");
            }
            boolean attachmentScope = request.getParentCommentId().isBlank() && request.hasContainer()
                    && request.getContainer().getType() == ContentType.CONTENT_TYPE_ATTACHMENT;
            reject(request.hasVersion() && !attachmentScope, "version",
                    "every comment route but GET /attachments/{id}/footer-comments");
            CommentPlan plan = plan(request, kind, resolution);
            for (CommentRoute route : plan.routes()) {
                Query query = commentQuery(session, request, route, plan.statuses(), attachmentScope, resolution);
                Consumer<JsonNode> emit = node -> observer.onNext(ListCommentsResponse.newBuilder()
                        .setComment(requireValid(session.mapper().toComment(node, route.kind())))
                        .build());
                if (plan.fallBackToInline() && route.kind() == CommentKind.COMMENT_KIND_FOOTER) {
                    if (walkIfFound(session, route.path(), query.map(), emit)) {
                        break; // the parent is a footer comment: its replies are footer comments
                    }
                    continue;
                }
                walk(session, route.path(), query.map(), emit);
            }
            observer.onCompleted();
        });
    }

    /** The routes a {@code ListComments} request reads, in order, and the statuses they take. */
    private record CommentPlan(List<CommentRoute> routes, boolean fallBackToInline, Set<String> statuses) {
    }

    /** Chooses the routes of a {@code ListComments} request: under a parent, a container or the site. */
    private static CommentPlan plan(ListCommentsRequest request, CommentKind kind, boolean resolution) {
        List<CommentRoute> routes = new ArrayList<>();
        boolean fallBackToInline = false;
        Set<String> statuses = null;
        if (!request.getParentCommentId().isBlank()) {
            String id = request.getParentCommentId();
            if (kind != CommentKind.COMMENT_KIND_INLINE && !resolution) {
                routes.add(new CommentRoute("/api/v2/footer-comments/" + id + "/children",
                        "GET /footer-comments/{id}/children", CommentKind.COMMENT_KIND_FOOTER));
            }
            if (kind != CommentKind.COMMENT_KIND_FOOTER) {
                routes.add(new CommentRoute("/api/v2/inline-comments/" + id + "/children",
                        "GET /inline-comments/{id}/children", CommentKind.COMMENT_KIND_INLINE));
            }
            fallBackToInline = routes.size() == 2;
            reject(!request.getStatusesList().isEmpty(), "statuses", "GET /{kind}-comments/{id}/children");
            reject(resolution, "resolution_statuses", "GET /{kind}-comments/{id}/children");
        } else if (request.hasContainer()) {
            ContentRef container = request.getContainer();
            String base = ConfluenceRoutes.contentPath(container, EnumSet.of(
                    ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                    ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT),
                    "ListComments container");
            String segment = ConfluenceRoutes.segment(container.getType());
            boolean inlineCapable = container.getType() == ContentType.CONTENT_TYPE_PAGE
                    || container.getType() == ContentType.CONTENT_TYPE_BLOG_POST;
            if (!inlineCapable && (kind == CommentKind.COMMENT_KIND_INLINE || resolution)) {
                throw invalid("inline comments exist on pages and blog posts only");
            }
            if (kind != CommentKind.COMMENT_KIND_INLINE && !resolution) {
                routes.add(new CommentRoute(base + "/footer-comments",
                        "GET /" + segment + "/{id}/footer-comments", CommentKind.COMMENT_KIND_FOOTER));
            }
            if (inlineCapable && kind != CommentKind.COMMENT_KIND_FOOTER) {
                routes.add(new CommentRoute(base + "/inline-comments",
                        "GET /" + segment + "/{id}/inline-comments", CommentKind.COMMENT_KIND_INLINE));
            }
            if (inlineCapable) {
                statuses = container.getType() == ContentType.CONTENT_TYPE_PAGE
                        ? PAGE_COMMENT_STATUSES : BLOG_POST_COMMENT_STATUSES;
            } else {
                reject(!request.getStatusesList().isEmpty(), "statuses",
                        "GET /" + segment + "/{id}/footer-comments");
            }
        } else {
            reject(!request.getStatusesList().isEmpty(), "statuses",
                    "GET /footer-comments, GET /inline-comments");
            reject(resolution, "resolution_statuses", "GET /inline-comments");
            if (kind != CommentKind.COMMENT_KIND_INLINE) {
                routes.add(new CommentRoute("/api/v2/footer-comments", "GET /footer-comments",
                        CommentKind.COMMENT_KIND_FOOTER));
            }
            if (kind != CommentKind.COMMENT_KIND_FOOTER) {
                routes.add(new CommentRoute("/api/v2/inline-comments", "GET /inline-comments",
                        CommentKind.COMMENT_KIND_INLINE));
            }
        }
        return new CommentPlan(routes, fallBackToInline, statuses);
    }

    /** The query of one comment route. */
    private Query commentQuery(Session session, ListCommentsRequest request, CommentRoute route,
            Set<String> statuses, boolean attachmentScope, boolean resolution) {
        Query query = limit(session)
                .put("sort", ConfluenceRoutes.sort(request.getSort(),
                        ConfluenceRoutes.DATED_SORT, route.route()));
        listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY,
                route.route());
        if (statuses != null) {
            query.put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                    statuses, route.route()));
        }
        if (attachmentScope && request.hasVersion()) {
            query.put("version", String.valueOf(request.getVersion()));
        }
        if (route.kind() == CommentKind.COMMENT_KIND_INLINE && resolution) {
            List<String> wire = new ArrayList<>();
            for (InlineCommentResolutionStatus status : request.getResolutionStatusesList()) {
                wire.add(ConfluenceRoutes.status(status.getValueDescriptor().getName(),
                        "INLINE_COMMENT_RESOLUTION_STATUS_",
                        values("resolved", "open", "dangling", "reopened"), route.route()));
            }
            query.list("resolution-status", wire);
        }
        return query;
    }

    void getComment(GetCommentRequest request, StreamObserver<GetCommentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String id = requireId(request.getId(), "id");
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.SINGLE_BODY,
                    "GET /{kind}-comments/{id}");
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), COMMENT_INCLUDES);
            CommentKind kind = request.getKind();
            JsonNode node;
            if (kind == CommentKind.COMMENT_KIND_INLINE) {
                node = session.client().get("/api/v2/inline-comments/" + id, query.map());
            } else if (kind == CommentKind.COMMENT_KIND_FOOTER) {
                node = session.client().get("/api/v2/footer-comments/" + id, query.map());
            } else {
                try {
                    node = session.client().get("/api/v2/footer-comments/" + id, query.map());
                    kind = CommentKind.COMMENT_KIND_FOOTER;
                } catch (ConfluenceApiException e) {
                    if (e.status() != 404) {
                        throw e;
                    }
                    node = session.client().get("/api/v2/inline-comments/" + id, query.map());
                    kind = CommentKind.COMMENT_KIND_INLINE;
                }
            }
            requireBodySlots(node, "GET /{kind}-comments/{id}");
            reply(observer, GetCommentResponse.newBuilder()
                    .setComment(requireValid(session.mapper().toComment(node, kind))).build());
        });
    }
}
