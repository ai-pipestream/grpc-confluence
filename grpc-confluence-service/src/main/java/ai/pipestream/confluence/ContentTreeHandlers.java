package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/**
 * Custom content, whiteboards, databases and their data, folders, Smart Links and the content
 * tree.
 */
final class ContentTreeHandlers extends ConfluenceHandlers {

    ContentTreeHandlers(Shared shared) {
        super(shared);
    }

    /** Whiteboards, databases, folders and Smart Links. */
    private static final Set<String> TREE_INCLUDES = Set.of("include-collaborators",
            "include-direct-children", "include-operations", "include-properties");

    void listCustomContent(ListCustomContentRequest request,
            StreamObserver<ListCustomContentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("type", requireId(request.getType(), "type"));
            String path;
            String route;
            if (!request.getSpaceId().isBlank()) {
                route = "GET /spaces/{id}/custom-content";
                if (request.hasContainer()) {
                    throw invalid("space_id and container are mutually exclusive");
                }
                path = "/api/v2/spaces/" + request.getSpaceId() + "/custom-content";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getSpaceIdsList().isEmpty(), "space_ids", route);
                reject(request.getSort().getField() != SortField.SORT_FIELD_UNSPECIFIED, "sort", route);
                listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.CUSTOM_BODY, route);
                stream(session, path, query, observer, node -> ListCustomContentResponse.newBuilder()
                        .setCustomContent(requireValid(session.mapper().toCustomContent(node))).build());
                return;
            }
            if (request.hasContainer()) {
                ContentRef container = request.getContainer();
                path = ConfluenceRoutes.contentPath(container, EnumSet.of(
                        ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST),
                        "ListCustomContent container (a space scope is space_id)") + "/custom-content";
                route = "GET /" + ConfluenceRoutes.segment(container.getType()) + "/{id}/custom-content";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getSpaceIdsList().isEmpty(), "space_ids", route);
            } else {
                path = "/api/v2/custom-content";
                route = "GET /custom-content";
                query.list("id", request.getIdsList()).list("space-id", request.getSpaceIdsList());
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(),
                    ConfluenceRoutes.CUSTOM_CONTENT_SORT, route));
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.CUSTOM_BODY, route);
            stream(session, path, query, observer, node -> ListCustomContentResponse.newBuilder()
                    .setCustomContent(requireValid(session.mapper().toCustomContent(node))).build());
        });
    }

    void getCustomContent(GetCustomContentRequest request,
            StreamObserver<GetCustomContentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = singleBodyQuery(request.getBodyFormat(),
                    ConfluenceRoutes.CUSTOM_SINGLE_BODY, "GET /custom-content/{id}");
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), ATTACHMENT_INCLUDES);
            JsonNode node = requireBodySlots(session.client().get(
                    "/api/v2/custom-content/" + requireId(request.getId(), "id"), query.map()),
                    "GET /custom-content/{id}");
            reply(observer, GetCustomContentResponse.newBuilder()
                    .setCustomContent(requireValid(session.mapper().toCustomContent(node))).build());
        });
    }

    void getWhiteboard(GetWhiteboardRequest request,
            StreamObserver<GetWhiteboardResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "whiteboards", request.getId(), request.getInclude());
            reply(observer, GetWhiteboardResponse.newBuilder()
                    .setWhiteboard(requireValid(session.mapper().toWhiteboard(node))).build());
        });
    }

    void getDatabase(GetDatabaseRequest request, StreamObserver<GetDatabaseResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "databases", request.getId(), request.getInclude());
            reply(observer, GetDatabaseResponse.newBuilder()
                    .setDatabase(requireValid(session.mapper().toDatabase(node))).build());
        });
    }

    void getFolder(GetFolderRequest request, StreamObserver<GetFolderResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "folders", request.getId(), request.getInclude());
            reply(observer, GetFolderResponse.newBuilder()
                    .setFolder(requireValid(session.mapper().toFolder(node))).build());
        });
    }

    void getSmartLink(GetSmartLinkRequest request,
            StreamObserver<GetSmartLinkResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "embeds", request.getId(), request.getInclude());
            reply(observer, GetSmartLinkResponse.newBuilder()
                    .setSmartLink(requireValid(session.mapper().toSmartLink(node))).build());
        });
    }

    /** {@code GET /{whiteboards|databases|folders|embeds}/{id}} with the tree include-* flags. */
    private static JsonNode getTreeNode(Session session, String segment, String id,
            ContentIncludes include) throws IOException, InterruptedException {
        Query query = new Query();
        includes(query, include, TREE_INCLUDES);
        return session.client().get("/api/v2/" + segment + "/" + requireId(id, "id"), query.map());
    }

    void listChildren(ListChildrenRequest request,
            StreamObserver<ListChildrenResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef parent = request.getParent();
            String path;
            String route;
            Set<SortField> sortable;
            if (parent.getType() == ContentType.CONTENT_TYPE_CUSTOM_CONTENT) {
                path = "/api/v2/custom-content/" + requireId(parent.getId(), "parent id") + "/children";
                route = "GET /custom-content/{id}/children";
                sortable = ConfluenceRoutes.CHILD_CUSTOM_CONTENT_SORT;
            } else {
                path = ConfluenceRoutes.contentPath(parent, ConfluenceRoutes.TREE_NODES,
                        "ListChildren") + "/direct-children";
                route = "GET /" + ConfluenceRoutes.segment(parent.getType()) + "/{id}/direct-children";
                sortable = ConfluenceRoutes.TREE_SORT;
            }
            Query query = limit(session).put("sort",
                    ConfluenceRoutes.sort(request.getSort(), sortable, route));
            stream(session, path, query, observer, node -> ListChildrenResponse.newBuilder()
                    .setEntry(requireValid(ContentMetadataMapper.toTreeEntry(node))).build());
        });
    }

    void listDescendants(ListDescendantsRequest request,
            StreamObserver<ListDescendantsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getRoot(), ConfluenceRoutes.TREE_NODES,
                    "ListDescendants") + "/descendants";
            if (request.getDepth() < 0) {
                throw invalid("depth must not be negative");
            }
            Query query = limit(session);
            if (request.getDepth() > 0) {
                query.put("depth", String.valueOf(request.getDepth()));
            }
            stream(session, path, query, observer, node -> ListDescendantsResponse.newBuilder()
                    .setEntry(requireValid(ContentMetadataMapper.toTreeEntry(node))).build());
        });
    }

    /**
     * The API answers ancestors top-down, at most {@code limit} at a time,
     * and continues "by calling this endpoint with the ID of the first
     * ancestor": when a call comes back full, the walk repeats from the
     * highest ancestor (on its own kind's route) and prepends the result.
     */
    void listAncestors(ListAncestorsRequest request,
            StreamObserver<ListAncestorsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<JsonNode> chain = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            String path = ConfluenceRoutes.contentPath(request.getContent(), ConfluenceRoutes.TREE_NODES,
                    "ListAncestors");
            while (path != null) {
                JsonNode body = session.client().getList(path + "/ancestors",
                        Map.of("limit", String.valueOf(MAX_LIMIT)));
                List<JsonNode> batch = new ArrayList<>();
                body.path("results").forEach(batch::add);
                chain.addAll(0, batch);
                path = null;
                if (batch.size() >= MAX_LIMIT) {
                    JsonNode top = batch.getFirst();
                    String segment = ancestorSegment(top.path("type").asString(""));
                    String id = top.path("id").asString("");
                    if (segment != null && !id.isEmpty() && seen.add(segment + "/" + id)) {
                        path = "/api/v2/" + segment + "/" + id;
                    }
                }
            }
            for (JsonNode node : chain) {
                observer.onNext(ListAncestorsResponse.newBuilder()
                        .setAncestor(ContentMetadataMapper.toAncestor(node)).build());
            }
            observer.onCompleted();
        });
    }

    /** The route segment of an ancestor's {@code type}; null when unknown. */
    private static String ancestorSegment(String type) {
        return ContentKind.ofWire(type).filter(kind -> kind == ContentKind.PAGE || kind.tree())
                .map(ContentKind::segment).orElse(null);
    }

    void listDatabaseFields(ListDatabaseFieldsRequest request,
            StreamObserver<ListDatabaseFieldsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/databases/" + requireId(request.getDatabaseId(), "database_id")
                    + "/fields", limit(session), observer, node -> ListDatabaseFieldsResponse.newBuilder()
                    .setField(DatabaseDataMapper.toDatabaseField(node)).build());
        });
    }

    void listDatabaseEntries(ListDatabaseEntriesRequest request,
            StreamObserver<ListDatabaseEntriesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session);
            for (DatabaseEntryFilter filter : request.getFiltersList()) {
                putEntryFilter(query, filter);
            }
            if (request.hasSort()) {
                String field = requireId(request.getSort().getFieldId(), "sort.field_id");
                query.put("sort", (request.getSort().getDescending() ? "-" : "") + field);
            }
            stream(session, "/api/v2/databases/" + requireId(request.getDatabaseId(), "database_id")
                    + "/entries", query, observer, node -> ListDatabaseEntriesResponse.newBuilder()
                    .setEntry(DatabaseDataMapper.toDatabaseEntry(node)).build());
        });
    }

    /**
     * One filter in the spec's bracket grammar: {@code filter[f]=eq:v},
     * {@code filter[f]=in:a,b}, {@code filter[f]=$empty} and
     * {@code filter[f][gt|gte|lt|lte]=v}. Explicit {@code eq:} is always
     * used so a literal that looks like an operator stays a literal.
     */
    static void putEntryFilter(Query query, DatabaseEntryFilter filter) {
        String field = requireId(filter.getFieldId(), "filter.field_id");
        String scoped = "filter[" + field + "]";
        List<String> values = filter.getValuesList();
        String name;
        String value;
        switch (filter.getOperator()) {
            case DATABASE_ENTRY_FILTER_OPERATOR_UNSPECIFIED, DATABASE_ENTRY_FILTER_OPERATOR_EQUALS -> {
                name = scoped;
                value = "eq:" + single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_IN -> {
                if (values.isEmpty()) {
                    throw invalid("filter on " + field + ": IN needs at least one value");
                }
                for (String member : values) {
                    if (member.indexOf(',') >= 0) {
                        throw invalid("filter on " + field + ": an IN member cannot contain a comma"
                                + " (the API has no escape); use EQUALS for that literal");
                    }
                }
                name = scoped;
                value = "in:" + String.join(",", values);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_EMPTY -> {
                if (!values.isEmpty()) {
                    throw invalid("filter on " + field + ": EMPTY takes no values");
                }
                name = scoped;
                value = "$empty";
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_GREATER_THAN -> {
                name = scoped + "[gt]";
                value = single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_GREATER_THAN_OR_EQUAL -> {
                name = scoped + "[gte]";
                value = single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_LESS_THAN -> {
                name = scoped + "[lt]";
                value = single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_LESS_THAN_OR_EQUAL -> {
                name = scoped + "[lte]";
                value = single(filter);
            }
            default -> throw invalid("unknown filter operator on " + field);
        }
        if (query.has(name)) {
            throw invalid("two filters on " + name + "; the API takes one per field and operator");
        }
        query.put(name, value);
    }

    private static String single(DatabaseEntryFilter filter) {
        if (filter.getValuesCount() != 1) {
            throw invalid("filter on " + filter.getFieldId() + ": " + filter.getOperator()
                    + " takes exactly one value");
        }
        return filter.getValues(0);
    }

    void getDatabaseEntry(GetDatabaseEntryRequest request,
            StreamObserver<GetDatabaseEntryResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/databases/"
                    + requireId(request.getDatabaseId(), "database_id") + "/entries/"
                    + requireId(request.getEntryId(), "entry_id"));
            reply(observer, GetDatabaseEntryResponse.newBuilder()
                    .setEntry(DatabaseDataMapper.toDatabaseEntry(node)).build());
        });
    }

    void listDatabaseViews(ListDatabaseViewsRequest request,
            StreamObserver<ListDatabaseViewsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/databases/" + requireId(request.getDatabaseId(), "database_id")
                    + "/views", limit(session), observer, node -> ListDatabaseViewsResponse.newBuilder()
                    .setView(DatabaseDataMapper.toDatabaseView(node)).build());
        });
    }
}
