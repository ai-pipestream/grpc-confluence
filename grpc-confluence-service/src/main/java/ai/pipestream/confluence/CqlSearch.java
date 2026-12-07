package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.BodyType;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.CqlContent;
import ai.pipestream.confluence.v1.CqlContext;
import ai.pipestream.confluence.v1.SearchBreadcrumb;
import ai.pipestream.confluence.v1.SearchContainer;
import ai.pipestream.confluence.v1.SearchContentExpansion;
import ai.pipestream.confluence.v1.SearchContentRequest;
import ai.pipestream.confluence.v1.SearchPage;
import ai.pipestream.confluence.v1.SearchResult;
import ai.pipestream.confluence.v1.SearchUserExpansion;
import ai.pipestream.confluence.v1.SearchUsersRequest;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceIcon;
import ai.pipestream.confluence.v1.SpaceStatus;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.confluence.v1.User;
import ai.pipestream.confluence.v1.UserKind;
import ai.pipestream.confluence.v1.Version;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The REST v1 CQL search routes ({@code GET /rest/api/search} and
 * {@code GET /rest/api/search/user}): request validation, the query each
 * request sends, the cursor walk over the result pages, and the mapping of
 * the v1 search answer onto {@link SearchResult} and {@link SearchPage}.
 *
 * <p>Pages are walked by following the {@code next} link of each answer, as
 * the route documents; no {@code start} offset is ever sent. A parameter of
 * the first request that a {@code next} link does not carry is added to it,
 * so every page answers the same query.</p>
 */
final class CqlSearch {

    /** The content search route. */
    static final String CONTENT_ROUTE = "/rest/api/search";
    /** The user search route. */
    static final String USER_ROUTE = "/rest/api/search/user";
    /**
     * The most results per call when {@code body.export_view} or
     * {@code body.styled_view} is expanded (route documentation).
     */
    static final int RENDERED_BODY_PAGE_LIMIT = 25;

    private static final ObjectMapper JSON = JsonMapper.builder(ConfluenceClient.JSON_FACTORY).build();
    private static final Set<ContentStatus> CONTEXT_STATUSES = EnumSet.of(
            ContentStatus.CONTENT_STATUS_CURRENT, ContentStatus.CONTENT_STATUS_DRAFT,
            ContentStatus.CONTENT_STATUS_ARCHIVED, ContentStatus.CONTENT_STATUS_HISTORICAL,
            ContentStatus.CONTENT_STATUS_TRASHED);

    private final ConfluenceClient client;
    private final ConfluenceMapper mapper;

    /**
     * Creates the search over one connection.
     *
     * @param client the authorized REST client
     * @param mapper the response mapper of the same connection
     */
    CqlSearch(ConfluenceClient client, ConfluenceMapper mapper) {
        this.client = client;
        this.mapper = mapper;
    }

    /** What a walk is told about each page. */
    @FunctionalInterface
    interface PageVisitor {
        /**
         * Takes one page.
         *
         * @param results the page's results, in answer order
         * @param page the page's counts and cursors
         * @return false to stop the walk after this page
         * @throws IOException if handling the page reads Confluence and that fails
         * @throws InterruptedException if the calling thread is interrupted
         */
        boolean visit(List<JsonNode> results, SearchPage page)
                throws IOException, InterruptedException;
    }

    /**
     * Walks the pages of one search, from the first request (or the page
     * {@code cursor} names) to the last page or until {@code visitor} stops.
     * A 400 answer fails with INVALID_ARGUMENT naming {@code cql} and
     * carrying Confluence's message; any other failure is thrown as the
     * client raised it.
     *
     * @param route {@link #CONTENT_ROUTE} or {@link #USER_ROUTE}
     * @param query the query of the first request
     * @param cursor the cursor to start from; empty = the first page
     * @param visitor what each page is handed to
     * @throws IOException if a call fails or a {@code next} link repeats
     * @throws InterruptedException if the calling thread is interrupted
     */
    void walk(String route, Map<String, String> query, String cursor, PageVisitor visitor)
            throws IOException, InterruptedException {
        Map<String, String> first = new TreeMap<>(query);
        if (!cursor.isEmpty()) {
            first.put("cursor", cursor);
        }
        String url = route;
        Map<String, String> params = first;
        String pageCursor = cursor;
        ConfluenceClient.CursorGuard guard = new ConfluenceClient.CursorGuard("GET " + route);
        while (url != null) {
            ConfluenceClient.ResultPage answer;
            try {
                answer = client.getPage(url, params);
            } catch (ConfluenceClient.ConfluenceApiException e) {
                if (e.status() == 400) {
                    throw Status.INVALID_ARGUMENT.withDescription(
                            "cql: Confluence could not run the query: " + message(e))
                            .withCause(e).asRuntimeException();
                }
                throw e;
            }
            String next = guard.check(answer.nextUrl() == null ? null
                    : completed(answer.nextUrl(), query));
            List<JsonNode> results = new ArrayList<>();
            ConfluenceClient.requireResults(answer.body(), route).forEach(results::add);
            SearchPage page = toPage(answer.body(), route, pageCursor,
                    next == null ? "" : queryParam(next, "cursor"));
            if (!visitor.visit(results, page)) {
                return;
            }
            url = next;
            params = Map.of();
            pageCursor = page.getNextCursor();
        }
    }

    /** The message Confluence put in an error answer, or the answer itself. */
    static String message(ConfluenceClient.ConfluenceApiException e) {
        String body = e.body();
        try {
            JsonNode node = ConfluenceClient.parse(JSON, body);
            if (node != null && node.path("message").isString()
                    && !node.path("message").asString().isBlank()) {
                return node.path("message").asString();
            }
        } catch (IOException notJson) {
            // The body is not JSON: it is the message.
        }
        String oneLine = body.replace('\n', ' ').trim();
        return oneLine.isEmpty() ? "HTTP 400 with an empty body"
                : oneLine.length() <= 500 ? oneLine : oneLine.substring(0, 500) + "...";
    }

    /** {@code next} with every parameter of {@code query} it does not carry added. */
    static String completed(String next, Map<String, String> query) {
        Set<String> present = new LinkedHashSet<>(queryParams(next).keySet());
        StringBuilder url = new StringBuilder(next);
        boolean hasQuery = next.contains("?");
        for (Map.Entry<String, String> entry : query.entrySet()) {
            if (present.contains(entry.getKey())) {
                continue;
            }
            url.append(hasQuery ? '&' : '?')
                    .append(URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8))
                    .append('=')
                    .append(URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8));
            hasQuery = true;
        }
        return url.toString();
    }

    /** One decoded query parameter of a URL; empty when absent. */
    static String queryParam(String url, String name) {
        return queryParams(url).getOrDefault(name, "");
    }

    private static Map<String, String> queryParams(String url) {
        Map<String, String> params = new LinkedHashMap<>();
        String raw = URI.create(url).getRawQuery();
        if (raw == null || raw.isEmpty()) {
            return params;
        }
        for (String pair : raw.split("&")) {
            int eq = pair.indexOf('=');
            String name = eq < 0 ? pair : pair.substring(0, eq);
            String value = eq < 0 ? "" : pair.substring(eq + 1);
            params.putIfAbsent(URLDecoder.decode(name, StandardCharsets.UTF_8),
                    URLDecoder.decode(value, StandardCharsets.UTF_8));
        }
        return params;
    }

    // ======================================================================
    // REQUESTS
    // ======================================================================

    /**
     * The query a content search sends, after checking the request.
     *
     * @param request the rpc request
     * @return the query parameters of the first call
     * @throws StatusRuntimeException INVALID_ARGUMENT naming the field at fault
     */
    static Map<String, String> contentQuery(SearchContentRequest request) {
        Map<String, String> query = new TreeMap<>();
        query.put("cql", requireCql(request.getCql()));
        Set<String> expand = new LinkedHashSet<>();
        boolean renderedBody = false;
        for (SearchContentExpansion expansion : request.getExpandList()) {
            expand.add(switch (expansion) {
                case SEARCH_CONTENT_EXPANSION_SPACE -> "content.space";
                case SEARCH_CONTENT_EXPANSION_VERSION -> "content.version";
                case SEARCH_CONTENT_EXPANSION_HISTORY -> "content.history";
                case SEARCH_CONTENT_EXPANSION_ANCESTORS -> "content.ancestors";
                case SEARCH_CONTENT_EXPANSION_CONTAINER -> "content.container";
                case SEARCH_CONTENT_EXPANSION_BODY_STORAGE -> "content.body.storage";
                case SEARCH_CONTENT_EXPANSION_BODY_ATLAS_DOC_FORMAT -> "content.body.atlas_doc_format";
                case SEARCH_CONTENT_EXPANSION_BODY_VIEW -> "content.body.view";
                case SEARCH_CONTENT_EXPANSION_BODY_EXPORT_VIEW -> {
                    renderedBody = true;
                    yield "content.body.export_view";
                }
                case SEARCH_CONTENT_EXPANSION_BODY_STYLED_VIEW -> {
                    renderedBody = true;
                    yield "content.body.styled_view";
                }
                case SEARCH_CONTENT_EXPANSION_LABELS -> "content.metadata.labels";
                case SEARCH_CONTENT_EXPANSION_UNSPECIFIED, UNRECOGNIZED ->
                        throw invalid("expand holds " + expansion + ", which is not an expansion");
            });
        }
        int pageSize = request.getPageSize();
        if (pageSize < 0) {
            throw invalid("page_size must not be negative, got " + pageSize);
        }
        if (renderedBody && pageSize > RENDERED_BODY_PAGE_LIMIT) {
            throw invalid("page_size must be at most " + RENDERED_BODY_PAGE_LIMIT
                    + " when expand holds BODY_EXPORT_VIEW or BODY_STYLED_VIEW, got " + pageSize);
        }
        if (request.getMaxResults() < 0) {
            throw invalid("max_results must not be negative, got " + request.getMaxResults());
        }
        if (pageSize > 0) {
            query.put("limit", String.valueOf(pageSize));
        }
        if (!expand.isEmpty()) {
            query.put("expand", String.join(",", expand));
        }
        String excerpt = switch (request.getExcerpt()) {
            case SEARCH_EXCERPT_UNSPECIFIED -> null;
            case SEARCH_EXCERPT_HIGHLIGHT -> "highlight";
            case SEARCH_EXCERPT_INDEXED -> "indexed";
            case SEARCH_EXCERPT_NONE -> "none";
            case SEARCH_EXCERPT_HIGHLIGHT_UNESCAPED -> "highlight_unescaped";
            case SEARCH_EXCERPT_INDEXED_UNESCAPED -> "indexed_unescaped";
            case UNRECOGNIZED -> throw invalid("excerpt is not a known value");
        };
        if (excerpt != null) {
            query.put("excerpt", excerpt);
        }
        if (request.getIncludeArchivedSpaces()) {
            query.put("includeArchivedSpaces", "true");
        }
        if (request.getExcludeCurrentSpaces()) {
            query.put("excludeCurrentSpaces", "true");
        }
        if (request.hasCqlContext()) {
            query.put("cqlcontext", cqlContext(request.getCqlContext()));
        }
        return query;
    }

    /**
     * The query a user search sends, after checking the request.
     *
     * @param request the rpc request
     * @return the query parameters of the first call
     * @throws StatusRuntimeException INVALID_ARGUMENT naming the field at fault
     */
    static Map<String, String> userQuery(SearchUsersRequest request) {
        Map<String, String> query = new TreeMap<>();
        query.put("cql", requireCql(request.getCql()));
        if (request.getPageSize() < 0) {
            throw invalid("page_size must not be negative, got " + request.getPageSize());
        }
        if (request.getMaxResults() < 0) {
            throw invalid("max_results must not be negative, got " + request.getMaxResults());
        }
        if (request.getPageSize() > 0) {
            query.put("limit", String.valueOf(request.getPageSize()));
        }
        Set<String> expand = new LinkedHashSet<>();
        for (SearchUserExpansion expansion : request.getExpandList()) {
            expand.add(switch (expansion) {
                case SEARCH_USER_EXPANSION_OPERATIONS -> "operations";
                case SEARCH_USER_EXPANSION_PERSONAL_SPACE -> "personalSpace";
                case SEARCH_USER_EXPANSION_UNSPECIFIED, UNRECOGNIZED ->
                        throw invalid("expand holds " + expansion + ", which is not an expansion");
            });
        }
        if (!expand.isEmpty()) {
            query.put("expand", String.join(",", expand));
        }
        String filter = switch (request.getSitePermissionTypeFilter()) {
            case SITE_PERMISSION_TYPE_FILTER_UNSPECIFIED -> null;
            case SITE_PERMISSION_TYPE_FILTER_NONE -> "none";
            case SITE_PERMISSION_TYPE_FILTER_EXTERNAL_COLLABORATOR -> "externalCollaborator";
            case SITE_PERMISSION_TYPE_FILTER_ALL -> "all";
            case UNRECOGNIZED -> throw invalid("site_permission_type_filter is not a known value");
        };
        if (filter != null) {
            query.put("sitePermissionTypeFilter", filter);
        }
        return query;
    }

    private static String requireCql(String cql) {
        if (cql.isBlank()) {
            throw invalid("cql is required");
        }
        return cql;
    }

    /** The {@code cqlcontext} JSON of a request's context. */
    private static String cqlContext(CqlContext context) {
        ObjectNode node = JSON.createObjectNode();
        if (!context.getSpaceKey().isBlank()) {
            node.put("spaceKey", context.getSpaceKey());
        }
        if (!context.getContentId().isBlank()) {
            node.put("contentId", context.getContentId());
        }
        if (context.getContentStatusesCount() > 0) {
            ArrayNode statuses = node.putArray("contentStatuses");
            for (ContentStatus status : context.getContentStatusesList()) {
                if (!CONTEXT_STATUSES.contains(status)) {
                    throw invalid("cql_context.content_statuses holds " + status
                            + "; CURRENT, DRAFT, ARCHIVED, HISTORICAL and TRASHED are accepted");
                }
                statuses.add(status.name().substring("CONTENT_STATUS_".length())
                        .toLowerCase(Locale.ROOT));
            }
        }
        if (node.isEmpty()) {
            throw invalid("cql_context is set but names no space_key, content_id or "
                    + "content_statuses");
        }
        return ConfluenceClient.writeJson(node);
    }

    private static StatusRuntimeException invalid(String description) {
        return Status.INVALID_ARGUMENT.withDescription(description).asRuntimeException();
    }

    // ======================================================================
    // ANSWERS
    // ======================================================================

    /**
     * The page-level facts of one search answer. Every member the v1
     * document marks required must be there: a missing one fails as a
     * malformed answer naming it, not as a 0.
     *
     * @throws ConfluenceClient.MalformedResponseException when a required member is missing,
     *     or an integer member does not fit its typed field
     */
    static SearchPage toPage(JsonNode body, String route, String pageCursor, String nextCursor)
            throws ConfluenceClient.MalformedResponseException {
        for (String number : List.of("start", "limit", "size", "totalSize", "searchDuration")) {
            if (!body.path(number).isIntegralNumber()) {
                throw ConfluenceClient.MalformedResponseException.missing(route, number, body);
            }
        }
        for (String number : List.of("start", "limit", "size", "totalSize")) {
            if (!body.path(number).canConvertToInt()) {
                throw ConfluenceClient.MalformedResponseException.outOfRange(route, number, "int", body);
            }
        }
        if (!body.path("searchDuration").canConvertToLong()) {
            throw ConfluenceClient.MalformedResponseException.outOfRange(route, "searchDuration", "long", body);
        }
        if (!body.path("cqlQuery").isString()) {
            throw ConfluenceClient.MalformedResponseException.missing(route, "cqlQuery", body);
        }
        SearchPage.Builder page = SearchPage.newBuilder()
                .setStart(body.path("start").asInt())
                .setLimit(body.path("limit").asInt())
                .setSize(body.path("size").asInt())
                .setTotalSize(body.path("totalSize").asInt())
                .setCqlQuery(body.path("cqlQuery").asString())
                .setSearchDuration(body.path("searchDuration").asLong())
                .setNextCursor(nextCursor)
                .setPageCursor(pageCursor);
        if (body.path("archivedResultCount").isNumber()) {
            if (!body.path("archivedResultCount").canConvertToInt()) {
                throw ConfluenceClient.MalformedResponseException.outOfRange(route, "archivedResultCount",
                        "int", body);
            }
            page.setArchivedResultCount(body.path("archivedResultCount").asInt());
        }
        return page.build();
    }

    /**
     * One search result.
     *
     * @param node a {@code results[]} item of a search answer
     * @return the typed result
     */
    SearchResult toResult(JsonNode node) {
        SearchResult.Builder result = SearchResult.newBuilder()
                .setTitle(node.path("title").asString(""))
                .setExcerpt(node.path("excerpt").asString(""))
                .setUrl(node.path("url").asString(""))
                .setEntityType(node.path("entityType").asString(""))
                .setIconCssClass(node.path("iconCssClass").asString(""))
                .setFriendlyLastModified(node.path("friendlyLastModified").asString(""));
        if (node.path("content").isObject()) {
            result.setContent(toContent(node.path("content")));
        } else if (node.path("space").isObject()) {
            result.setSpace(toSpace(node.path("space")));
        } else if (node.path("user").isObject()) {
            result.setUser(toUser(node.path("user")));
        }
        if (node.path("resultParentContainer").isObject()) {
            result.setResultParentContainer(toContainer(node.path("resultParentContainer")));
        }
        if (node.path("resultGlobalContainer").isObject()) {
            result.setResultGlobalContainer(toContainer(node.path("resultGlobalContainer")));
        }
        for (JsonNode crumb : node.path("breadcrumbs")) {
            result.addBreadcrumbs(SearchBreadcrumb.newBuilder()
                    .setLabel(crumb.path("label").asString(""))
                    .setUrl(crumb.path("url").asString(""))
                    .setSeparator(crumb.path("separator").asString("")));
        }
        Timestamp modified = ConfluenceMapper.timestamp(node.path("lastModified").asString(""));
        if (modified != null) {
            result.setLastModified(modified);
        }
        if (node.path("score").isNumber()) {
            result.setScore(node.path("score").asDouble());
        }
        return result.build();
    }

    private static SearchContainer toContainer(JsonNode node) {
        return SearchContainer.newBuilder()
                .setTitle(node.path("title").asString(""))
                .setDisplayUrl(node.path("displayUrl").asString(""))
                .build();
    }

    /**
     * The {@code expand} value of a v1 content list for {@code expansions};
     * {@code null} when there is none.
     *
     * @param expansions the properties to expand
     * @param pageSize the page size asked for
     * @return the comma-separated expansions
     * @throws StatusRuntimeException INVALID_ARGUMENT naming the field at fault
     */
    static String contentExpand(List<SearchContentExpansion> expansions, int pageSize) {
        Set<String> expand = new LinkedHashSet<>();
        for (SearchContentExpansion expansion : expansions) {
            expand.add(switch (expansion) {
                case SEARCH_CONTENT_EXPANSION_SPACE -> "space";
                case SEARCH_CONTENT_EXPANSION_VERSION -> "version";
                case SEARCH_CONTENT_EXPANSION_HISTORY -> "history";
                case SEARCH_CONTENT_EXPANSION_ANCESTORS -> "ancestors";
                case SEARCH_CONTENT_EXPANSION_CONTAINER -> "container";
                case SEARCH_CONTENT_EXPANSION_BODY_STORAGE -> "body.storage";
                case SEARCH_CONTENT_EXPANSION_BODY_ATLAS_DOC_FORMAT -> "body.atlas_doc_format";
                case SEARCH_CONTENT_EXPANSION_BODY_VIEW -> "body.view";
                case SEARCH_CONTENT_EXPANSION_BODY_EXPORT_VIEW -> "body.export_view";
                case SEARCH_CONTENT_EXPANSION_BODY_STYLED_VIEW -> "body.styled_view";
                case SEARCH_CONTENT_EXPANSION_LABELS -> "metadata.labels";
                case SEARCH_CONTENT_EXPANSION_UNSPECIFIED, UNRECOGNIZED ->
                        throw invalid("expand holds " + expansion + ", which is not an expansion");
            });
        }
        boolean rendered = expand.contains("body.export_view") || expand.contains("body.styled_view");
        if (rendered && pageSize > RENDERED_BODY_PAGE_LIMIT) {
            throw invalid("page_size must be at most " + RENDERED_BODY_PAGE_LIMIT
                    + " when expand holds BODY_EXPORT_VIEW or BODY_STYLED_VIEW, got " + pageSize);
        }
        return expand.isEmpty() ? null : String.join(",", expand);
    }

    /** A REST v1 content object of a search result. */
    CqlContent toContent(JsonNode node) {
        CqlContent.Builder content = CqlContent.newBuilder()
                .setId(scalar(node.path("id")))
                .setType(node.path("type").asString(""))
                .setStatus(ConfluenceMapper.wireEnum(ContentStatus.class, "CONTENT_STATUS_",
                        node.path("status").asString(""), ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(node.path("title").asString(""));
        JsonNode space = node.path("space");
        if (space.isObject()) {
            content.setSpaceKey(space.path("key").asString("")).setSpaceId(scalar(space.path("id")));
        } else {
            content.setSpaceKey(lastSegment(node.path("_expandable").path("space").asString(""),
                    "/space/"));
        }
        JsonNode version = node.path("version");
        if (version.isObject()) {
            Version.Builder v = Version.newBuilder()
                    .setNumber(version.path("number").asInt(0))
                    .setMessage(version.path("message").asString(""))
                    .setMinorEdit(version.path("minorEdit").asBoolean(false))
                    .setAuthorId(version.path("by").path("accountId").asString(""));
            Timestamp when = ConfluenceMapper.timestamp(version.path("when").asString(""));
            if (when != null) {
                v.setCreatedAt(when);
            }
            content.setVersion(v);
        }
        JsonNode history = node.path("history");
        if (history.isObject()) {
            content.setCreatedByAccountId(history.path("createdBy").path("accountId").asString(""));
            Timestamp created = ConfluenceMapper.timestamp(history.path("createdDate").asString(""));
            if (created != null) {
                content.setCreatedAt(created);
            }
        }
        for (JsonNode ancestor : node.path("ancestors")) {
            content.addAncestorIds(scalar(ancestor.path("id")));
        }
        JsonNode container = node.path("container");
        if (container.isObject()) {
            content.setContainerId(scalar(container.path("id")))
                    .setContainerType(container.path("type").asString(""))
                    .setContainerTitle(container.path("title").asString(""));
        }
        JsonNode body = node.path("body");
        if (body.isObject()) {
            content.setBody(toBody(body));
        }
        for (JsonNode label : node.path("metadata").path("labels").path("results")) {
            content.addLabels(mapper.toLabel(label));
        }
        JsonNode links = node.path("_links");
        content.setWebUrl(mapper.absolute(links.path("webui").asString("")))
                .setTinyUrl(mapper.absolute(links.path("tinyui").asString("")));
        return content.build();
    }

    /** The expanded body formats; a format with no slot fails the read. */
    private static Body toBody(JsonNode body) {
        Body.Builder out = Body.newBuilder();
        List<String> unknown = new ArrayList<>();
        body.properties().forEach(entry -> {
            JsonNode value = entry.getValue();
            if (entry.getKey().startsWith("_") || !value.isObject()) {
                return; // _expandable and _links are hypermedia, not a body
            }
            String text = value.path("value").asString("");
            switch (entry.getKey()) {
                case "storage" -> out.setStorage(bodyType(BodyFormat.BODY_FORMAT_STORAGE_XHTML, text));
                case "atlas_doc_format" -> out.setAtlasDocFormat(
                        bodyType(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT, text));
                case "view" -> out.setView(bodyType(BodyFormat.BODY_FORMAT_RENDERED_XHTML, text));
                case "export_view" -> out.setExportView(
                        bodyType(BodyFormat.BODY_FORMAT_EXPORT_XHTML, text));
                case "styled_view" -> out.setStyledView(
                        bodyType(BodyFormat.BODY_FORMAT_STYLED_XHTML, text));
                default -> unknown.add(entry.getKey());
            }
        });
        if (!unknown.isEmpty()) {
            throw Status.INTERNAL.withDescription("Confluence answered a search with a body under "
                    + String.join(", ", unknown) + ", a representation Body has no slot for; not "
                    + "answering without it").asRuntimeException();
        }
        return out.build();
    }

    private static BodyType bodyType(BodyFormat format, String value) {
        return BodyType.newBuilder().setFormat(format).setValue(value).build();
    }

    /** A REST v1 space of a search result. */
    private Space toSpace(JsonNode node) {
        Space.Builder space = Space.newBuilder()
                .setId(scalar(node.path("id")))
                .setKey(node.path("key").asString(""))
                .setName(node.path("name").asString(""))
                .setCurrentActiveAlias(node.path("alias").asString(""))
                .setType(ConfluenceMapper.wireEnum(SpaceType.class, "SPACE_TYPE_",
                        node.path("type").asString(""), SpaceType.SPACE_TYPE_UNSPECIFIED))
                .setStatus(ConfluenceMapper.wireEnum(SpaceStatus.class, "SPACE_STATUS_",
                        node.path("status").asString(""), SpaceStatus.SPACE_STATUS_UNSPECIFIED))
                .setWebUrl(mapper.absolute(node.path("_links").path("webui").asString("")));
        if (node.path("icon").isObject()) {
            space.setIcon(SpaceIcon.newBuilder().setPath(node.path("icon").path("path").asString("")));
        }
        return space.build();
    }

    /** A REST v1 user of a search result. */
    User toUser(JsonNode node) {
        User.Builder user = mapper.toUser(node).toBuilder()
                .setKind(ConfluenceMapper.wireEnum(UserKind.class, "USER_KIND_",
                        node.path("type").asString(""), UserKind.USER_KIND_UNSPECIFIED))
                .setIsGuest(node.path("isGuest").asBoolean(false));
        JsonNode personalSpace = node.path("personalSpace");
        if (personalSpace.isObject() && !scalar(personalSpace.path("id")).isEmpty()) {
            user.setPersonalSpaceId(scalar(personalSpace.path("id")));
        }
        return user.build();
    }

    /** A JSON string or number as text; empty for anything else. */
    private static String scalar(JsonNode node) {
        return node.isString() || node.isNumber() ? node.asString() : "";
    }

    /** The part of {@code link} after the last {@code marker}; empty when absent. */
    private static String lastSegment(String link, String marker) {
        int at = link.lastIndexOf(marker);
        return at < 0 ? "" : link.substring(at + marker.length());
    }
}
