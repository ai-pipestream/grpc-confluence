package ai.pipestream.mcp;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.GetAttachmentRequest;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.confluence.v1.ListAttachmentsRequest;
import ai.pipestream.confluence.v1.ListAttachmentsResponse;
import ai.pipestream.confluence.v1.ProbeConnectionRequest;
import ai.pipestream.confluence.v1.SearchContentRequest;
import ai.pipestream.confluence.v1.SearchContentResponse;
import ai.pipestream.confluence.v1.SearchPage;
import ai.pipestream.confluence.v1.SearchResult;
import ai.pipestream.confluence.v1.SearchUsersRequest;
import ai.pipestream.confluence.v1.SearchUsersResponse;
import ai.pipestream.confluence.v1.StreamSpacesRequest;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.SyncResponse;
import io.grpc.Context;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import java.util.function.BiFunction;

/** MCP tools over {@code ConfluenceService}. */
public final class ConfluenceMcpTools {

    private ConfluenceMcpTools() {
    }

    /**
     * Confluence list/get/search/sync tools plus {@code connection_test}, which
     * probes a catalog (or inline) connection through
     * {@code ConfluenceService.ProbeConnection}.
     *
     * @param stub {@code ConfluenceService} stub
     * @return tool specs
     */
    public static List<McpServerFeatures.SyncToolSpecification> of(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub) {
        return List.of(spaces(stub), page(stub), attachments(stub), search(stub),
                searchUsers(stub), sync(stub), connectionTest(stub));
    }

    private static McpServerFeatures.SyncToolSpecification spaces(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub) {
        return tool("confluence_list_spaces", "List Confluence spaces the credentials can see",
                McpJson.objectSchema(Map.of(
                        "limit", McpJson.intProp("Max spaces; 0 = no cap"),
                        "connectionId", McpJson.stringProp("Catalog connection; empty = default")),
                        List.of()),
                (exchange, request) -> {
                    int limit = McpJson.argInt(request.arguments(), "limit", 0);
                    var stream = stub.streamSpaces(StreamSpacesRequest.newBuilder()
                            .setLimit(limit)
                            .setConnectionId(McpJson.argString(request.arguments(),
                                    "connectionId", ""))
                            .build());
                    List<Map<String, String>> spaces = new ArrayList<>();
                    stream.forEachRemaining(message -> spaces.add(Map.of(
                            "id", message.getSpace().getId(),
                            "key", message.getSpace().getKey(),
                            "name", message.getSpace().getName())));
                    return text(McpJson.write(Map.of("spaces", spaces, "count", spaces.size())));
                });
    }

    private static McpServerFeatures.SyncToolSpecification page(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub) {
        return tool("confluence_get_page", "Get one Confluence page by id",
                McpJson.objectSchema(Map.of("id", McpJson.stringProp("Page id")), List.of("id")),
                (exchange, request) -> {
                    String id = McpJson.argString(request.arguments(), "id", "");
                    var page = stub.getPage(GetPageRequest.newBuilder().setId(id).build()).getPage();
                    return text(McpJson.write(Map.of(
                            "id", page.getId(),
                            "title", page.getTitle(),
                            "spaceId", page.getSpaceId(),
                            "webUrl", page.getWebUrl())));
                });
    }

    private static McpServerFeatures.SyncToolSpecification attachments(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub) {
        return tool("confluence_list_attachments",
                "Stream attachments of a Confluence page (or fetch one by id)",
                McpJson.objectSchema(Map.of(
                        "pageId", McpJson.stringProp("Page id to list"),
                        "attachmentId", McpJson.stringProp("Optional single attachment id"),
                        "includeContent", McpJson.boolProp("Inline bytes for a single attachment")),
                        List.of()),
                (exchange, request) -> {
                    String attachmentId = McpJson.argString(request.arguments(), "attachmentId", "");
                    if (!attachmentId.isEmpty()) {
                        var attachment = stub.getAttachment(GetAttachmentRequest.newBuilder()
                                .setId(attachmentId)
                                .setIncludeContent(McpJson.argBool(request.arguments(),
                                        "includeContent", false))
                                .build()).getAttachment();
                        return text(McpJson.write(Map.of(
                                "id", attachment.getId(),
                                "title", attachment.getTitle(),
                                "fileSize", attachment.getFileSize(),
                                "mediaType", attachment.getMediaType(),
                                "hasContent", attachment.hasContent())));
                    }
                    String pageId = McpJson.argString(request.arguments(), "pageId", "");
                    List<Map<String, Object>> items = new ArrayList<>();
                    Iterator<ListAttachmentsResponse> stream = stub.listAttachments(
                            ListAttachmentsRequest.newBuilder().setPageId(pageId).build());
                    while (stream.hasNext() && items.size() < 200) {
                        var attachment = stream.next().getAttachment();
                        Map<String, Object> row = new LinkedHashMap<>();
                        row.put("id", attachment.getId());
                        row.put("title", attachment.getTitle());
                        row.put("fileSize", attachment.getFileSize());
                        items.add(row);
                    }
                    return text(McpJson.write(Map.of("attachments", items, "count", items.size())));
                });
    }

    private static McpServerFeatures.SyncToolSpecification search(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub) {
        return tool("confluence_search",
                "Search Confluence content with CQL (ConfluenceService.SearchContent); "
                        + "returns one page of results and the cursor of the next page",
                McpJson.objectSchema(Map.of(
                        "cql", McpJson.stringProp("CQL query, e.g. type = page and text ~ \"release\""),
                        "limit", McpJson.intProp("Results per page; 0 = the API default (25)"),
                        "cursor", McpJson.stringProp("nextCursor of an earlier call; empty = first page"),
                        "connectionId", McpJson.stringProp("Catalog connection; empty = default")),
                        List.of("cql")),
                (exchange, request) -> {
                    Map<String, Object> args = request.arguments();
                    List<Map<String, Object>> results = new ArrayList<>();
                    SearchPage[] page = new SearchPage[1];
                    // One page per call: the stream is read up to the end of its first
                    // page and then cancelled, so nextCursor is the cursor right after
                    // the results returned and no result is skipped or repeated.
                    Context.CancellableContext call = Context.current().withCancellation();
                    try {
                        call.run(() -> {
                            Iterator<SearchContentResponse> stream = stub.searchContent(
                                    SearchContentRequest.newBuilder()
                                            .setCql(McpJson.argString(args, "cql", ""))
                                            .setPageSize(McpJson.argInt(args, "limit", 0))
                                            .setCursor(McpJson.argString(args, "cursor", ""))
                                            .setConnectionId(McpJson.argString(args, "connectionId", ""))
                                            .build());
                            while (page[0] == null && stream.hasNext()) {
                                SearchContentResponse message = stream.next();
                                if (message.hasResult()) {
                                    results.add(row(message.getResult()));
                                } else {
                                    page[0] = message.getPage();
                                }
                            }
                        });
                    } finally {
                        call.cancel(null);
                    }
                    SearchPage last = page[0] == null ? SearchPage.getDefaultInstance() : page[0];
                    return text(McpJson.write(Map.of("results", results, "count", results.size(),
                            "totalSize", last.getTotalSize(), "nextCursor", last.getNextCursor())));
                });
    }

    private static McpServerFeatures.SyncToolSpecification searchUsers(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub) {
        return tool("confluence_search_users",
                "Search Confluence users with CQL (ConfluenceService.SearchUsers)",
                McpJson.objectSchema(Map.of(
                        "cql", McpJson.stringProp("CQL user query, e.g. user.fullname ~ \"ada\""),
                        "limit", McpJson.intProp("Max users; 0 = 25"),
                        "connectionId", McpJson.stringProp("Catalog connection; empty = default")),
                        List.of("cql")),
                (exchange, request) -> {
                    Map<String, Object> args = request.arguments();
                    int limit = McpJson.argInt(args, "limit", 0);
                    Iterator<SearchUsersResponse> stream = stub.searchUsers(SearchUsersRequest.newBuilder()
                            .setCql(McpJson.argString(args, "cql", ""))
                            .setMaxResults(limit == 0 ? 25 : limit)
                            .setConnectionId(McpJson.argString(args, "connectionId", ""))
                            .build());
                    List<Map<String, Object>> users = new ArrayList<>();
                    while (stream.hasNext()) {
                        SearchUsersResponse message = stream.next();
                        if (message.hasResult()) {
                            var user = message.getResult().getUser();
                            users.add(Map.of("accountId", user.getAccountId(),
                                    "displayName", user.getDisplayName(),
                                    "publicName", user.getPublicName()));
                        }
                    }
                    return text(McpJson.write(Map.of("users", users, "count", users.size())));
                });
    }

    /** The fields of one search result an MCP caller reads. */
    private static Map<String, Object> row(SearchResult result) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("entityType", result.getEntityType());
        row.put("title", result.getTitle());
        row.put("excerpt", result.getExcerpt());
        row.put("url", result.getUrl());
        if (result.hasContent()) {
            row.put("id", result.getContent().getId());
            row.put("type", result.getContent().getType());
            row.put("spaceKey", result.getContent().getSpaceKey());
            row.put("webUrl", result.getContent().getWebUrl());
        } else if (result.hasSpace()) {
            row.put("spaceKey", result.getSpace().getKey());
        } else if (result.hasUser()) {
            row.put("accountId", result.getUser().getAccountId());
        }
        return row;
    }

    private static McpServerFeatures.SyncToolSpecification sync(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub) {
        return tool("confluence_sync",
                "Run one streaming Confluence Sync pass (initial crawl or incremental)",
                McpJson.objectSchema(Map.of(
                        "sinceCursor", McpJson.stringProp("Empty = full crawl"),
                        "includeBodies", McpJson.boolProp("Include page bodies"),
                        "limit", McpJson.intProp("Max change events to return"),
                        "connectionId", McpJson.stringProp("Catalog connection; empty = default")),
                        List.of()),
                (exchange, request) -> {
                    String since = McpJson.argString(request.arguments(), "sinceCursor", "");
                    int limit = McpJson.argInt(request.arguments(), "limit", 50);
                    Iterator<SyncResponse> stream = stub.sync(SyncRequest.newBuilder()
                            .setSinceCursor(since)
                            .setIncludeBodies(McpJson.argBool(request.arguments(),
                                    "includeBodies", false))
                            .setConnectionId(McpJson.argString(request.arguments(),
                                    "connectionId", ""))
                            .build());
                    List<Map<String, String>> events = new ArrayList<>();
                    String resume = "";
                    int changes = 0;
                    int snapshots = 0;
                    while (stream.hasNext()) {
                        SyncResponse event = stream.next();
                        if (event.hasChange()) {
                            changes++;
                            if (events.size() < limit) {
                                events.add(Map.of(
                                        "changeId", event.getChange().getChangeId(),
                                        "kind", event.getChange().getEntity().getEntityCase().name(),
                                        "entityId", event.getChange().getEntity().getEntityId(),
                                        "operation", event.getChange().getOperation().name()));
                            }
                        } else if (event.hasSnapshot()) {
                            snapshots++;
                        } else if (event.getEventCase() == SyncResponse.EventCase.RESUME_CURSOR) {
                            resume = event.getResumeCursor();
                        }
                    }
                    return text(McpJson.write(Map.of(
                            "changes", changes,
                            "snapshots", snapshots,
                            "resumeCursor", resume,
                            "sample", events)));
                });
    }

    private static McpServerFeatures.SyncToolSpecification connectionTest(
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub confluence) {
        return tool("connection_test",
                "Probe a Confluence connection via ConfluenceService.ProbeConnection",
                McpJson.objectSchema(Map.of(
                        "connectionId", McpJson.stringProp("Catalog id"),
                        "baseUrl", McpJson.stringProp("Inline URL for an unsaved probe"),
                        "email", McpJson.stringProp("Inline email"),
                        "token", McpJson.stringProp("Inline token"),
                        "limit", McpJson.intProp("Max spaces to return as evidence")),
                        List.of()),
                (exchange, request) -> {
                    Map<String, Object> args = request.arguments();
                    var response = confluence.probeConnection(ProbeConnectionRequest.newBuilder()
                            .setConnectionId(McpJson.argString(args, "connectionId", ""))
                            .setBaseUrl(McpJson.argString(args, "baseUrl", ""))
                            .setEmail(McpJson.argString(args, "email", ""))
                            .setToken(McpJson.argString(args, "token", ""))
                            .setLimit(McpJson.argInt(args, "limit", 5))
                            .build());
                    return text(McpJson.write(Map.of(
                            "ok", response.getOk(),
                            "connectionId", response.getConnectionId(),
                            "spaceKeys", response.getSpaceKeysList(),
                            "errorMessage", response.getErrorMessage())));
                });
    }

    private static McpServerFeatures.SyncToolSpecification tool(String name, String description,
            Map<String, Object> schema,
            BiFunction<McpSyncServerExchange,
                    McpSchema.CallToolRequest, McpSchema.CallToolResult> handler) {
        return McpServerFeatures.SyncToolSpecification.builder()
                .tool(McpSchema.Tool.builder(name, schema).description(description).build())
                .callHandler(handler)
                .build();
    }

    private static McpSchema.CallToolResult text(String body) {
        return McpSchema.CallToolResult.builder()
                .content(List.of(McpSchema.TextContent.builder(body).build()))
                .build();
    }
}
