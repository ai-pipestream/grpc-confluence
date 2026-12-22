package ai.pipestream.mcp;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.confluence.v1.GetPageResponse;
import ai.pipestream.confluence.v1.CqlContent;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.SearchContentRequest;
import ai.pipestream.confluence.v1.SearchContentResponse;
import ai.pipestream.confluence.v1.SearchPage;
import ai.pipestream.confluence.v1.SearchResult;
import ai.pipestream.confluence.v1.SearchUsersRequest;
import ai.pipestream.confluence.v1.SearchUsersResponse;
import ai.pipestream.confluence.v1.User;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.StreamSpacesRequest;
import ai.pipestream.confluence.v1.StreamSpacesResponse;
import ai.pipestream.server.GrpcTransport;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import opennlp.tools.util.StringUtil;
import io.modelcontextprotocol.server.McpServerFeatures;

import static org.assertj.core.api.Assertions.assertThat;

class ConfluenceMcpToolsTest {

    private Server grpc;
    private McpHttpServer mcp;

    @AfterEach
    void stop() {
        if (mcp != null) {
            mcp.close();
        }
        if (grpc != null) {
            grpc.shutdownNow();
        }
    }

    @Test
    void providerIsRegisteredForTheCombinedServer() {
        assertThat(McpToolProviders.load())
                .filteredOn(provider -> provider instanceof ConfluenceMcpToolProvider)
                .singleElement()
                .satisfies(provider -> {
                    assertThat(provider.name()).isEqualTo("confluence");
                    assertThat(provider.targetEnvironmentVariable()).isEqualTo("CONFLUENCE_GRPC_TARGET");
                    assertThat(provider.defaultTarget()).isEqualTo("localhost:9095");
                });
    }

    @Test
    void confluenceToolsCallStreamingStubs() throws Exception {
        List<SearchContentRequest> searched = new CopyOnWriteArrayList<>();
        String name = InProcessServerBuilder.generateName();
        grpc = InProcessServerBuilder.forName(name)
                .directExecutor()
                .addService(new ConfluenceServiceGrpc.ConfluenceServiceImplBase() {
                    @Override
                    public void streamSpaces(StreamSpacesRequest request,
                            StreamObserver<StreamSpacesResponse> observer) {
                        observer.onNext(StreamSpacesResponse.newBuilder()
                                .setSpace(Space.newBuilder()
                                        .setId("100")
                                        .setKey("ENG")
                                        .setName("Engineering"))
                                .build());
                        observer.onCompleted();
                    }

                    /**
                     * Seven matches, paged as the service pages them: page_size per page
                     * (0 = 25), from the offset the cursor names, each page followed by its
                     * SearchPage, and the stream cut at max_results inside a page.
                     */
                    @Override
                    public void searchContent(SearchContentRequest request,
                            StreamObserver<SearchContentResponse> observer) {
                        searched.add(request);
                        int size = request.getPageSize() == 0 ? 25 : request.getPageSize();
                        int at = request.getCursor().isEmpty() ? 0 : Integer.parseInt(request.getCursor());
                        int sent = 0;
                        while (at < 7) {
                            int end = Math.min(7, at + size);
                            for (int i = at; i < end; i++) {
                                if (request.getMaxResults() > 0 && sent == request.getMaxResults()) {
                                    break;
                                }
                                observer.onNext(SearchContentResponse.newBuilder()
                                        .setResult(SearchResult.newBuilder().setTitle("Doc " + (i + 1))
                                                .setEntityType("content")
                                                .setContent(CqlContent.newBuilder()
                                                        .setId(String.valueOf(i + 1))
                                                        .setType("page").setSpaceKey("ENG")))
                                        .build());
                                sent++;
                            }
                            observer.onNext(SearchContentResponse.newBuilder()
                                    .setPage(SearchPage.newBuilder().setTotalSize(7)
                                            .setSize(end - at)
                                            .setPageCursor(at == 0 ? "" : String.valueOf(at))
                                            .setNextCursor(end < 7 ? String.valueOf(end) : ""))
                                    .build());
                            if (request.getMaxResults() > 0 && sent == request.getMaxResults()) {
                                break;
                            }
                            at = end;
                        }
                        observer.onCompleted();
                    }

                    @Override
                    public void searchUsers(SearchUsersRequest request,
                            StreamObserver<SearchUsersResponse> observer) {
                        observer.onNext(SearchUsersResponse.newBuilder()
                                .setResult(SearchResult.newBuilder().setUser(User.newBuilder()
                                        .setAccountId("acc-1").setDisplayName("Ada Lovelace")))
                                .build());
                        observer.onCompleted();
                    }

                    @Override
                    public void getPage(GetPageRequest request,
                            StreamObserver<GetPageResponse> observer) {
                        observer.onNext(GetPageResponse.newBuilder()
                                .setPage(Page.newBuilder()
                                        .setId(request.getId())
                                        .setSpaceId("100")
                                        .setTitle("Design")
                                        .setWebUrl("https://example/wiki/pages/" + request.getId()))
                                .build());
                        observer.onCompleted();
                    }
                })
                .build()
                .start();
        var confluence = ConfluenceServiceGrpc.newBlockingStub(
                InProcessChannelBuilder.forName(name).directExecutor().build());
        List<McpServerFeatures.SyncToolSpecification> tools =
                new ArrayList<>();
        tools.addAll(ConfluenceMcpTools.of(confluence));
        Map<String, String> env = Map.of(GrpcTransport.ENV_SECURITY, "plaintext", McpHttpSettings.ENV_PORT, "0");
        mcp = McpHttpServer.start(McpHttpSettings.from(env, GrpcTransport.from(env)), "test-mcp", tools);

        HttpClientStreamableHttpTransport transport = HttpClientStreamableHttpTransport
                .builder("http://127.0.0.1:" + mcp.port())
                .endpoint(McpHttpServer.ENDPOINT)
                .build();
        try (McpSyncClient client = McpClient.sync(transport)
                .requestTimeout(Duration.ofSeconds(15))
                .build()) {
            client.initialize();
            assertThat(client.listTools().tools())
                    .extracting(McpSchema.Tool::name)
                    .contains("confluence_list_spaces", "confluence_get_page",
                            "confluence_list_attachments", "confluence_search",
                            "confluence_search_users");

            McpSchema.CallToolResult spaces = client.callTool(McpSchema.CallToolRequest.builder("confluence_list_spaces")
                    .arguments(Map.of("limit", 1))
                    .build());
            assertThat(spaces.isError()).isFalse();
            assertThat(spaces.content().get(0).toString()).contains("ENG");

            McpSchema.CallToolResult page = client.callTool(McpSchema.CallToolRequest.builder("confluence_get_page")
                    .arguments(Map.of("id", "200"))
                    .build());
            assertThat(page.isError()).isFalse();
            assertThat(page.content().get(0).toString()).contains("Design");

            // Page through all seven matches three at a time: every result once, none skipped.
            List<String> ids = new ArrayList<>();
            String cursor = "";
            for (int call = 0; call < 5; call++) {
                McpSchema.CallToolResult search = client.callTool(McpSchema.CallToolRequest
                        .builder("confluence_search")
                        .arguments(Map.of("cql", "type = page", "limit", 3, "cursor", cursor))
                        .build());
                assertThat(search.isError()).isFalse();
                String body = ((McpSchema.TextContent) search.content().get(0)).text();
                assertThat(body).contains("\"totalSize\":7");
                ids.addAll(quotedIds(body));
                cursor = quotedValue(body, "\"nextCursor\":\"");
                assertThat(cursor).isNotNull();
                if (cursor.isEmpty()) {
                    break;
                }
            }
            assertThat(ids).containsExactly("1", "2", "3", "4", "5", "6", "7");
            assertThat(searched).hasSize(3).allSatisfy(request -> {
                assertThat(request.getCql()).isEqualTo("type = page");
                assertThat(request.getPageSize()).isEqualTo(3);
            });
            assertThat(searched).extracting(SearchContentRequest::getCursor)
                    .containsExactly("", "3", "6");

            McpSchema.CallToolResult users = client.callTool(McpSchema.CallToolRequest
                    .builder("confluence_search_users")
                    .arguments(Map.of("cql", "type = user"))
                    .build());
            assertThat(users.isError()).isFalse();
            assertThat(users.content().get(0).toString()).contains("Ada Lovelace");
        }
    }

    /** The digits of every {@code "id":"<digits>"} member in {@code body}. */
    private static List<String> quotedIds(String body) {
        String key = "\"id\":\"";
        List<String> found = new ArrayList<>();
        int at = body.indexOf(key);
        while (at >= 0) {
            int start = at + key.length();
            int end = StringUtil.endOfAsciiDigits(body, start);
            if (end > start && end < body.length() && body.charAt(end) == '"') {
                found.add(body.substring(start, end));
            }
            at = body.indexOf(key, start);
        }
        return found;
    }

    /** The text after {@code prefix} up to the next quote, or {@code null} when {@code prefix} is absent. */
    private static String quotedValue(String body, String prefix) {
        int at = body.indexOf(prefix);
        if (at < 0) {
            return null;
        }
        int start = at + prefix.length();
        int end = body.indexOf('"', start);
        return end < 0 ? null : body.substring(start, end);
    }
}
