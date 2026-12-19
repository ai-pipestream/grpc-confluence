package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.CqlContent;
import ai.pipestream.confluence.v1.CqlContext;
import ai.pipestream.confluence.v1.SearchContentExpansion;
import ai.pipestream.confluence.v1.SearchContentRequest;
import ai.pipestream.confluence.v1.SearchContentResponse;
import ai.pipestream.confluence.v1.SearchExcerpt;
import ai.pipestream.confluence.v1.SearchPage;
import ai.pipestream.confluence.v1.SearchResult;
import ai.pipestream.confluence.v1.SearchUserExpansion;
import ai.pipestream.confluence.v1.SearchUsersRequest;
import ai.pipestream.confluence.v1.SearchUsersResponse;
import ai.pipestream.confluence.v1.SitePermissionTypeFilter;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.confluence.v1.UserKind;
import com.google.rpc.RetryInfo;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.StatusProto;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code SearchContent} and {@code SearchUsers} end to end against the fake
 * REST server: the query each request sends, the walk over the {@code next}
 * links, the typed results and pages, request validation, and the mapping of
 * Confluence's refusals.
 */
class ConfluenceSearchRpcTest {

    private static final String SEARCH = "/wiki/rest/api/search";
    private static final String USER_SEARCH = "/wiki/rest/api/search/user";

    private FakeConfluenceServer fake;
    private Server server;
    private ManagedChannel channel;
    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai")
                .apiToken("token-123")
                .build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(config, client)
                        .build())
                .build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        stub = ConfluenceServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stopStack() {
        channel.shutdownNow();
        server.shutdownNow();
        fake.close();
    }

    // ======================================================================
    // CONTENT SEARCH
    // ======================================================================

    @Test
    void contentSearchFollowsTheNextLinkAndMapsEveryResult() {
        fake.intercept(request -> {
            if (!request.path().equals(SEARCH)) {
                return null;
            }
            return switch (request.params().getOrDefault("cursor", "")) {
                case "" -> FakeConfluenceServer.Stub.json(page(
                        "/rest/api/search?next=true&cursor=C2&limit=2&cql=type%3Dpage", 2,
                        pageResult("101", "Design"), spaceResult()));
                case "C2" -> FakeConfluenceServer.Stub.json(page(null, 1, userResult("acc-1")));
                default -> new FakeConfluenceServer.Stub(500, "{}", Map.of());
            };
        });

        List<SearchContentResponse> stream = drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("type=page")
                .setPageSize(2)
                .setExcerpt(SearchExcerpt.SEARCH_EXCERPT_NONE)
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_SPACE)
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_VERSION)
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_BODY_STORAGE)
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_LABELS)
                .setIncludeArchivedSpaces(true)
                .setCqlContext(CqlContext.newBuilder().setSpaceKey("ENG")
                        .addContentStatuses(ContentStatus.CONTENT_STATUS_CURRENT))
                .build()));

        assertThat(stream).extracting(SearchContentResponse::getItemCase).containsExactly(
                SearchContentResponse.ItemCase.RESULT, SearchContentResponse.ItemCase.RESULT,
                SearchContentResponse.ItemCase.PAGE, SearchContentResponse.ItemCase.RESULT,
                SearchContentResponse.ItemCase.PAGE);

        List<FakeConfluenceServer.RecordedRequest> calls = fake.requestsTo(SEARCH);
        assertThat(calls).hasSize(2);
        Map<String, String> first = calls.get(0).params();
        assertThat(first).containsEntry("cql", "type=page").containsEntry("limit", "2")
                .containsEntry("excerpt", "none").containsEntry("includeArchivedSpaces", "true")
                .containsEntry("expand",
                        "content.space,content.version,content.body.storage,content.metadata.labels")
                .containsEntry("cqlcontext", "{\"spaceKey\":\"ENG\",\"contentStatuses\":[\"current\"]}")
                .doesNotContainKey("start").doesNotContainKey("cursor");
        // The next link is followed as sent, with the first call's parameters it left out.
        Map<String, String> second = calls.get(1).params();
        assertThat(second).containsEntry("cursor", "C2").containsEntry("next", "true")
                .containsEntry("excerpt", "none").containsEntry("includeArchivedSpaces", "true")
                .containsEntry("expand",
                        "content.space,content.version,content.body.storage,content.metadata.labels");

        CqlContent page = stream.get(0).getResult().getContent();
        assertThat(page.getId()).isEqualTo("101");
        assertThat(page.getType()).isEqualTo("page");
        assertThat(page.getStatus()).isEqualTo(ContentStatus.CONTENT_STATUS_CURRENT);
        assertThat(page.getSpaceKey()).isEqualTo("ENG");
        assertThat(page.getSpaceId()).isEqualTo("98306");
        assertThat(page.getVersion().getNumber()).isEqualTo(4);
        assertThat(page.getVersion().getAuthorId()).isEqualTo("acc-9");
        assertThat(page.getVersion().getMinorEdit()).isTrue();
        assertThat(page.getBody().getStorage().getValue()).isEqualTo("<p>Hi</p>");
        assertThat(page.getLabelsList()).extracting(l -> l.getName()).containsExactly("design");
        assertThat(page.getWebUrl()).isEqualTo(fake.baseUrl() + "/spaces/ENG/pages/101/Design");
        SearchResult result = stream.get(0).getResult();
        assertThat(result.getTitle()).isEqualTo("Design");
        assertThat(result.getEntityType()).isEqualTo("content");
        assertThat(result.getResultGlobalContainer().getTitle()).isEqualTo("Engineering");
        assertThat(result.getBreadcrumbsList()).extracting(b -> b.getLabel()).containsExactly("ENG");
        assertThat(result.getLastModified().getSeconds()).isEqualTo(1733480100L);
        assertThat(result.getScore()).isEqualTo(1.5);

        SearchResult space = stream.get(1).getResult();
        assertThat(space.getSpace().getKey()).isEqualTo("ENG");
        assertThat(space.getSpace().getId()).isEqualTo("98306");
        assertThat(space.getSpace().getType()).isEqualTo(SpaceType.SPACE_TYPE_GLOBAL);
        assertThat(space.hasScore()).isFalse();

        SearchPage firstPage = stream.get(2).getPage();
        assertThat(firstPage.getSize()).isEqualTo(2);
        assertThat(firstPage.getTotalSize()).isEqualTo(2);
        assertThat(firstPage.getCqlQuery()).isEqualTo("type=page");
        assertThat(firstPage.getSearchDuration()).isEqualTo(12);
        assertThat(firstPage.getArchivedResultCount()).isEqualTo(0);
        assertThat(firstPage.getNextCursor()).isEqualTo("C2");
        assertThat(firstPage.getPageCursor()).isEmpty();
        assertThat(stream.get(3).getResult().getUser().getAccountId()).isEqualTo("acc-1");
        SearchPage lastPage = stream.get(4).getPage();
        assertThat(lastPage.getNextCursor()).isEmpty();
        assertThat(lastPage.getPageCursor()).isEqualTo("C2");
    }

    @Test
    void contentSearchResumesFromACursorAndStopsAtMaxResults() {
        fake.stub(SEARCH, page("/rest/api/search?cursor=C3&cql=type%3Dpage", 3,
                pageResult("201", "A"), pageResult("202", "B"), pageResult("203", "C")));

        List<SearchContentResponse> stream = drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("type=page").setCursor("C2").setMaxResults(2).build()));

        assertThat(fake.requestsTo(SEARCH)).singleElement()
                .satisfies(call -> assertThat(call.params()).containsEntry("cursor", "C2")
                        .doesNotContainKey("limit").doesNotContainKey("next"));
        assertThat(stream).hasSize(3);
        assertThat(stream.get(0).getResult().getContent().getId()).isEqualTo("201");
        assertThat(stream.get(1).getResult().getContent().getId()).isEqualTo("202");
        // The page cut short names the cursor it was read with, so a caller can read it again.
        assertThat(stream.get(2).getPage().getPageCursor()).isEqualTo("C2");
        assertThat(stream.get(2).getPage().getNextCursor()).isEqualTo("C3");
    }

    @Test
    void contentSearchValidatesTheRequestBeforeAnyCall() {
        assertInvalid(SearchContentRequest.newBuilder().setCql("  ").build(), "cql is required");
        assertInvalid(SearchContentRequest.newBuilder().setCql("type=page").setPageSize(-1).build(),
                "page_size");
        assertInvalid(SearchContentRequest.newBuilder().setCql("type=page").setMaxResults(-5).build(),
                "max_results");
        assertInvalid(SearchContentRequest.newBuilder().setCql("type=page").setPageSize(26)
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_BODY_EXPORT_VIEW).build(),
                "page_size must be at most 25");
        assertInvalid(SearchContentRequest.newBuilder().setCql("type=page")
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_UNSPECIFIED).build(),
                "expand");
        assertInvalid(SearchContentRequest.newBuilder().setCql("type=page")
                .setCqlContext(CqlContext.newBuilder()
                        .addContentStatuses(ContentStatus.CONTENT_STATUS_ANY)).build(),
                "cql_context.content_statuses");
        assertInvalid(SearchContentRequest.newBuilder().setCql("type=page")
                .setCqlContext(CqlContext.getDefaultInstance()).build(), "cql_context");
        assertThat(fake.requests()).isEmpty();

        // 25 is the documented ceiling with a rendered body, and is accepted.
        fake.stub(SEARCH, page(null, 0));
        assertThat(drain(stub.searchContent(SearchContentRequest.newBuilder().setCql("type=page")
                .setPageSize(25)
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_BODY_STYLED_VIEW)
                .build()))).singleElement().satisfies(r -> assertThat(r.hasPage()).isTrue());
    }

    @Test
    void aQueryConfluenceCannotParseIsInvalidArgumentWithItsMessage() {
        fake.stub(SEARCH, new FakeConfluenceServer.Stub(400, "{\"statusCode\":400,\"message\":"
                + "\"com.atlassian.confluence.api.service.exceptions.BadRequestException: "
                + "Could not parse cql : type = = page\"}", Map.of()));

        assertThatThrownBy(() -> drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("type = = page").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                    assertThat(e.getStatus().getDescription()).startsWith("cql: ")
                            .contains("Could not parse cql : type = = page");
                });
    }

    @Test
    void refusedCredentialsArePermissionDenied() {
        fake.stub(SEARCH, new FakeConfluenceServer.Stub(403,
                "{\"statusCode\":403,\"message\":\"caller cannot access Confluence\"}", Map.of()));
        assertThatThrownBy(() -> drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("type=page").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
                    assertThat(e.getStatus().getDescription()).contains("caller cannot access");
                });

        fake.stub(USER_SEARCH, new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
        assertThatThrownBy(() -> drain(stub.searchUsers(SearchUsersRequest.newBuilder()
                .setCql("type=user").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
    }

    @Test
    void aThrottledPageIsRetriedAndAPersistentOneIsResourceExhaustedWithRetryInfo() {
        // A 429 that passes is waited out and the same page read again: nothing is skipped.
        fake.stubOnce(SEARCH, new FakeConfluenceServer.Stub(429, "{}", Map.of("Retry-After", "0")));
        fake.stub(SEARCH, page(null, 1, pageResult("301", "Only")));
        List<SearchContentResponse> stream = drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("type=page").build()));
        assertThat(stream).hasSize(2);
        assertThat(stream.get(0).getResult().getContent().getId()).isEqualTo("301");
        assertThat(fake.requestsTo(SEARCH)).hasSize(2);

        fake.stub(USER_SEARCH, new FakeConfluenceServer.Stub(429, "{}", Map.of("Retry-After", "0")));
        assertThatThrownBy(() -> drain(stub.searchUsers(SearchUsersRequest.newBuilder()
                .setCql("type=user").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
                    assertThat(StatusProto.fromThrowable(e).getDetailsList())
                            .anySatisfy(detail -> assertThat(detail.is(RetryInfo.class)).isTrue());
                });
    }

    @Test
    void aFailureOnALaterPageFailsTheStreamAfterTheEarlierPages() {
        fake.intercept(request -> request.params().containsKey("cursor")
                ? new FakeConfluenceServer.Stub(503, "{\"message\":\"busy\"}", Map.of())
                : request.path().equals(SEARCH)
                        ? FakeConfluenceServer.Stub.json(page("/rest/api/search?cursor=C2&cql=x", 2,
                                pageResult("401", "One")))
                        : null);
        Iterator<SearchContentResponse> stream = stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("x").build());
        assertThat(stream.next().getResult().getContent().getId()).isEqualTo("401");
        assertThat(stream.next().getPage().getNextCursor()).isEqualTo("C2");
        assertThatThrownBy(stream::hasNext).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL));
    }

    @Test
    void aSearchAnswerWithoutResultsIsNotReadAsAnEmptyPage() {
        fake.stub(SEARCH, "{\"size\":0}");
        assertThatThrownBy(() -> drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("x").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL);
                    assertThat(e.getStatus().getDescription()).contains("no results array");
                });
    }

    @Test
    void aSearchAnswerMissingARequiredPageMemberIsInternalNamingIt() {
        fake.stub(SEARCH, page(null, 1, pageResult("501", "One")).replace("\"totalSize\":1,", ""));
        assertThatThrownBy(() -> drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("x").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL);
                    assertThat(e.getStatus().getDescription()).contains("which has no totalSize");
                });

        fake.stub(USER_SEARCH, page(null, 1, userResult("acc-1")).replace("\"cqlQuery\":\"type=page\",", ""));
        assertThatThrownBy(() -> drain(stub.searchUsers(SearchUsersRequest.newBuilder()
                .setCql("type=user").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL);
                    assertThat(e.getStatus().getDescription()).contains("which has no cqlQuery");
                });
    }

    @Test
    void aSearchAnswerWithAnIntegerTooLargeForItsFieldIsInternalNamingIt() {
        fake.stub(SEARCH, page(null, 1, pageResult("501", "One")).replace("\"totalSize\":1,",
                "\"totalSize\":2147483648,"));
        assertThatThrownBy(() -> drain(stub.searchContent(SearchContentRequest.newBuilder()
                .setCql("x").build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL);
                    assertThat(e.getStatus().getDescription())
                            .contains("whose totalSize 2147483648 does not fit in an int");
                });
    }

    // ======================================================================
    // USER SEARCH
    // ======================================================================

    @Test
    void userSearchFollowsTheNextLinkAndMapsTheV1User() {
        fake.intercept(request -> {
            if (!request.path().equals(USER_SEARCH)) {
                return null;
            }
            return "1".equals(request.params().get("start"))
                    ? FakeConfluenceServer.Stub.json(page(null, 2, userResult("acc-2")))
                    : FakeConfluenceServer.Stub.json(page(
                            "/rest/api/search/user?cql=type%3Duser&start=1&limit=1", 2,
                            userResult("acc-1")));
        });

        List<SearchUsersResponse> stream = drain(stub.searchUsers(SearchUsersRequest.newBuilder()
                .setCql("type=user").setPageSize(1)
                .addExpand(SearchUserExpansion.SEARCH_USER_EXPANSION_PERSONAL_SPACE)
                .addExpand(SearchUserExpansion.SEARCH_USER_EXPANSION_OPERATIONS)
                .setSitePermissionTypeFilter(SitePermissionTypeFilter.SITE_PERMISSION_TYPE_FILTER_ALL)
                .build()));

        assertThat(stream).extracting(SearchUsersResponse::getItemCase).containsExactly(
                SearchUsersResponse.ItemCase.RESULT, SearchUsersResponse.ItemCase.PAGE,
                SearchUsersResponse.ItemCase.RESULT, SearchUsersResponse.ItemCase.PAGE);
        Map<String, String> first = fake.requestsTo(USER_SEARCH).get(0).params();
        assertThat(first).containsEntry("cql", "type=user").containsEntry("limit", "1")
                .containsEntry("expand", "personalSpace,operations")
                .containsEntry("sitePermissionTypeFilter", "all").doesNotContainKey("start");
        Map<String, String> second = fake.requestsTo(USER_SEARCH).get(1).params();
        assertThat(second).containsEntry("start", "1")
                .containsEntry("expand", "personalSpace,operations")
                .containsEntry("sitePermissionTypeFilter", "all");

        var user = stream.get(0).getResult().getUser();
        assertThat(user.getAccountId()).isEqualTo("acc-1");
        assertThat(user.getKind()).isEqualTo(UserKind.USER_KIND_KNOWN);
        assertThat(user.getIsGuest()).isTrue();
        assertThat(user.getDisplayName()).isEqualTo("Ada acc-1");
        assertThat(user.getPersonalSpaceId()).isEqualTo("7777");
        assertThat(user.getOperationsList()).extracting(o -> o.getOperation()).containsExactly("use");
        // The user search's next link pages by start: there is no cursor to hand out.
        assertThat(stream.get(1).getPage().getNextCursor()).isEmpty();
        assertThat(stream.get(2).getResult().getUser().getAccountId()).isEqualTo("acc-2");
    }

    @Test
    void userSearchValidatesTheRequestBeforeAnyCall() {
        assertInvalidUsers(SearchUsersRequest.getDefaultInstance(), "cql is required");
        assertInvalidUsers(SearchUsersRequest.newBuilder().setCql("type=user").setPageSize(-1).build(),
                "page_size");
        assertInvalidUsers(SearchUsersRequest.newBuilder().setCql("type=user").setMaxResults(-1)
                .build(), "max_results");
        assertInvalidUsers(SearchUsersRequest.newBuilder().setCql("type=user")
                .addExpand(SearchUserExpansion.SEARCH_USER_EXPANSION_UNSPECIFIED).build(), "expand");
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private void assertInvalid(SearchContentRequest request, String field) {
        assertThatThrownBy(() -> drain(stub.searchContent(request)))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                    assertThat(e.getStatus().getDescription()).contains(field);
                });
    }

    private void assertInvalidUsers(SearchUsersRequest request, String field) {
        assertThatThrownBy(() -> drain(stub.searchUsers(request)))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                    assertThat(e.getStatus().getDescription()).contains(field);
                });
    }

    private static <T> List<T> drain(Iterator<T> stream) {
        List<T> out = new ArrayList<>();
        stream.forEachRemaining(out::add);
        return out;
    }

    /** One search answer: its results, total and next link (null on the last page). */
    static String page(String next, int total, String... results) {
        return "{\"results\":[" + String.join(",", results) + "],\"start\":0,\"limit\":25,"
                + "\"size\":" + results.length + ",\"totalSize\":" + total
                + ",\"cqlQuery\":\"type=page\",\"searchDuration\":12,\"archivedResultCount\":0,"
                + "\"_links\":{\"base\":\"https://x/wiki\",\"context\":\"/wiki\""
                + (next == null ? "" : ",\"next\":\"" + next + "\"") + "}}";
    }

    private static String pageResult(String id, String title) {
        return "{\"content\":{\"id\":\"" + id + "\",\"type\":\"page\",\"status\":\"current\","
                + "\"title\":\"" + title + "\",\"space\":{\"id\":98306,\"key\":\"ENG\","
                + "\"name\":\"Engineering\",\"type\":\"global\",\"status\":\"current\"},"
                + "\"version\":{\"number\":4,\"when\":\"2024-12-06T10:15:00.000Z\","
                + "\"minorEdit\":true,\"message\":\"\",\"by\":{\"type\":\"known\","
                + "\"accountId\":\"acc-9\"}},"
                + "\"body\":{\"storage\":{\"value\":\"<p>Hi</p>\",\"representation\":\"storage\"},"
                + "\"_expandable\":{\"view\":\"\"}},"
                + "\"metadata\":{\"labels\":{\"results\":[{\"prefix\":\"global\",\"name\":\"design\","
                + "\"id\":\"55\",\"label\":\"design\"}],\"size\":1}},"
                + "\"_links\":{\"webui\":\"/spaces/ENG/pages/" + id + "/" + title + "\","
                + "\"tinyui\":\"/x/AbC\"}},"
                + "\"title\":\"" + title + "\",\"excerpt\":\"\",\"url\":\"/spaces/ENG/pages/" + id + "\","
                + "\"resultGlobalContainer\":{\"title\":\"Engineering\",\"displayUrl\":\"/spaces/ENG\"},"
                + "\"breadcrumbs\":[{\"label\":\"ENG\",\"url\":\"/spaces/ENG\",\"separator\":\"/\"}],"
                + "\"entityType\":\"content\",\"iconCssClass\":\"aui-icon content-type-page\","
                + "\"lastModified\":\"2024-12-06T10:15:00.000Z\",\"friendlyLastModified\":\"Dec 06\","
                + "\"score\":1.5}";
    }

    private static String spaceResult() {
        return "{\"space\":{\"id\":98306,\"key\":\"ENG\",\"name\":\"Engineering\","
                + "\"icon\":{\"path\":\"/images/logo/default-space-logo.svg\",\"width\":48,"
                + "\"height\":48,\"isDefault\":false},\"type\":\"global\",\"status\":\"current\","
                + "\"_links\":{\"webui\":\"/spaces/ENG\"},\"_expandable\":{}},"
                + "\"title\":\"Engineering\",\"excerpt\":\"\",\"url\":\"/spaces/ENG\","
                + "\"breadcrumbs\":[],\"entityType\":\"space\",\"iconCssClass\":\"aui-icon space\","
                + "\"lastModified\":\"2024-12-01T00:00:00.000Z\"}";
    }

    private static String userResult(String accountId) {
        return "{\"user\":{\"type\":\"known\",\"accountId\":\"" + accountId + "\","
                + "\"accountType\":\"atlassian\",\"email\":\"\",\"publicName\":\"Ada\","
                + "\"displayName\":\"Ada " + accountId + "\",\"isExternalCollaborator\":false,"
                + "\"isGuest\":true,\"personalSpace\":{\"id\":7777,\"key\":\"~ada\"},"
                + "\"operations\":[{\"operation\":\"use\",\"targetType\":\"application\"}]},"
                + "\"title\":\"Ada\",\"excerpt\":\"\",\"url\":\"/people/" + accountId + "\","
                + "\"breadcrumbs\":[],\"entityType\":\"user\",\"iconCssClass\":\"aui-icon user\","
                + "\"lastModified\":\"2024-12-01T00:00:00.000Z\"}";
    }
}
