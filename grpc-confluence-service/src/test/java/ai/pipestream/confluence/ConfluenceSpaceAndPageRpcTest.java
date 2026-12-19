package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ContentIncludes;
import ai.pipestream.confluence.v1.GetBlogPostRequest;
import ai.pipestream.confluence.v1.GetBlogPostResponse;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.confluence.v1.GetPageResponse;
import ai.pipestream.confluence.v1.ListBlogPostsRequest;
import ai.pipestream.confluence.v1.ListBlogPostsResponse;
import ai.pipestream.confluence.v1.ListPagesRequest;
import ai.pipestream.confluence.v1.ListPagesResponse;
import ai.pipestream.confluence.v1.SortField;
import ai.pipestream.confluence.v1.SortOrder;
import ai.pipestream.confluence.v1.SpaceStatus;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.confluence.v1.StreamSpacesRequest;
import ai.pipestream.confluence.v1.StreamSpacesResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The space, page and blog post read rpcs end to end against the fake REST server. */
class ConfluenceSpaceAndPageRpcTest extends ConfluenceRpcTestBase {

    @Test
    void streamSpacesReturnsAllOrFilteredByKeys() {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"),
                        ConfluenceFixtures.spaceJson("101", "DOCS", "Documentation")));
        // The API applies the keys filter server-side; the fake mirrors that
        // with an exact-query stub.
        fake.stub("/wiki/api/v2/spaces?keys=ENG&limit=100",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));

        List<Space> all = streamedSpaces(StreamSpacesRequest.getDefaultInstance());
        assertThat(all).extracting(Space::getKey).containsExactlyInAnyOrder("ENG", "DOCS");
        all.forEach(space -> assertThat(VALIDATOR.validate(space).violations())
                .as("space %s validates", space.getKey()).isEmpty());

        List<Space> filtered = streamedSpaces(StreamSpacesRequest.newBuilder().addKeys("ENG").build());
        assertThat(filtered).extracting(Space::getKey).containsExactly("ENG");
        assertThat(fake.requestsTo("/wiki/api/v2/spaces").getLast().query()).contains("keys=ENG");
    }

    @Test
    void streamSpacesStreamsEachSpaceAndForwardsFilters() {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"),
                        ConfluenceFixtures.spaceJson("101", "DOCS", "Documentation")));

        List<StreamSpacesResponse> all = new ArrayList<>();
        stub.streamSpaces(StreamSpacesRequest.getDefaultInstance()).forEachRemaining(all::add);
        assertThat(all).extracting(r -> r.getSpace().getKey())
                .containsExactlyInAnyOrder("ENG", "DOCS");

        List<StreamSpacesResponse> capped = new ArrayList<>();
        stub.streamSpaces(StreamSpacesRequest.newBuilder()
                .setLimit(1)
                .addKeys("ENG")
                .setType(SpaceType.SPACE_TYPE_KNOWLEDGE_BASE)
                .setStatus(SpaceStatus.SPACE_STATUS_TRASHED)
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_NAME)
                        .setDescending(true))
                .build()).forEachRemaining(capped::add);
        assertThat(capped).hasSize(1);
        String query = fake.requestsTo("/wiki/api/v2/spaces").getLast().query();
        assertThat(query).contains("keys=ENG", "type=knowledge_base", "status=trashed",
                "sort=-name");
    }

    @Test
    void getPageReturnsBodyInStorageFormatByDefault() {
        fake.stub("/wiki/api/v2/pages/200",
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString()));

        GetPageResponse response = stub.getPage(GetPageRequest.newBuilder().setId("200").build());

        assertThat(response.getPage().getTitle()).isEqualTo("Design Doc");
        assertThat(response.getPage().getBody().getStorage().getValue())
                .isEqualTo("<p>Hello Design Doc</p>");
        assertThat(response.getPage().getBody().getStorage().getFormat())
                .isEqualTo(BodyFormat.BODY_FORMAT_STORAGE_XHTML);
        assertThat(VALIDATOR.validate(response.getPage()).violations()).isEmpty();
        assertThat(fake.requestsTo("/wiki/api/v2/pages/200").getLast().query())
                .contains("body-format=storage");
    }

    @Test
    void getPageMapsCollaboratorsAndWebResourcesWhenIncluded() {
        // Shapes as a live tenant returns them (ConfluenceLiveSmokeIT, 2026-11-08).
        String base = ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString());
        String page = "{\"collaborators\":[{\"accountId\":\"acc-1\"},"
                + "{\"accountId\":\"acc-2\"}],\"webResources\":{\"tags\":\"<script/>\","
                + "\"superbatch\":{\"tags\":\"<link/>\"}}," + base.substring(base.indexOf('{') + 1);
        fake.stub("/wiki/api/v2/pages/200", page);

        GetPageResponse response = stub.getPage(GetPageRequest.newBuilder().setId("200")
                .setInclude(ContentIncludes.newBuilder().setCollaborators(true)
                        .setWebResources(true))
                .build());

        assertThat(response.getPage().getCollaboratorAccountIdsList())
                .containsExactly("acc-1", "acc-2");
        assertThat(response.getPage().getWebResources().getTags()).isEqualTo("<script/>");
        assertThat(response.getPage().getWebResources().getSuperbatch().getTags())
                .isEqualTo("<link/>");
        assertThat(fake.requestsTo("/wiki/api/v2/pages/200").getLast().query())
                .contains("include-collaborators=true", "include-webresources=true");
    }

    @Test
    void getBlogPostReturnsTheWrappedPost() {
        fake.stub("/wiki/api/v2/blogposts/300",
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes", T1.toString()));

        GetBlogPostResponse response = stub.getBlogPost(
                GetBlogPostRequest.newBuilder().setId("300").build());

        assertThat(response.getBlogPost().getTitle()).isEqualTo("Release notes");
        assertThat(response.getBlogPost().getBody().getStorage().getValue())
                .isEqualTo("<p>Post Release notes</p>");
        assertThat(VALIDATOR.validate(response.getBlogPost()).violations()).isEmpty();
    }

    @Test
    void unknownPageIsNotFound() {
        assertThatThrownBy(() -> stub.getPage(GetPageRequest.newBuilder().setId("nope").build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }

    @Test
    void listPagesStreamsAcrossRestPagesWithoutBodies() {
        // No body-format requested: the API answers metadata-only entries.
        fake.stub("/wiki/api/v2/pages?limit=100&space-id=100",
                ConfluenceFixtures.pageListJson("cursor-2",
                        ConfluenceFixtures.pageJsonMetadataOnly("201", "100", "One", T1.toString()),
                        ConfluenceFixtures.pageJsonMetadataOnly("202", "100", "Two", T2.toString())));
        fake.stub("/wiki/api/v2/pages?cursor=cursor-2",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJsonMetadataOnly("203", "100", "Three",
                                T3.toString())));

        List<ListPagesResponse> pages = new ArrayList<>();
        stub.listPages(ListPagesRequest.newBuilder().setSpaceId("100").build())
                .forEachRemaining(pages::add);

        // The stream hid the REST pagination: three pages from two REST responses.
        assertThat(pages).hasSize(3);
        assertThat(pages).extracting(p -> p.getPage().getTitle())
                .containsExactly("One", "Two", "Three");
        // Metadata-only listing: no body-format requested, so bodies stay unset.
        assertThat(pages).allSatisfy(p -> assertThat(p.getPage().hasBody()).isFalse());
        assertThat(fake.requestsTo("/wiki/api/v2/pages").getFirst().query())
                .doesNotContain("body-format");
    }

    @Test
    void listBlogPostsStreamsWithBodiesWhenRequested() {
        fake.stub("/wiki/api/v2/blogposts",
                ConfluenceFixtures.blogPostListJson(null,
                        ConfluenceFixtures.blogPostJson("300", "100", "Release notes",
                                T1.toString())));

        List<ListBlogPostsResponse> posts = new ArrayList<>();
        stub.listBlogPosts(ListBlogPostsRequest.newBuilder()
                        .setSpaceId("100")
                        .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML)
                        .build())
                .forEachRemaining(posts::add);

        assertThat(posts).hasSize(1);
        assertThat(posts.get(0).getBlogPost().getBody().getStorage().getValue())
                .isEqualTo("<p>Post Release notes</p>");
        assertThat(fake.requestsTo("/wiki/api/v2/blogposts").getFirst().query())
                .contains("body-format=storage");
    }

    @Test
    void aRepeatedNextLinkIsInternalNotASpin() {
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.pageListJson("same",
                ConfluenceFixtures.pageJson("200", "100", "One", T2.toString())));
        fake.stub("/wiki/api/v2/pages?cursor=same", ConfluenceFixtures.pageListJson("same",
                ConfluenceFixtures.pageJson("201", "100", "Two", T2.toString())));

        assertThatThrownBy(() -> stub.listPages(ListPagesRequest.getDefaultInstance())
                .forEachRemaining(r -> { }))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL));
        assertThat(fake.requestsTo("/wiki/api/v2/pages")).hasSize(2);
    }

    @Test
    void streamsWaitForTheClientAndStopPagingWhenItCancels() throws Exception {
        String[] cursors = {null, "c1", "c2", "c3", "c4", "c5"};
        for (int i = 0; i < 5; i++) {
            fake.stub(i == 0 ? "/wiki/api/v2/pages" : "/wiki/api/v2/pages?cursor=" + cursors[i],
                    ConfluenceFixtures.pageListJson(i == 4 ? null : cursors[i + 1],
                            ConfluenceFixtures.pageJson("20" + i, "100", "P" + i, T2.toString())));
        }
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<ClientCallStreamObserver<ListPagesRequest>> call =
                new AtomicReference<>();
        ConfluenceServiceGrpc.newStub(channel).listPages(ListPagesRequest.getDefaultInstance(),
                new ClientResponseObserver<ListPagesRequest, ListPagesResponse>() {
                    @Override
                    public void beforeStart(
                            ClientCallStreamObserver<ListPagesRequest> requestStream) {
                        call.set(requestStream);
                        requestStream.disableAutoRequestWithInitial(1);
                    }

                    @Override
                    public void onNext(ListPagesResponse value) {
                        first.countDown();
                    }

                    @Override
                    public void onError(Throwable t) {
                        closed.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        closed.countDown();
                    }
                });
        assertThat(first.await(5, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(300);
        // One message was asked for: the server read at most the page it is holding back.
        assertThat(fake.requestsTo("/wiki/api/v2/pages")).hasSizeLessThanOrEqualTo(2);
        call.get().cancel("done", null);
        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(300);
        assertThat(fake.requestsTo("/wiki/api/v2/pages")).hasSizeLessThanOrEqualTo(2);
    }

    @Test
    void idsThatWouldRewriteTheRouteAreInvalidArguments() {
        assertInvalid(() -> stub.getPage(GetPageRequest.newBuilder()
                .setId("200/../../../../rest/api/user/current").build()));
        assertInvalid(() -> stub.getPage(GetPageRequest.newBuilder()
                .setId("200?get-draft=true").build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void streamSpacesForwardsEveryFilter() {
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));

        streamedSpaces(StreamSpacesRequest.newBuilder()
                .addKeys("ENG").addKeys("DOCS").addIds("100").addLabels("team")
                .setType(SpaceType.SPACE_TYPE_GLOBAL).setStatus(SpaceStatus.SPACE_STATUS_ARCHIVED)
                .setFavoritedBy("acc-1").setNotFavoritedBy("acc-2")
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_KEY))
                .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_PLAIN)
                .setIncludeIcon(true)
                .build());

        Map<String, String> expected = new HashMap<>(Map.of(
                "keys", "ENG,DOCS", "ids", "100", "labels", "team",
                "type", "global", "status", "archived", "favorited-by", "acc-1",
                "not-favorited-by", "acc-2", "sort", "key", "description-format", "plain"));
        expected.put("include-icon", "true");
        expected.put("limit", "100");
        assertThat(fake.lastTo("/wiki/api/v2/spaces").params())
                .containsExactlyInAnyOrderEntriesOf(expected);
    }

    @Test
    void streamSpacesRejectsASortTheRouteDoesNotOffer() {
        assertInvalid(() -> streamedSpaces(StreamSpacesRequest.newBuilder()
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_TITLE)).build()));
    }

    private List<Space> streamedSpaces(StreamSpacesRequest request) {
        List<Space> spaces = new ArrayList<>();
        stub.streamSpaces(request).forEachRemaining(response -> spaces.add(response.getSpace()));
        return spaces;
    }

    @Test
    void getSpaceByIdSendsIncludesAndMapsExpansions() {
        String space = ConfluenceFixtures.spaceJson("100", "ENG", "Engineering");
        fake.stub("/wiki/api/v2/spaces/100", "{\"labels\":{\"results\":[{\"id\":\"l1\","
                + "\"name\":\"team\",\"prefix\":\"global\"}]},"
                + "\"permissions\":{\"results\":[{\"id\":\"sp-1\",\"principal\":{\"type\":\"user\","
                + "\"id\":\"acc-9\"},\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}]},"
                + space.substring(space.indexOf('{') + 1));

        GetSpaceResponse response = stub.getSpace(GetSpaceRequest.newBuilder().setId("100")
                .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_VIEW)
                .setInclude(SpaceIncludes.newBuilder().setIcon(true).setOperations(true)
                        .setProperties(true).setPermissions(true).setRoleAssignments(true)
                        .setLabels(true))
                .build());

        assertThat(response.getSpace().getKey()).isEqualTo("ENG");
        assertThat(response.getSpace().getLabelsList()).extracting(l -> l.getName())
                .containsExactly("team");
        assertThat(response.getSpace().getPermissionsList()).singleElement().satisfies(p -> {
            assertThat(p.getPrincipal().getId()).isEqualTo("acc-9");
            assertThat(p.getOperation().getKey())
                    .isEqualTo(SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_READ);
        });
        assertThat(fake.lastTo("/wiki/api/v2/spaces/100").params()).containsExactlyInAnyOrderEntriesOf(
                Map.of("description-format", "view", "include-icon", "true",
                        "include-operations", "true", "include-properties", "true",
                        "include-permissions", "true", "include-role-assignments", "true",
                        "include-labels", "true"));
    }

    @Test
    void getSpaceByKeyResolvesTheIdFirst() {
        fake.stub("/wiki/api/v2/spaces?keys=ENG&limit=1", ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));

        GetSpaceResponse response = stub.getSpace(GetSpaceRequest.newBuilder().setKey("ENG").build());

        assertThat(response.getSpace().getId()).isEqualTo("100");
        assertThat(fake.lastTo("/wiki/api/v2/spaces/100").query()).isEmpty();
    }

    @Test
    void getSpaceByUnknownKeyIsNotFound() {
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.emptyListJson());
        assertThatThrownBy(() -> stub.getSpace(GetSpaceRequest.newBuilder().setKey("NOPE").build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }

    @Test
    void getPageForwardsVersionDraftStatusesAndEveryInclude() {
        String page = ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString());
        fake.stub("/wiki/api/v2/pages/200", "{\"labels\":{\"results\":[{\"id\":\"l1\","
                + "\"name\":\"design\",\"prefix\":\"global\"}]},\"likes\":{\"results\":"
                + "[{\"accountId\":\"acc-7\"}]},\"isFavoritedByCurrentUser\":true,"
                + "\"directChildren\":{\"results\":[{\"id\":\"w1\",\"type\":\"whiteboard\","
                + "\"title\":\"Board\",\"status\":\"current\"}]},"
                + page.substring(page.indexOf('{') + 1));

        GetPageResponse response = stub.getPage(GetPageRequest.newBuilder().setId("200")
                .setBodyFormat(BodyFormat.BODY_FORMAT_EXPORT_XHTML)
                .setVersion(3).setGetDraft(true)
                .addStatuses(ContentStatus.CONTENT_STATUS_CURRENT)
                .addStatuses(ContentStatus.CONTENT_STATUS_HISTORICAL)
                .setInclude(ContentIncludes.newBuilder().setLabels(true).setProperties(true)
                        .setOperations(true).setLikes(true).setVersions(true)
                        .setFavoritedByCurrentUser(true).setDirectChildren(true)
                        .setCollaborators(true).setWebResources(true))
                .build());

        Page result = response.getPage();
        assertThat(result.getLabelsList()).extracting(l -> l.getName()).containsExactly("design");
        assertThat(result.getLikesList()).extracting(l -> l.getAccountId()).containsExactly("acc-7");
        assertThat(result.getIsFavoritedByCurrentUser()).isTrue();
        assertThat(result.getDirectChildrenList()).extracting(c -> c.getType())
                .containsExactly("whiteboard");
        Map<String, String> expected = new HashMap<>(Map.of(
                "body-format", "export_view", "version", "3", "get-draft", "true",
                "status", "current,historical", "include-labels", "true",
                "include-properties", "true", "include-operations", "true",
                "include-likes", "true", "include-versions", "true"));
        expected.putAll(Map.of("include-favorited-by-current-user-status", "true",
                "include-direct-children", "true", "include-collaborators", "true",
                "include-webresources", "true"));
        assertThat(fake.lastTo("/wiki/api/v2/pages/200").params())
                .containsExactlyInAnyOrderEntriesOf(expected);
    }

    @Test
    void getPageRejectsAStatusTheRouteDoesNotAccept() {
        assertInvalid(() -> stub.getPage(GetPageRequest.newBuilder().setId("200")
                .addStatuses(ContentStatus.CONTENT_STATUS_ANY).build()));
        assertInvalid(() -> stub.getPage(GetPageRequest.newBuilder().setId("200")
                .setBodyFormat(BodyFormat.BODY_FORMAT_WIKI).build()));
    }

    @Test
    void getBlogPostForwardsVersionDraftStatusesAndOfferedIncludesOnly() {
        fake.stub("/wiki/api/v2/blogposts/300",
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes", T1.toString()));

        stub.getBlogPost(GetBlogPostRequest.newBuilder().setId("300")
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT)
                .setVersion(2).setGetDraft(true)
                .addStatuses(BlogPostContentStatus.BLOG_POST_CONTENT_STATUS_DRAFT)
                .setInclude(ContentIncludes.newBuilder().setLikes(true).setDirectChildren(true))
                .build());

        // include-direct-children is a page-only flag: ignored for blog posts.
        assertThat(fake.lastTo("/wiki/api/v2/blogposts/300").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("body-format", "atlas_doc_format",
                        "version", "2", "get-draft", "true", "status", "draft",
                        "include-likes", "true"));
    }

    @Test
    void listPagesForwardsEveryWorkspaceFilter() {
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString())));

        List<ListPagesResponse> pages = new ArrayList<>();
        stub.listPages(ListPagesRequest.newBuilder()
                .addSpaceIds("100").addSpaceIds("101").addIds("200").addIds("201")
                .addStatuses(ContentStatus.CONTENT_STATUS_CURRENT)
                .addStatuses(ContentStatus.CONTENT_STATUS_ARCHIVED)
                .setTitle("Design Doc").setSubtype(PageSubtype.PAGE_SUBTYPE_LIVE)
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_CREATED_DATE)
                        .setDescending(true))
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT)
                .build()).forEachRemaining(pages::add);

        assertThat(pages).extracting(p -> p.getPage().getId()).containsExactly("200");
        assertThat(fake.lastTo("/wiki/api/v2/pages").params()).containsExactlyInAnyOrderEntriesOf(
                Map.of("limit", "100", "space-id", "100,101", "id", "200,201",
                        "status", "current,archived", "title", "Design Doc", "subtype", "live",
                        "sort", "-created-date", "body-format", "atlas_doc_format"));
    }

    @Test
    void listPagesRootOnlyRoutesThroughTheSpace() {
        fake.stub("/wiki/api/v2/spaces/100/pages", ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJsonMetadataOnly("200", "100", "Home", T1.toString())));

        List<ListPagesResponse> pages = new ArrayList<>();
        stub.listPages(ListPagesRequest.newBuilder().setSpaceId("100").setRootOnly(true)
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_TITLE)).build())
                .forEachRemaining(pages::add);

        assertThat(pages).hasSize(1);
        assertThat(fake.lastTo("/wiki/api/v2/spaces/100/pages").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100",
                        "depth", "root", "sort", "title"));
        assertInvalid(() -> stub.listPages(ListPagesRequest.newBuilder().setRootOnly(true).build())
                .hasNext());
    }

    @Test
    void listPagesByLabelRoutesThroughTheLabel() {
        fake.stub("/wiki/api/v2/labels/l1/pages", ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJsonMetadataOnly("200", "100", "Home", T1.toString())));

        List<ListPagesResponse> pages = new ArrayList<>();
        stub.listPages(ListPagesRequest.newBuilder().setLabelId("l1").setSpaceId("100")
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_ID)).build())
                .forEachRemaining(pages::add);

        assertThat(pages).hasSize(1);
        assertThat(fake.lastTo("/wiki/api/v2/labels/l1/pages").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100",
                        "space-id", "100", "sort", "id"));
        // The label route has no title filter: rejected, not silently dropped.
        assertInvalid(() -> stub.listPages(ListPagesRequest.newBuilder().setLabelId("l1")
                .setTitle("x").build()).hasNext());
        // List routes only offer storage and atlas_doc_format bodies.
        assertInvalid(() -> stub.listPages(ListPagesRequest.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_RENDERED_XHTML).build()).hasNext());
    }

    @Test
    void listBlogPostsForwardsFiltersAndRoutesLabels() {
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.blogPostListJson(null,
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes", T1.toString())));
        fake.stub("/wiki/api/v2/labels/l1/blogposts", ConfluenceFixtures.blogPostListJson(null,
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes", T1.toString())));

        stub.listBlogPosts(ListBlogPostsRequest.newBuilder().addIds("300").addSpaceIds("100")
                .addStatuses(BlogPostContentStatus.BLOG_POST_CONTENT_STATUS_TRASHED)
                .setTitle("Release notes")
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_MODIFIED_DATE))
                .build()).forEachRemaining(r -> { });
        assertThat(fake.lastTo("/wiki/api/v2/blogposts").params()).containsExactlyInAnyOrderEntriesOf(
                Map.of("limit", "100", "id", "300", "space-id", "100",
                        "status", "trashed", "title", "Release notes", "sort", "modified-date"));

        List<ListBlogPostsResponse> labelled = new ArrayList<>();
        stub.listBlogPosts(ListBlogPostsRequest.newBuilder().setLabelId("l1").build())
                .forEachRemaining(labelled::add);
        assertThat(labelled).extracting(r -> r.getBlogPost().getId()).containsExactly("300");
        // Blog posts are not sortable by title.
        assertInvalid(() -> stub.listBlogPosts(ListBlogPostsRequest.newBuilder()
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_TITLE)).build())
                .hasNext());
    }
}
