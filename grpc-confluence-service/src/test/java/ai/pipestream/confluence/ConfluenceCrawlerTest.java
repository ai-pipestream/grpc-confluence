package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ContentRestrictionState;
import ai.pipestream.confluence.v1.DatabaseFieldType;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.sync.v1.AclCompleteness;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end crawls against the fake: a full sweep into the in-memory sink,
 * the space allowlist, the incremental stop-at-cursor walk over
 * {@code sort=-modified-date}, the crawl worker limit, and a crawl that
 * every request of is throttled for a while.
 */
class ConfluenceCrawlerTest {

    private static final Instant T1 = Instant.parse("2024-03-01T00:00:00Z");
    private static final Instant T2 = Instant.parse("2024-03-02T00:00:00Z");
    private static final Instant T3 = Instant.parse("2024-03-03T00:00:00Z");
    /** When every pass of these tests begins. */
    private static final Instant PASS_START = Instant.parse("2024-03-10T12:00:00Z");
    /** The resume cursor of a pass that began at {@link #PASS_START}. */
    private static final Instant PASS_CURSOR = PASS_START.minus(ConfluenceCrawler.CURSOR_OVERLAP);

    private FakeConfluenceServer fake;
    private InMemoryChangeSink sink;

    @BeforeEach
    void startFake() throws Exception {
        fake = FakeConfluenceServer.start();
        sink = new InMemoryChangeSink();
    }

    @AfterEach
    void stopFake() {
        fake.close();
    }

    private ConfluenceCrawler crawler(ConfluenceConnectorConfig config) {
        return new ConfluenceCrawler(config,
                new ConfluenceClient(config.baseUrl(), config.email(), config.apiToken(),
                        Duration.ZERO),
                sink, InstantSource.fixed(PASS_START));
    }

    private ConfluenceConnectorConfig config(String... spaces) {
        return ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai")
                .apiToken("token-123")
                .spaces(spaces)
                .build();
    }

    /** Stubs one ENG space with one page, one blog post, and full sub-entities. */
    private void stubWorkspace() {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.spacePropertyJson("sp1", "custom-theme", "\"blue\"")));

        fake.stub("/wiki/api/v2/pages",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString())));
        fake.stub("/wiki/api/v2/pages/200/footer-comments",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.footerCommentJson("c1", "200")));
        fake.stub("/wiki/api/v2/pages/200/inline-comments",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.inlineCommentJson("c2", "200")));
        fake.stub("/wiki/api/v2/pages/200/attachments",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.attachmentJson("a1", "200")));
        fake.stub("/wiki/api/v2/pages/200/labels",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.labelJson("l1", "design")));
        fake.stub("/wiki/api/v2/pages/200/properties",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.propertyJson("p1", "editor", "\"v2\"")));

        fake.stub("/wiki/api/v2/blogposts",
                ConfluenceFixtures.blogPostListJson(null,
                        ConfluenceFixtures.blogPostJson("300", "100", "Release notes",
                                T1.toString())));
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub("/wiki/api/v2/blogposts/300/" + sub, ConfluenceFixtures.emptyListJson());
        }
    }

    @Test
    void fullCrawlEmitsEveryEntityAndOneSnapshotPerSpace() throws Exception {
        stubWorkspace();

        crawler(config()).crawl();

        List<ConfluenceChange> changes = sink.changes();
        assertThat(changes).allSatisfy(change -> {
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_CRAWL);
            assertThat(change.getOperation().name()).isEqualTo("CHANGE_OPERATION_UPSERT");
            assertThat(change.getChangeId()).isNotBlank();
            assertThat(change.getCursor()).isNotBlank();
        });
        assertThat(changes).extracting(c -> c.getEntity().getEntityCase())
                .containsExactlyInAnyOrder(
                        ConfluenceEntity.EntityCase.SPACE,
                        ConfluenceEntity.EntityCase.SPACE_PROPERTY,
                        ConfluenceEntity.EntityCase.PAGE,
                        ConfluenceEntity.EntityCase.COMMENT,
                        ConfluenceEntity.EntityCase.COMMENT,
                        ConfluenceEntity.EntityCase.ATTACHMENT,
                        ConfluenceEntity.EntityCase.LABEL,
                        ConfluenceEntity.EntityCase.CONTENT_PROPERTY,
                        ConfluenceEntity.EntityCase.BLOG_POST,
                        // The per-owner security marker of the page and the blog post.
                        ConfluenceEntity.EntityCase.RESTRICTION_STATE,
                        ConfluenceEntity.EntityCase.RESTRICTION_STATE,
                        // The owner chain of the page and the blog post, and the space's grants.
                        ConfluenceEntity.EntityCase.ACCESS_CHAIN,
                        ConfluenceEntity.EntityCase.ACCESS_CHAIN,
                        ConfluenceEntity.EntityCase.SPACE_ACCESS);
        // No security route is stubbed: 404 everywhere = not served = complete.
        assertThat(changes).filteredOn(c -> c.getEntity().hasSpace() || c.getEntity().hasPage()
                        || c.getEntity().hasBlogPost() || c.getEntity().hasRestrictionState())
                .allSatisfy(c -> assertThat(c.getEntity().getSecurityCompleteness())
                        .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE));
        assertThat(changes).filteredOn(c -> c.getEntity().hasComment())
                .allSatisfy(c -> assertThat(c.getEntity().getSecurityCompleteness())
                        .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED));

        ConfluenceEntity page = changes.stream()
                .map(ConfluenceChange::getEntity)
                .filter(e -> e.getEntityCase() == ConfluenceEntity.EntityCase.PAGE)
                .findFirst().orElseThrow();
        assertThat(page.getEntityId()).isEqualTo("200");
        assertThat(page.getPage().getBody().getStorage().getValue())
                .isEqualTo("<p>Hello Design Doc</p>");
        assertThat(page.getPage().getWebUrl())
                .isEqualTo(fake.baseUrl() + "/spaces/ENG/pages/200/Design+Doc");
        assertThat(page.getIngestedAt().getSeconds()).isGreaterThan(0);

        assertThat(sink.snapshots()).hasSize(1);
        ConfluenceSnapshot snapshot = sink.snapshots().get(0);
        assertThat(snapshot.getSpaceKey()).isEqualTo("ENG");
        assertThat(snapshot.getEntityCountsMap())
                .containsEntry("page", 1L)
                .containsEntry("blogpost", 1L)
                .containsEntry("comment", 2L)
                .containsEntry("attachment", 1L)
                .containsEntry("label", 1L)
                .containsEntry("content_property", 1L)
                .containsEntry("space_property", 1L);
        // The resume cursor is from before the pass listed anything, not the
        // newest modification it saw (the page at T2).
        assertThat(Instant.parse(snapshot.getCursor())).isEqualTo(PASS_CURSOR);
        assertThat(snapshot.hasCompletedAt()).isTrue();
    }

    @Test
    void fullCrawlEmitsSecurityTrimmingDataTreeContentAndDatabaseRows() throws Exception {
        stubWorkspace();
        // Space-level: permission assignments; role assignments are refused with a 403.
        fake.stub("/wiki/api/v2/spaces/100/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"sp-1\",\"principal\":{\"type\":\"group\",\"id\":\"g1\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}"));
        fake.stub("/wiki/api/v2/spaces/100/role-assignments", new FakeConfluenceServer.Stub(403,
                "{\"message\":\"role-based access is not enabled\"}", Map.of()));
        // Page-level restriction state and direct permissions.
        fake.stub("/wiki/api/v2/pages/200/restriction-state", "{\"state\":\"VIEW_RESTRICTED\"}");
        fake.stub("/wiki/api/v2/pages/200/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"operation\":\"read\",\"principal\":{\"principalType\":\"user\","
                        + "\"principalId\":\"abc\"}}",
                "{\"operation\":\"update\",\"principal\":{\"principalType\":\"group\","
                        + "\"principalId\":\"g1\"}}"));
        // The page's tree: a folder (holding a whiteboard and the page itself) and a database.
        fake.stub("/wiki/api/v2/pages/200/direct-children", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"f1\",\"type\":\"folder\",\"title\":\"Folder\",\"status\":\"current\"}",
                "{\"id\":\"d1\",\"type\":\"database\",\"title\":\"Tracker\",\"status\":\"current\"}"));
        fake.stub("/wiki/api/v2/folders/f1", "{\"id\":\"f1\",\"type\":\"folder\",\"title\":\"Folder\","
                + "\"spaceId\":\"100\",\"status\":\"current\"}");
        fake.stub("/wiki/api/v2/folders/f1/direct-children", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"w1\",\"type\":\"whiteboard\",\"title\":\"Board\",\"status\":\"current\"}",
                "{\"id\":\"200\",\"type\":\"page\",\"title\":\"Design Doc\",\"status\":\"current\"}",
                "{\"id\":\"e1\",\"type\":\"embed\",\"title\":\"Link\",\"status\":\"current\"}"));
        fake.stub("/wiki/api/v2/whiteboards/w1", "{\"id\":\"w1\",\"type\":\"whiteboard\","
                + "\"title\":\"Board\",\"spaceId\":\"100\",\"status\":\"current\"}");
        fake.stub("/wiki/api/v2/whiteboards/w1/restriction-state", "{\"state\":\"OPEN\"}");
        fake.stub("/wiki/api/v2/embeds/e1", "{\"id\":\"e1\",\"type\":\"embed\",\"title\":\"Link\","
                + "\"spaceId\":\"100\",\"status\":\"current\",\"embedUrl\":\"https://x\"}");
        fake.stub("/wiki/api/v2/databases/d1", "{\"id\":\"d1\",\"type\":\"database\","
                + "\"title\":\"Tracker\",\"spaceId\":\"100\",\"status\":\"current\"}");
        fake.stub("/wiki/api/v2/databases/d1/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"operation\":\"read\",\"principal\":{\"principalType\":\"group\","
                        + "\"principalId\":\"g2\"}}"));
        fake.stub("/wiki/api/v2/databases/d1/fields", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"fld1\",\"name\":\"Done\",\"type\":\"checkbox\"}"));
        fake.stub("/wiki/api/v2/databases/d1/entries", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"row1\",\"databaseId\":\"d1\",\"values\":{\"fld1\":{\"type\":\"checkbox\","
                        + "\"value\":true}}}"));
        // Page 200 sits in folder f1; root first, as the API lists ancestors.
        fake.stub("/wiki/api/v2/pages/200/ancestors", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"500\",\"type\":\"page\"}", "{\"id\":\"e9\",\"type\":\"embed\"}",
                "{\"id\":\"f1\",\"type\":\"folder\"}"));
        // Group g1 resolves with members; g2 is refused; user abc comes from users-bulk.
        fake.stub("/wiki/rest/api/group/by-id?id=g1", "{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"}");
        fake.stub("/wiki/rest/api/group/g1/membersByGroupId", "{\"results\":[{\"accountId\":\"m1\","
                + "\"accountType\":\"atlassian\",\"email\":\"m1@example.com\",\"displayName\":\"M\"},"
                + "{\"accountId\":\"m2\",\"accountType\":\"atlassian\",\"displayName\":\"N\"}]}");
        fake.stub("/wiki/rest/api/group/by-id?id=g2", new FakeConfluenceServer.Stub(403,
                "{\"message\":\"not allowed\"}", Map.of()));
        fake.stub("/wiki/rest/api/user?accountId=abc&expand=operations", "{\"accountId\":\"abc\","
                + "\"accountType\":\"atlassian\",\"email\":\"abc@example.com\",\"operations\":["
                + "{\"operation\":\"use\",\"targetType\":\"application\"}]}");
        fake.stub("/wiki/rest/api/user?accountId=m1&expand=operations", "{\"accountId\":\"m1\","
                + "\"accountType\":\"atlassian\",\"email\":\"m1@example.com\"}");
        fake.stub("/wiki/rest/api/user?accountId=m2&expand=operations", "{\"accountId\":\"m2\","
                + "\"accountType\":\"atlassian\"}");

        crawler(config()).crawl();

        Map<String, ConfluenceEntity> byId = new java.util.HashMap<>();
        for (ConfluenceChange change : sink.changes()) {
            assertThat(byId.put(change.getEntity().getEntityId(), change.getEntity()))
                    .as("entity_id %s is unique", change.getEntity().getEntityId()).isNull();
        }
        assertThat(byId.get("space:100/permission/sp-1").getSpacePermissionAssignment()
                .getPrincipal().getId()).isEqualTo("g1");
        assertThat(byId.get("page:200/restriction-state").getRestrictionState().getState())
                .isEqualTo(ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED);
        assertThat(byId).containsKeys("page:200/permission/read/user/abc",
                "page:200/permission/update/group/g1", "database:d1/permission/read/group/g2",
                "whiteboard:w1/restriction-state");
        assertThat(byId.get("f1").getEntityCase()).isEqualTo(ConfluenceEntity.EntityCase.FOLDER);
        assertThat(byId.get("w1").getWhiteboard().getTitle()).isEqualTo("Board");
        assertThat(byId.get("e1").getSmartLink().getEmbedUrl()).isEqualTo("https://x");
        assertThat(byId.get("d1").getDatabase().getTitle()).isEqualTo("Tracker");
        assertThat(byId.get("database:d1/field/fld1").getDatabaseFieldDefinition().getType())
                .isEqualTo(DatabaseFieldType.DATABASE_FIELD_TYPE_CHECKBOX);
        assertThat(byId.get("database:d1/entry/row1").getDatabaseEntry().getValuesMap()
                .get("fld1").getCheckbox()).isTrue();
        // The page reached again through the folder is not emitted twice.
        assertThat(sink.changes()).filteredOn(c -> c.getEntity().hasPage()).hasSize(1);
        // Comments carry the kind of the route they were read from.
        assertThat(byId.get("c1").getComment().getKind()).isEqualTo(CommentKind.COMMENT_KIND_FOOTER);
        assertThat(byId.get("c2").getComment().getKind()).isEqualTo(CommentKind.COMMENT_KIND_INLINE);
        // A 403 on a security route fails closed: the space is UNAVAILABLE, the crawl goes on.
        assertThat(byId.get("100").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE);
        assertThat(byId.get("200").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
        assertThat(byId.get("page:200/restriction-state").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
        assertThat(byId.get("e1").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED);
        // Smart Links have no permission routes; role assignments were refused yet the crawl finished.
        assertThat(fake.requestsTo("/wiki/api/v2/embeds/e1/permissions")).isEmpty();
        assertThat(fake.requestsTo("/wiki/api/v2/spaces/100/role-assignments")).hasSize(1);
        assertThat(sink.snapshots()).singleElement().satisfies(snapshot ->
                assertThat(snapshot.getEntityCountsMap())
                        .containsEntry("space_permission_assignment", 1L)
                        // page 200, blog post 300, folder f1, whiteboard w1, database d1
                        .containsEntry("restriction_state", 5L)
                        .containsEntry("content_permission", 3L)
                        .containsEntry("folder", 1L)
                        .containsEntry("whiteboard", 1L)
                        .containsEntry("smart_link", 1L)
                        .containsEntry("database", 1L)
                        .containsEntry("database_field", 1L)
                        .containsEntry("database_entry", 1L)
                        .doesNotContainKey("space_role_assignment"));
        // The owner chain: the item, then restrictable ancestors nearest first (the embed is skipped).
        assertThat(byId.get("space:100/access").getSpaceAccess().getPermissionsList()).singleElement()
                .satisfies(p -> assertThat(p.getPrincipal().getId()).isEqualTo("g1"));
        assertThat(byId.get("space:100/access").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE);
        assertThat(byId.get("page:200/access").getAccessChain().getSpaceId()).isEqualTo("100");
        assertThat(byId.get("page:200/access").getAccessChain().getOwnersList())
                .extracting(o -> o.getContent().getType() + ":" + o.getContent().getId())
                .containsExactly("CONTENT_TYPE_PAGE:200", "CONTENT_TYPE_FOLDER:f1", "CONTENT_TYPE_PAGE:500");
        assertThat(byId.get("page:200/access").getAccessChain().getOwners(0).getRestrictionState().getState())
                .isEqualTo(ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED);
        assertThat(byId.get("page:200/access").getAccessChain().getOwners(0).getPermissionsList())
                .extracting(p -> p.getPrincipal().getPrincipalId()).containsExactly("abc", "g1");
        // Each owner's security is read once per run, though f1 is in two chains and crawled itself.
        assertThat(fake.requestsTo("/wiki/api/v2/folders/f1/restriction-state")).hasSize(1);
        assertThat(byId.get("blogpost:300/access").getAccessChain().getOwnersList()).singleElement()
                .satisfies(o -> assertThat(o.getContent().getType()).isEqualTo(ContentType.CONTENT_TYPE_BLOG_POST));
        assertThat(fake.requestsTo("/wiki/api/v2/blogposts/300/ancestors")).isEmpty();
        assertThat(byId).containsKeys("whiteboard:w1/access", "folder:f1/access", "database:d1/access");
        // Every group a permission named, with its members; a refused group is UNAVAILABLE.
        assertThat(byId.get("g1").getGroup().getName()).isEqualTo("staff");
        assertThat(byId.get("g1").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
        assertThat(byId.get("group:g1/member/m1").getGroupMember().getUser().getEmail())
                .isEqualTo("m1@example.com");
        assertThat(byId.get("group:g1/member/m2").getGroupMember().getUser().getEmail()).isEmpty();
        assertThat(byId.get("g2").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE);
        assertThat(byId).doesNotContainKey("group:g2/member/m1");
        // Users: the members and the user a permission named directly, each with its operations.
        assertThat(byId.get("m1").getUser().getEmail()).isEqualTo("m1@example.com");
        assertThat(byId.get("m1").getUser().getOperationsList()).isEmpty();
        assertThat(byId.get("abc").getUser().getEmail()).isEqualTo("abc@example.com");
        assertThat(byId.get("abc").getUser().getOperationsList()).singleElement().satisfies(o -> {
            assertThat(o.getOperation()).isEqualTo("use");
            assertThat(o.getTargetType()).isEqualTo("application");
        });
        assertThat(fake.requestsTo("/wiki/rest/api/user")).extracting(r -> r.params().get("accountId"))
                .containsExactly("abc", "m1", "m2");
        assertThat(fake.requestsTo("/wiki/rest/api/user"))
                .allSatisfy(r -> assertThat(r.params()).containsEntry("expand", "operations"));
        sink.changes().forEach(change -> ConfluenceValidator.create().requireValid(change));
    }

    @Test
    void roleAssignmentsAreEmittedOnRoleBasedTenants() throws Exception {
        stubWorkspace();
        fake.stub("/wiki/api/v2/spaces/100/role-assignments", ConfluenceFixtures.listJson(null, "",
                "{\"principal\":{\"principalType\":\"ACCESS_CLASS\",\"principalId\":"
                        + "\"authenticated-users\"},\"roleId\":\"r1\"}"));

        crawler(config()).crawl();

        assertThat(sink.changes()).filteredOn(c -> c.getEntity().hasSpaceRoleAssignment())
                .singleElement().satisfies(c -> {
                    assertThat(c.getEntity().getEntityId())
                            .isEqualTo("space:100/role-assignment/r1/access_class/authenticated-users");
                    assertThat(c.getEntity().getSpaceRoleAssignment().getRoleId()).isEqualTo("r1");
                });
    }

    @Test
    void everyGroupOfTheDirectoryIsEmittedWithItsMembersWhetherOrNotAPermissionNamesIt()
            throws Exception {
        stubWorkspace();
        fake.stub("/wiki/api/v2/spaces/100/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"sp-1\",\"principal\":{\"type\":\"group\",\"id\":\"g1\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}"));
        fake.stub("/wiki/rest/api/group", "{\"results\":["
                + "{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"},"
                + "{\"type\":\"group\",\"name\":\"new-team\",\"id\":\"g9\"}],"
                + "\"start\":0,\"limit\":25,\"size\":2}");
        fake.stub("/wiki/rest/api/group/g1/membersByGroupId", "{\"results\":[]}");
        fake.stub("/wiki/rest/api/group/g9/membersByGroupId", "{\"results\":[{\"accountId\":"
                + "\"m9\",\"accountType\":\"atlassian\",\"displayName\":\"N\"}]}");

        crawler(config()).crawl();

        Map<String, ConfluenceEntity> byId = new java.util.HashMap<>();
        sink.changes().forEach(change -> byId.put(change.getEntity().getEntityId(),
                change.getEntity()));
        assertThat(byId.get("g9").getGroup().getName()).isEqualTo("new-team");
        assertThat(byId.get("g9").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
        assertThat(byId.get("group:g9/member/m9").getGroupMember().getGroupId()).isEqualTo("g9");
        assertThat(byId.get("g1").getGroup().getName()).isEqualTo("staff");
        // A listed group is not read again by id.
        assertThat(fake.requestsTo("/wiki/rest/api/group/by-id")).isEmpty();
    }

    @Test
    void groupMembersBeyondALimitLowerThanAskedAreStillRead() throws Exception {
        stubWorkspace();
        fake.stub("/wiki/rest/api/group", "{\"results\":["
                + "{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"}]}");
        String members = "/wiki/rest/api/group/g1/membersByGroupId";
        fake.stubOnce(members, FakeConfluenceServer.Stub.json("{\"results\":[{\"accountId\":\"m1\","
                + "\"accountType\":\"atlassian\"}],\"start\":0,\"limit\":1,\"size\":1}"));
        fake.stubOnce(members, FakeConfluenceServer.Stub.json("{\"results\":[{\"accountId\":\"m2\","
                + "\"accountType\":\"atlassian\"}],\"start\":1,\"limit\":1,\"size\":1}"));
        fake.stubOnce(members, FakeConfluenceServer.Stub.json(
                "{\"results\":[],\"start\":2,\"limit\":1,\"size\":0}"));

        crawler(config()).crawl();

        assertThat(sink.changes()).extracting(change -> change.getEntity().getEntityId())
                .contains("group:g1/member/m1", "group:g1/member/m2");
        assertThat(fake.requestsTo(members)).extracting(r -> r.params().get("start"))
                .containsExactly("0", "1", "2");
    }

    @Test
    void aDirectoryTheAccountMayNotListStillEmitsTheGroupsPermissionsName() throws Exception {
        stubWorkspace();
        fake.stub("/wiki/api/v2/spaces/100/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"sp-1\",\"principal\":{\"type\":\"group\",\"id\":\"g1\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}"));
        fake.stub("/wiki/rest/api/group", new FakeConfluenceServer.Stub(403,
                "{\"message\":\"not allowed\"}", Map.of()));
        fake.stub("/wiki/rest/api/group/by-id?id=g1", "{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"}");
        fake.stub("/wiki/rest/api/group/g1/membersByGroupId", "{\"results\":[]}");

        crawler(config()).crawl();

        assertThat(sink.changes()).filteredOn(c -> c.getEntity().hasGroup())
                .singleElement().satisfies(c -> {
                    assertThat(c.getEntity().getEntityId()).isEqualTo("g1");
                    assertThat(c.getEntity().getSecurityCompleteness())
                            .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
                });
    }

    @Test
    void aServerErrorOnASecurityRouteStillFailsTheCrawl() {
        stubWorkspace();
        fake.stub("/wiki/api/v2/spaces/100/permissions",
                new FakeConfluenceServer.Stub(500, "{\"message\":\"boom\"}", Map.of()));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> crawler(config()).crawl())
                .isInstanceOf(ConfluenceClient.ConfluenceApiException.class);
    }

    @Test
    void spaceAllowlistSkipsOtherSpaces() throws Exception {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());

        crawler(config("ENG")).crawl();

        assertThat(sink.snapshots()).hasSize(1);
        // The allowlist reaches the API as the keys filter too.
        assertThat(fake.requestsTo("/wiki/api/v2/spaces").get(0).query()).contains("keys=ENG");
    }

    @Test
    void incrementalWalksNewestFirstAndStopsAtCursor() throws Exception {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        // Newest-first, as sort=-modified-date promises: T3, T2, T1.
        fake.stub("/wiki/api/v2/pages",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJson("203", "100", "Newest", T3.toString()),
                        ConfluenceFixtures.pageJson("202", "100", "Middle", T2.toString()),
                        ConfluenceFixtures.pageJson("201", "100", "Oldest", T1.toString())));
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub("/wiki/api/v2/pages/203/" + sub, ConfluenceFixtures.emptyListJson());
        }

        String newCursor = crawler(config()).crawlIncremental(T2.toString());

        // Only the page newer than the cursor was emitted; T2 and older stop the walk.
        List<ConfluenceChange> changes = sink.changes();
        assertThat(changes).allSatisfy(c -> assertThat(c.getCursor()).isEqualTo(T2.toString()));
        List<ConfluenceChange> pages = changes.stream().filter(c -> c.getEntity().hasPage()).toList();
        assertThat(pages).hasSize(1);
        ConfluenceChange change = pages.get(0);
        assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL);
        assertThat(change.getCursor()).isEqualTo(T2.toString());
        assertThat(change.getEntity().getEntityCase()).isEqualTo(ConfluenceEntity.EntityCase.PAGE);
        assertThat(change.getEntity().getEntityId()).isEqualTo("203");
        // Not T3, the newest modification seen: the cursor is the pass start.
        assertThat(Instant.parse(newCursor)).isEqualTo(PASS_CURSOR);

        // The incremental pass asked for newest-first ordering.
        assertThat(fake.requestsTo("/wiki/api/v2/pages").get(0).query())
                .contains("sort=-modified-date");

        // Security does not bump versions: every unchanged page's restriction state is
        // re-read through a metadata-only walk (no bodies, no comments or attachments).
        assertThat(changes).filteredOn(c -> c.getEntity().hasRestrictionState())
                .extracting(c -> c.getEntity().getEntityId())
                .containsExactlyInAnyOrder("page:203/restriction-state",
                        "page:202/restriction-state", "page:201/restriction-state");
        assertThat(fake.requestsTo("/wiki/api/v2/pages")).hasSize(2);
        assertThat(fake.requestsTo("/wiki/api/v2/pages").get(1).query())
                .doesNotContain("body-format");
        assertThat(fake.requestsTo("/wiki/api/v2/pages/202/restriction-state")).hasSize(1);
        assertThat(fake.requestsTo("/wiki/api/v2/pages/202/permissions")).hasSize(1);
        assertThat(fake.requestsTo("/wiki/api/v2/pages/202/direct-children")).hasSize(1);
        assertThat(fake.requestsTo("/wiki/api/v2/pages/202/footer-comments")).isEmpty();
        // The space is re-emitted with its re-read security marker.
        assertThat(changes).filteredOn(c -> c.getEntity().hasSpace()).singleElement()
                .satisfies(c -> assertThat(c.getEntity().getSecurityCompleteness())
                        .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE));
    }

    @Test
    void incrementalRevisitsTheTreeUnderUnchangedPagesAndFailsClosed() throws Exception {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/pages",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJson("202", "100", "Middle", T1.toString())));
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        // The unchanged page's permissions: the second page answers 403.
        fake.stub("/wiki/api/v2/pages/202/permissions", ConfluenceFixtures.listJson("p2",
                "/wiki/api/v2/pages/202/permissions",
                "{\"operation\":\"read\",\"principal\":{\"principalType\":\"user\","
                        + "\"principalId\":\"abc\"}}"));
        fake.stub("/wiki/api/v2/pages/202/permissions?cursor=p2",
                new FakeConfluenceServer.Stub(403, "{}", Map.of()));
        // Under it: a whiteboard changed after the cursor and a folder that did not.
        fake.stub("/wiki/api/v2/pages/202/direct-children", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"w1\",\"type\":\"whiteboard\",\"status\":\"current\"}",
                "{\"id\":\"f1\",\"type\":\"folder\",\"status\":\"current\"}"));
        fake.stub("/wiki/api/v2/whiteboards/w1", "{\"id\":\"w1\",\"type\":\"whiteboard\","
                + "\"title\":\"Board\",\"spaceId\":\"100\",\"status\":\"current\","
                + "\"version\":{\"number\":2,\"createdAt\":\"" + T3 + "\"}}");
        fake.stub("/wiki/api/v2/folders/f1", "{\"id\":\"f1\",\"type\":\"folder\","
                + "\"title\":\"Folder\",\"spaceId\":\"100\",\"status\":\"current\","
                + "\"version\":{\"number\":1,\"createdAt\":\"" + T1 + "\"}}");

        crawler(config()).crawlIncremental(T2.toString());

        Map<String, ConfluenceEntity> byId = new java.util.HashMap<>();
        sink.changes().forEach(c -> byId.put(c.getEntity().getEntityId(), c.getEntity()));
        // The partial permission list is kept but cannot pass for complete.
        assertThat(byId).containsKey("page:202/permission/read/user/abc");
        assertThat(byId.get("page:202/restriction-state").getSecurityCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE);
        assertThat(byId).doesNotContainKey("202");
        // The changed whiteboard is emitted; the unchanged folder only has its security re-read.
        assertThat(byId.get("w1").getWhiteboard().getTitle()).isEqualTo("Board");
        assertThat(byId).doesNotContainKey("f1");
        assertThat(byId).containsKeys("whiteboard:w1/restriction-state", "folder:f1/restriction-state");
        assertThat(fake.requestsTo("/wiki/api/v2/folders/f1/direct-children")).hasSize(1);
    }

    @Test
    void aRepeatedNextLinkFailsTheWalkInsteadOfSpinning() {
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.spaceListJson("again",
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces?cursor=again", ConfluenceFixtures.spaceListJson("again"));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> crawler(config()).crawl())
                .isInstanceOf(ConfluenceClient.RepeatedCursorException.class);
    }

    @Test
    void fullCrawlReturnsTheCursorItsSnapshotsCarry() throws Exception {
        stubWorkspace();

        String cursor = crawler(config()).crawl();

        assertThat(Instant.parse(cursor)).isEqualTo(PASS_CURSOR);
        assertThat(sink.snapshots()).extracting(ConfluenceSnapshot::getCursor).containsExactly(cursor);
    }

    @Test
    void fullCrawlThatSweepsNoSpaceReturnsNoCursor() throws Exception {
        // The credentials see no space at all.
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.emptyListJson());

        String cursor = crawler(config()).crawl();

        // Nothing was crawled, so the next pass has to be a full crawl again.
        assertThat(cursor).isEmpty();
        assertThat(sink.snapshots()).isEmpty();
    }

    @Test
    void incrementalWithNothingNewStillMovesTheCursorToThePassStart() throws Exception {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/pages",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJson("202", "100", "Middle", T2.toString())));
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());

        String newCursor = crawler(config()).crawlIncremental(T2.toString());

        // No content is re-emitted; only the space and the page's security marker are.
        assertThat(sink.changes()).extracting(c -> c.getEntity().getEntityId())
                .containsExactlyInAnyOrder("100", "space:100/access", "page:202/restriction-state",
                        "page:202/access");
        // The cursor moves up to this pass even though nothing was new.
        assertThat(Instant.parse(newCursor)).isEqualTo(PASS_CURSOR);
    }

    // ======================================================================
    // THE CRAWL WORKER LIMIT AND THE REQUEST BUDGET
    // ======================================================================

    private static final String PAGE_ROUTES = "/wiki/api/v2/pages/";

    /** Stubs space ENG with {@code pages} pages, listed {@code perListPage} at a time, and no blog posts. */
    private static void stubSpaceOfPages(FakeConfluenceServer server, int pages, int perListPage) {
        server.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        server.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        server.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        for (int from = 0, listPage = 1; from < pages; from += perListPage, listPage++) {
            String[] batch = IntStream.range(from, Math.min(pages, from + perListPage))
                    .mapToObj(i -> ConfluenceFixtures.pageJson(String.valueOf(1000 + i), "100",
                            "Page " + i, T2.toString()))
                    .toArray(String[]::new);
            String next = from + perListPage < pages ? "c" + (listPage + 1) : null;
            server.stub(listPage == 1 ? "/wiki/api/v2/pages" : "/wiki/api/v2/pages?cursor=c" + listPage,
                    ConfluenceFixtures.pageListJson(next, batch));
        }
    }

    /** The id in a sub-entity route of a page ({@code /pages/<id>/<sub>}); null for any other route. */
    private static String walkedPage(FakeConfluenceServer.RecordedRequest request) {
        String path = request.path();
        int slash = path.indexOf('/', PAGE_ROUTES.length());
        return path.startsWith(PAGE_ROUTES) && slash > 0 ? path.substring(PAGE_ROUTES.length(), slash)
                : null;
    }

    /** The answer to a sub-entity route of page {@code id}: one label, one footer comment, else nothing. */
    private static FakeConfluenceServer.Stub walkAnswer(String id,
            FakeConfluenceServer.RecordedRequest request) {
        String sub = request.path().substring(PAGE_ROUTES.length() + id.length() + 1);
        return switch (sub) {
            case "labels" -> FakeConfluenceServer.Stub.json(ConfluenceFixtures.listJson(null, "",
                    ConfluenceFixtures.labelJson("l" + id, "tag")));
            case "footer-comments" -> FakeConfluenceServer.Stub.json(ConfluenceFixtures.listJson(
                    null, "", ConfluenceFixtures.footerCommentJson("c" + id, id)));
            // Not served, like the space security routes of the other tests.
            case "restriction-state" -> null;
            default -> FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson());
        };
    }

    private ConfluenceCrawler crawler(FakeConfluenceServer server, ConfluenceLimits limits) {
        return new ConfluenceCrawler(
                ConfluenceConnectorConfig.builder().baseUrl(server.baseUrl())
                        .email("bot@pipestream.ai").apiToken("token-123").build(),
                new ConfluenceClient(server.baseUrl(), "bot@pipestream.ai", "token-123", limits),
                sink, InstantSource.fixed(PASS_START), limits.crawlWorkers());
    }

    private void assertEveryPageWasCrawled(int pages) {
        List<ConfluenceEntity> entities = sink.changes().stream().map(ConfluenceChange::getEntity)
                .toList();
        assertThat(entities.stream().filter(ConfluenceEntity::hasPage).map(e -> e.getPage().getId())
                .distinct()).hasSize(pages);
        assertThat(entities.stream().filter(ConfluenceEntity::hasLabel)
                .map(ConfluenceEntity::getEntityId).distinct()).hasSize(pages);
        assertThat(entities.stream().filter(ConfluenceEntity::hasComment)
                .map(ConfluenceEntity::getEntityId).distinct()).hasSize(pages);
        assertThat(sink.snapshots()).hasSize(1);
        assertThat(sink.snapshots().get(0).getEntityCountsMap())
                .containsEntry("page", (long) pages)
                .containsEntry("label", (long) pages)
                .containsEntry("comment", (long) pages);
    }

    @Test
    @Timeout(180)
    void aCrawlWalksAtMostCrawlWorkersPagesAtOnceAndEmitsEveryEntity() throws Exception {
        int pages = 50;
        int perListPage = 25;
        int workers = 4;
        Set<String> walking = new HashSet<>();
        AtomicInteger peakWalking = new AtomicInteger();
        AtomicInteger walked = new AtomicInteger();
        AtomicInteger walkedBeforeSecondListPage = new AtomicInteger(-1);
        CountDownLatch workersBusy = new CountDownLatch(workers);
        try (FakeConfluenceServer parallel = FakeConfluenceServer.startConcurrent()) {
            stubSpaceOfPages(parallel, pages, perListPage);
            parallel.intercept(request -> {
                if (request.query().equals("cursor=c2")) {
                    walkedBeforeSecondListPage.set(walked.get());
                }
                String id = walkedPage(request);
                if (id == null) {
                    return null;
                }
                boolean begins;
                synchronized (walking) {
                    begins = walking.add(id);
                    peakWalking.accumulateAndGet(walking.size(), Math::max);
                }
                if (begins) {
                    // The first walks are held until as many as there are workers have begun.
                    workersBusy.countDown();
                    try {
                        workersBusy.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                if (request.path().endsWith("/direct-children")) {
                    // The last read of a walk; counted out before its answer leaves.
                    synchronized (walking) {
                        walking.remove(id);
                    }
                    walked.incrementAndGet();
                }
                return walkAnswer(id, request);
            });

            crawler(parallel, new ConfluenceLimits(8, 0, workers)).crawl();

            assertThat(peakWalking.get()).isEqualTo(workers);
            assertThat(walked.get()).isEqualTo(pages);
            // The listing waited for workers: it asked for the second list page only
            // when all but a workers' worth of the first had been walked.
            assertThat(walkedBeforeSecondListPage.get()).isGreaterThanOrEqualTo(perListPage - workers);
        }
        assertEveryPageWasCrawled(pages);
    }

    @Test
    @Timeout(180)
    void aCrawlThatIsThrottledAsAWholeWaitsAndCompletes() throws Exception {
        int pages = 30;
        int maxInFlight = 4;
        Duration throttledFor = Duration.ofSeconds(2);
        AtomicLong throttledSinceNanos = new AtomicLong();
        AtomicInteger throttled = new AtomicInteger();
        CountDownLatch everySlotBusy = new CountDownLatch(maxInFlight);
        try (FakeConfluenceServer parallel = FakeConfluenceServer.startConcurrent()) {
            stubSpaceOfPages(parallel, pages, pages);
            parallel.intercept(request -> {
                String id = walkedPage(request);
                if (id != null && throttledSinceNanos.get() == 0) {
                    // The throttling begins when the page walks hold every in-flight slot.
                    everySlotBusy.countDown();
                    try {
                        everySlotBusy.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throttledSinceNanos.compareAndSet(0, System.nanoTime());
                }
                long since = throttledSinceNanos.get();
                if (since != 0 && System.nanoTime() - since < throttledFor.toNanos()) {
                    throttled.incrementAndGet();
                    return new FakeConfluenceServer.Stub(429, "{\"message\":\"rate limited\"}",
                            Map.of("Retry-After", "1"));
                }
                return id == null ? null : walkAnswer(id, request);
            });

            crawler(parallel, new ConfluenceLimits(maxInFlight, 0, 16)).crawl();

            // Every request in flight when the throttling began was refused, and each
            // refusal held all callers back for a second: two rounds fit into two seconds.
            assertThat(throttled.get()).isBetween(maxInFlight, 2 * maxInFlight);
        }
        assertEveryPageWasCrawled(pages);
    }
}
