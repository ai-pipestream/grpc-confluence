package ai.pipestream.confluence;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.ContentAccessChain;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ScopeCursor;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Passes from a cursor with security on a site whose search lists the access
 * of its items: what they read again, and what reaches the ledger.
 */
class AccessComparisonTest {

    private static final Instant PASS_START = Instant.parse("2024-03-10T12:00:00Z");

    private final AtomicReference<Instant> now = new AtomicReference<>(PASS_START);
    private final AccessSearch search = new AccessSearch();
    private FakeConfluenceServer fake;
    private ConfluenceConnectorGrpcService service;
    private PlatformStack platform;
    private PassRecorder recorder;
    private String connectionId;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO),
                now::get);
        platform = PlatformStack.start(service);
        recorder = new PassRecorder(platform.ledgerWrite());
        EngSite.stub(fake, new CopyOnWriteArrayList<>());
        search.item("200", "page", "", 3, "read/user/abc").item("201", "page", "200", 3)
                .item("300", "blogpost", "", 1).item("f1", "folder", "200", 1).item("w1", "whiteboard", "f1", 1)
                .item("e1", "embed", "f1", 1).item("d1", "database", "200", 1).stub(fake);
        connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl())
                .setEmail("bot@pipestream.ai").build(), "token-123").getConnectionId();
    }

    @AfterEach
    void stop() {
        platform.close();
        service.close();
        fake.close();
    }

    /** Runs one pass with security, an hour after the one before, and records it in the ledger. */
    private PassRecorder.Pass pass(List<ScopeCursor> since) {
        return pass(since, true);
    }

    private PassRecorder.Pass pass(List<ScopeCursor> since, boolean security) {
        now.set(now.get().plus(Duration.ofHours(1)));
        fake.clearRequests();
        return recorder.record(connectionId, platform.connector().extract(ExtractRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setIncludeSecurity(security).addAllSince(since).build()));
    }

    /** The items whose permissions, restriction state or ancestors were read, as {@code <segment>/<id>}. */
    private List<String> accessRead() {
        return fake.requests().stream().map(FakeConfluenceServer.RecordedRequest::path)
                .filter(path -> path.endsWith("/restriction-state") || path.endsWith("/ancestors")
                        || path.endsWith("/permissions") && !path.startsWith(EngSite.SPACES))
                .map(path -> path.substring("/wiki/api/v2/".length(), path.lastIndexOf('/'))).distinct().sorted()
                .toList();
    }

    private static List<String> labels(PassRecorder.Pass pass) {
        return pass.entities().stream().map(entity -> entity.getRef().getKind() + " " + entity.getRef().getNativeId())
                .toList();
    }

    private static Entity entity(PassRecorder.Pass pass, String kind, String id) {
        return pass.entities().stream().filter(entity -> entity.getRef().getKind().equals(kind)
                && entity.getRef().getNativeId().equals(id)).findFirst().orElseThrow();
    }

    @Test
    void aPassOverUnchangedAccessReadsNoItemAndStillReadsTheSpaceAndThePeople() {
        PassRecorder.Pass first = pass(List.of());

        PassRecorder.Pass second = pass(first.cursors());
        List<String> read = accessRead();
        PassRecorder.Pass third = pass(second.cursors());

        assertThat(read).isEmpty();
        assertThat(accessRead()).isEmpty();
        assertThat(fake.requests()).noneMatch(request -> request.path().endsWith("/direct-children"));
        assertThat(labels(second)).contains("space 100", "space_access space:100/access", "group g1", "user abc")
                .doesNotContain("access_chain page:200/access", "folder f1");
        assertThat(second.written()).isZero();
        assertThat(third.written()).isZero();
        assertThat(third.deleted()).isEmpty();
    }

    @Test
    void aPermissionChangeOfAnUnchangedPageReachesTheLedgerWithTheNextPass() throws Exception {
        PassRecorder.Pass first = pass(List.of());
        search.item("200", "page", "", 3, "read/group/g1").stub(fake);
        fake.stub(EngSite.PAGES + "/200/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"operation\":\"read\",\"principal\":{\"principalType\":\"group\",\"principalId\":\"g1\"}}"));

        PassRecorder.Pass second = pass(first.cursors());

        assertThat(accessRead()).contains("pages/200", "pages/201", "folders/f1", "whiteboards/w1", "databases/d1");
        assertThat(labels(second)).contains("content_permission page:200/permission/read/group/g1",
                "access_chain page:200/access", "access_chain page:201/access", "access_chain whiteboard:w1/access");
        assertThat(second.wrote()).extracting(EntityRef::getKind).doesNotContain("page", "whiteboard", "folder");
        ContentAccessChain chain = entity(second, "access_chain", "page:200/access").getPayload()
                .unpack(ContentAccessChain.class);
        assertThat(chain.getOwners(0).getPermissionsList()).singleElement()
                .satisfies(permission -> assertThat(permission.getPrincipal().getPrincipalId()).isEqualTo("g1"));
        assertThat(second.written()).isPositive();
        pass(second.cursors());
        assertThat(accessRead()).isEmpty();
    }

    @Test
    void aMovedPageGetsItsNewParentWithTheNextPass() throws Exception {
        PassRecorder.Pass first = pass(List.of());
        search.item("201", "page", "", 3).stub(fake);
        fake.stub(EngSite.PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()),
                EngSite.childPage().replace("\"parentId\": \"200\"", "\"parentId\": null")));

        PassRecorder.Pass second = pass(first.cursors());

        assertThat(second.wrote()).extracting(ref -> ref.getKind() + " " + ref.getNativeId()).contains("page 201");
        assertThat(entity(second, "page", "201").getPayload().unpack(Page.class).getParentId()).isEmpty();
        assertThat(fake.requests()).noneMatch(request -> request.path().endsWith("/labels"));
        assertThat(pass(second.cursors()).written()).isZero();
    }

    @Test
    void anItemWhoseAccessCouldNotBeReadIsReadAgainByEveryPassUntilItIs() {
        String state = EngSite.PAGES + "/201/restriction-state";
        fake.stub(state, new FakeConfluenceServer.Stub(403, "{}", Map.of()));
        PassRecorder.Pass first = pass(List.of());

        PassRecorder.Pass second = pass(first.cursors());
        assertThat(accessRead()).contains("pages/201");
        assertThat(entity(second, "restriction_state", "page:201/restriction-state").getAccess().getCompleteness())
                .isNotEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
        fake.stub(state, "{\"state\":\"OPEN\"}");
        PassRecorder.Pass third = pass(second.cursors());

        assertThat(accessRead()).contains("pages/201");
        assertThat(third.written()).isPositive();
        pass(third.cursors());
        assertThat(accessRead()).isEmpty();
    }

    @Test
    void aPassWithSecurityAfterOneWithoutReadsEveryItem() {
        PassRecorder.Pass first = pass(List.of(), false);
        assertThat(fake.requestsTo(AccessSearch.ROUTE)).isEmpty();

        pass(first.cursors());

        assertThat(accessRead()).contains("pages/200", "pages/201", "blogposts/300", "folders/f1", "whiteboards/w1",
                "databases/d1");
    }

    @Test
    void aNewItemOfTheTreeIsSentWithItsAccess() {
        PassRecorder.Pass first = pass(List.of());
        search.item("f2", "folder", "200", 1).stub(fake);
        fake.stub("/wiki/api/v2/folders/f2", "{\"id\":\"f2\",\"type\":\"folder\",\"title\":\"New\",\"spaceId\":\"100\","
                + "\"status\":\"current\",\"parentId\":\"200\",\"parentType\":\"page\",\"version\":{\"number\":1,"
                + "\"createdAt\":\"" + now.get() + "\"}}");
        fake.stub("/wiki/api/v2/folders/f2/direct-children", ConfluenceFixtures.emptyListJson());

        PassRecorder.Pass second = pass(first.cursors());

        assertThat(labels(second)).contains("folder f2", "access_chain folder:f2/access");
    }

    @Test
    void whenConfluenceRefusesTheSearchEveryPassReadsEveryItem() {
        fake.stub(AccessSearch.ROUTE, new FakeConfluenceServer.Stub(403, "{}", Map.of()));
        PassRecorder.Pass first = pass(List.of());

        pass(first.cursors());

        assertThat(accessRead()).contains("pages/200", "pages/201", "blogposts/300", "folders/f1", "whiteboards/w1",
                "databases/d1");
        assertThat(SpaceCursors.decode(first.cursors().getFirst().getCursor()).getAccessDigests()).isEmpty();
    }
}
