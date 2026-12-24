package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.DiscoverOptions;
import ai.pipestream.confluence.v1.ExtractOptions;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.SpaceCursor;
import ai.pipestream.confluence.v1.SpaceSweep;
import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.KindRole;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.ScopeProgress;
import ai.pipestream.server.EntitySizeGuard;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ExtractResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Extract of the connector platform's {@code ConnectorService} against the
 * fake site, called with the context the platform's catalog resolves: what
 * a pass sends for each record the crawler reads, what its markers let the
 * platform reconcile, how cursors choose between a full sweep and a pass
 * from a cursor, and what the platform's ledger holds after the passes are
 * recorded into it.
 */
class ConfluenceExtractTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String SPACES = EngSite.SPACES;
    private static final String PAGES = EngSite.PAGES;
    private static final String BLOG_POSTS = EngSite.BLOG_POSTS;
    private static final Instant T1 = EngSite.T1;
    private static final Instant T2 = EngSite.T2;
    /** When the first pass of a test begins. */
    private static final Instant PASS_START = Instant.parse("2024-03-10T12:00:00Z");
    /** The resume cursor of a pass that began at {@link #PASS_START}. */
    private static final String PASS_CURSOR = resume(PASS_START, Map.of());

    /** The group directory, to be formatted with its groups. */
    private static final String GROUPS = "{\"results\":[%s],\"start\":0,\"limit\":25,\"size\":1}";
    /** The members of a group, to be formatted with them. */
    private static final String MEMBERS = "{\"results\":[%s]}";

    private static final List<String> SWEPT_CONTENT = List.of("page", "blog_post", "comment", "attachment", "label",
            "content_property", "space_property");
    private static final List<String> SWEPT_TREE = List.of("whiteboard", "database", "folder", "smart_link");
    private static final List<String> SWEPT_DATABASE_DATA = List.of("database_entry", "database_field_definition");
    private static final List<String> SWEPT_SECURITY = List.of("access_chain", "restriction_state",
            "content_permission", "space_access", "space_permission_assignment", "space_role_assignment");

    private final AtomicReference<Instant> now = new AtomicReference<>(PASS_START);
    /** The spaces the fake lists, as id, key and name. */
    private final List<String[]> spaces = new CopyOnWriteArrayList<>();
    private FakeConfluenceServer fake;
    private ConfluenceConnectorGrpcService service;
    private PlatformStack platform;
    private PassRecorder recorder;
    private String connectionId;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO),
                now::get);
        platform = PlatformStack.start(service);
        recorder = new PassRecorder(platform.ledgerWrite());
        EngSite.stub(fake, spaces);
        connectionId = platform.connect(settings().build(), "token-123").getConnectionId();
    }

    @AfterEach
    void stopStack() {
        platform.close();
        service.close();
        fake.close();
    }

    // ======================================================================
    // WHAT A FULL PASS SENDS
    // ======================================================================

    @Test
    void aFullPassSendsEveryRecordAsAnEntityOfTheKindDescribeDeclares() throws Exception {
        Map<String, EntityKind> kinds = platform.connector().describe(DescribeRequest.getDefaultInstance())
                .getConnector().getKindsList().stream()
                .collect(Collectors.toMap(EntityKind::getKind, Function.identity()));

        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true));

        EntityRef space = ref("space", "100");
        assertThat(pass.changes()).allSatisfy(change -> {
            assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_CRAWL);
            assertThat(change.getChangeId()).isNotBlank();
            assertThat(change.getCursor()).isNotBlank();
            assertThat(change.getOccurredAt().getSeconds()).isPositive();
            Entity entity = change.getEntity();
            EntityKind kind = kinds.get(entity.getRef().getKind());
            assertThat(kind).as(entity.getRef().getKind()).isNotNull();
            assertThat(kind.getActionsList()).as(kind.getKind() + " declares Extract")
                    .anySatisfy(action -> assertThat(action.getAction())
                            .isEqualTo(Action.ACTION_EXTRACT));
            assertThat(entity.getRef().getConnectorId()).isEqualTo("confluence");
            assertThat(entity.getRef().getConnectionId()).isEqualTo(connectionId);
            assertThat(entity.getPayload().getTypeUrl()).isEqualTo("type.googleapis.com/" + kind.getPayloadType());
            assertThat(entity.getRevisionId()).as("the revision is the connector's digest of the envelope")
                    .hasSize(64).isEqualTo(ConfluenceEntities.revision(entity));
            assertThat(entity.getObservedAt().getSeconds()).as("when the record was read").isPositive();
            assertThat(entity.getPartial()).isFalse();
            if (kind.getScoped()) {
                assertThat(entity.getScope()).as(label(entity)).isEqualTo(space);
            } else {
                assertThat(entity.hasScope()).as(label(entity)).isFalse();
            }
            assertThat(entity.getParentsList()).as(label(entity)).allSatisfy(parent ->
                    assertThat(kind.getParentKindsList()).contains(parent.getKind()));
        });
        assertThat(pass.entities()).extracting(ConfluenceExtractTest::withParents).containsExactlyInAnyOrder(
                "space 100 <- []",
                "space_property space:100/property/sp1 <- [space 100]",
                "space_permission_assignment space:100/permission/sp-1 <- [space 100]",
                "space_access space:100/access <- [space 100]",
                "page 200 <- [space 100]",
                "page 201 <- [page 200]",
                "blog_post 300 <- [space 100]",
                "comment c1 <- [page 200]",
                "comment c2 <- [page 200]",
                "attachment a1 <- [page 200]",
                "label page:200/label/l1 <- [page 200]",
                "content_property page:200/property/p1 <- [page 200]",
                "folder f1 <- [page 200]",
                "whiteboard w1 <- [folder f1]",
                "smart_link e1 <- [folder f1]",
                "database d1 <- [page 200]",
                "database_field_definition database:d1/field/fld1 <- [database d1]",
                "database_entry database:d1/entry/row1 <- [database d1]",
                "content_permission page:200/permission/read/user/abc <- [page 200]",
                "restriction_state page:200/restriction-state <- [page 200]",
                "restriction_state page:201/restriction-state <- [page 201]",
                "restriction_state blogpost:300/restriction-state <- [blog_post 300]",
                "restriction_state folder:f1/restriction-state <- [folder f1]",
                "restriction_state whiteboard:w1/restriction-state <- [whiteboard w1]",
                "restriction_state database:d1/restriction-state <- [database d1]",
                "access_chain page:200/access <- [page 200]",
                "access_chain page:201/access <- [page 201]",
                "access_chain blogpost:300/access <- [blog_post 300]",
                "access_chain folder:f1/access <- [folder f1]",
                "access_chain whiteboard:w1/access <- [whiteboard w1]",
                "access_chain database:d1/access <- [database d1]",
                "group g1 <- []",
                "group_member group:g1/member/m1 <- [group g1]",
                "user abc <- []",
                "user m1 <- []");

        Map<String, Entity> sent = byLabel(pass);
        Entity page = sent.get("page 200");
        assertThat(page.getTitle()).isEqualTo("Design Doc");
        assertThat(page.getSourceUri()).isEqualTo(fake.baseUrl() + "/spaces/ENG/pages/200/Design+Doc");
        assertThat(page.getModifiedAt()).isEqualTo(timestamp(T2));
        assertThat(page.hasContent()).isFalse();
        assertThat(page.getPayload().unpack(Page.class).getBody().getStorage().getValue())
                .isEqualTo("<p>Hello Design Doc</p>");
        Entity attachment = sent.get("attachment a1");
        assertThat(attachment.getTitle()).isEqualTo("diagram.png");
        assertThat(attachment.getContent().getMediaType()).isEqualTo("image/png");
        assertThat(attachment.getContent().getSizeBytes()).isEqualTo(12345);
        assertThat(attachment.getContent().getReference())
                .isEqualTo(attachment.getPayload().unpack(Attachment.class).getDownloadUrl())
                .endsWith("/download/attachments/a1/diagram.png");
        assertThat(sent.get("space 100").getTitle()).isEqualTo("Engineering");
        assertThat(sent.get("group g1").getTitle()).isEqualTo("staff");
        assertThat(sent.get("label page:200/label/l1").getTitle()).isEqualTo("design");
    }

    @Test
    void aPassWithSecurityNamesWhatGuardsEachEntity() {
        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true));

        Map<String, Entity> sent = byLabel(pass);
        String spaceAccess = "space_access space:100/access";
        for (String onThePage : List.of("page 200", "comment c1", "comment c2", "attachment a1",
                "label page:200/label/l1", "content_property page:200/property/p1")) {
            assertThat(access(sent.get(onThePage))).as(onThePage)
                    .isEqualTo("COMPLETE [access_chain page:200/access, " + spaceAccess + "]");
        }
        assertThat(access(sent.get("page 201"))).isEqualTo("COMPLETE [access_chain page:201/access, " + spaceAccess + "]");
        assertThat(access(sent.get("blog_post 300")))
                .isEqualTo("COMPLETE [access_chain blogpost:300/access, " + spaceAccess + "]");
        assertThat(access(sent.get("folder f1"))).isEqualTo("COMPLETE [access_chain folder:f1/access, " + spaceAccess + "]");
        assertThat(access(sent.get("whiteboard w1")))
                .isEqualTo("COMPLETE [access_chain whiteboard:w1/access, " + spaceAccess + "]");
        for (String inTheDatabase : List.of("database d1", "database_field_definition database:d1/field/fld1",
                "database_entry database:d1/entry/row1")) {
            assertThat(access(sent.get(inTheDatabase))).as(inTheDatabase)
                    .isEqualTo("COMPLETE [access_chain database:d1/access, " + spaceAccess + "]");
        }
        assertThat(access(sent.get("space 100"))).isEqualTo("COMPLETE [" + spaceAccess + "]");
        assertThat(access(sent.get("space_property space:100/property/sp1"))).isEqualTo("COMPLETE [" + spaceAccess + "]");
        // A Smart Link has no restriction routes: what guards it beside the space is not known.
        assertThat(access(sent.get("smart_link e1"))).isEqualTo("UNAVAILABLE [" + spaceAccess + "]");

        Map<String, EntityKind> kinds = platform.connector().describe(DescribeRequest.getDefaultInstance())
                .getConnector().getKindsList().stream()
                .collect(Collectors.toMap(EntityKind::getKind, Function.identity()));
        assertThat(pass.entities()).allSatisfy(entity -> {
            EntityKind kind = kinds.get(entity.getRef().getKind());
            assertThat(entity.hasAccess()).as(label(entity)).isEqualTo(kind.getCapabilities().getReportsAccess());
            if (kind.getRole() == KindRole.KIND_ROLE_ACCESS_CONTROL) {
                assertThat(access(entity)).as(label(entity)).isEqualTo("COMPLETE []");
            }
            // Every control an entity names is an entity of the same pass.
            assertThat(entity.getAccess().getControlsList()).as(label(entity)).allSatisfy(control -> {
                assertThat(sent).containsKey(control.getKind() + " " + control.getNativeId());
                assertThat(kinds.get(control.getKind()).getRole()).isEqualTo(KindRole.KIND_ROLE_ACCESS_CONTROL);
            });
        });
        for (String principal : List.of("group g1", "group_member group:g1/member/m1", "user abc", "user m1")) {
            assertThat(sent.get(principal).hasAccess()).as(principal).isFalse();
        }
    }

    @Test
    void aRefusedSecurityRouteMarksItsOwnerUnavailableAndTheSecurityKindsNotListed() {
        fake.stub("/wiki/api/v2/spaces/100/role-assignments", new FakeConfluenceServer.Stub(403,
                "{\"message\":\"not allowed\"}", Map.of()));
        fake.stub("/wiki/api/v2/pages/201/permissions", new FakeConfluenceServer.Stub(403,
                "{\"message\":\"not allowed\"}", Map.of()));

        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true));

        Map<String, Entity> sent = byLabel(pass);
        assertThat(access(sent.get("space_access space:100/access"))).isEqualTo("UNAVAILABLE []");
        assertThat(access(sent.get("space 100"))).isEqualTo("UNAVAILABLE [space_access space:100/access]");
        assertThat(access(sent.get("restriction_state page:201/restriction-state"))).isEqualTo("UNAVAILABLE []");
        assertThat(access(sent.get("page 201")))
                .isEqualTo("UNAVAILABLE [access_chain page:201/access, space_access space:100/access]");
        assertThat(access(sent.get("page 200")))
                .isEqualTo("COMPLETE [access_chain page:200/access, space_access space:100/access]");
        assertThat(spaceMarker(pass, "100").getEnumeratedKindsList())
                .containsExactlyInAnyOrderElementsOf(join(SWEPT_CONTENT, SWEPT_TREE, SWEPT_DATABASE_DATA));
        assertThat(pass.completed()).isNotNull();
    }

    @Test
    void aPassWithoutSecurityReadsNoSecurityRouteAndSendsNoAccess() {
        PassRecorder.Pass pass = pass(request());

        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::path)
                .noneMatch(path -> path.endsWith("/permissions") || path.endsWith("/restriction-state")
                        || path.endsWith("/ancestors") || path.endsWith("/role-assignments"));
        assertThat(pass.entities()).allSatisfy(entity -> assertThat(entity.hasAccess()).as(label(entity)).isFalse());
        assertThat(pass.entities()).extracting(entity -> entity.getRef().getKind())
                .doesNotContainAnyElementsOf(SWEPT_SECURITY)
                .contains("space", "page", "comment", "attachment", "whiteboard", "database_entry");
        // The directory's groups, their members and those users are content of the connection.
        assertThat(pass.entities()).extracting(ConfluenceExtractTest::label)
                .contains("group g1", "group_member group:g1/member/m1", "user m1")
                .doesNotContain("user abc");
        assertThat(spaceMarker(pass, "100").getEnumeratedKindsList())
                .containsExactlyInAnyOrderElementsOf(join(SWEPT_CONTENT, SWEPT_TREE, SWEPT_DATABASE_DATA));
        assertThat(pass.completed().getEntityCountsMap()).doesNotContainKeys(SWEPT_SECURITY.toArray(String[]::new));
    }

    // ======================================================================
    // MARKERS
    // ======================================================================

    @Test
    void theMarkersNameTheKindsListedInFullAndThePassMarkerComesLast() {
        List<ExtractEvent> events = new ArrayList<>();
        platform.connector().extract(request().setIncludeSecurity(true).build())
                .forEachRemaining(response -> events.add(response.getEvent()));

        List<ExtractEvent.EventCase> order = events.stream().map(ExtractEvent::getEventCase).toList();
        assertThat(order.getLast()).isEqualTo(ExtractEvent.EventCase.PASS_COMPLETED);
        assertThat(order.stream().filter(one -> one == ExtractEvent.EventCase.PASS_COMPLETED)).hasSize(1);
        List<ScopeCompleted> markers = events.stream().filter(ExtractEvent::hasScopeCompleted)
                .map(ExtractEvent::getScopeCompleted).toList();
        assertThat(markers).hasSize(2);

        ScopeCompleted space = markers.get(0);
        assertThat(space.getScope()).isEqualTo(ref("space", "100"));
        assertThat(space.getSnapshotId()).isNotBlank();
        assertThat(space.getEnumeratedKindsList()).containsExactlyInAnyOrderElementsOf(
                join(SWEPT_CONTENT, SWEPT_TREE, SWEPT_DATABASE_DATA, SWEPT_SECURITY));
        assertThat(space.getEntityCountsMap()).containsOnly(
                Map.entry("page", 2L), Map.entry("blog_post", 1L), Map.entry("comment", 2L),
                Map.entry("attachment", 1L), Map.entry("label", 1L), Map.entry("content_property", 1L),
                Map.entry("space_property", 1L), Map.entry("folder", 1L), Map.entry("whiteboard", 1L),
                Map.entry("smart_link", 1L), Map.entry("database", 1L), Map.entry("database_entry", 1L),
                Map.entry("database_field_definition", 1L), Map.entry("content_permission", 1L),
                Map.entry("restriction_state", 6L), Map.entry("access_chain", 6L), Map.entry("space_access", 1L),
                Map.entry("space_permission_assignment", 1L));
        assertThat(space.getStartedAt()).isEqualTo(timestamp(PASS_START));
        assertThat(space.getCompletedAt()).isEqualTo(timestamp(PASS_START));

        ScopeCompleted connection = markers.get(1);
        assertThat(connection.hasScope()).isFalse();
        assertThat(connection.getEnumeratedKindsList()).containsExactly("space", "group", "group_member");
        assertThat(connection.getEntityCountsMap()).containsOnly(Map.entry("space", 1L), Map.entry("group", 1L),
                Map.entry("group_member", 1L), Map.entry("user", 2L));
        // Everything of a scope is sent before its marker.
        int spaceMarkerAt = order.indexOf(ExtractEvent.EventCase.SCOPE_COMPLETED);
        assertThat(events.subList(spaceMarkerAt, events.size()).stream().filter(ExtractEvent::hasChange)
                .map(event -> event.getChange().getEntity())).noneMatch(Entity::hasScope);

        var completed = events.getLast().getPassCompleted();
        assertThat(completed.getFull()).isTrue();
        assertThat(completed.getCursorsList()).as("the cursor comes with the space's marker").isEmpty();
        assertThat(space.getCursor()).isEqualTo(PASS_CURSOR);
        assertThat(completed.getStartedAt()).isEqualTo(timestamp(PASS_START));
        assertThat(completed.getCompletedAt()).isEqualTo(timestamp(PASS_START));
        Map<String, Long> totals = new LinkedHashMap<>(space.getEntityCountsMap());
        totals.putAll(connection.getEntityCountsMap());
        assertThat(completed.getEntityCountsMap()).isEqualTo(totals);
        assertThat(completed.getErrors()).isZero();
    }

    @Test
    void aTreeRouteThatIsNotServedLeavesTheTreeAndTheSecurityKindsNotListed() {
        fake.stub("/wiki/api/v2/whiteboards/w1/direct-children", new FakeConfluenceServer.Stub(404, "{}", Map.of()));

        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true));

        assertThat(spaceMarker(pass, "100").getEnumeratedKindsList())
                .containsExactlyInAnyOrderElementsOf(SWEPT_CONTENT);
        assertThat(byLabel(pass)).containsKeys("whiteboard w1", "database d1", "access_chain page:200/access");
    }

    @Test
    void aDatabaseRouteThatIsNotServedLeavesOnlyTheDatabaseRecordsNotListed() {
        fake.stub("/wiki/api/v2/databases/d1/entries", new FakeConfluenceServer.Stub(404, "{}", Map.of()));

        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true));

        assertThat(spaceMarker(pass, "100").getEnumeratedKindsList())
                .containsExactlyInAnyOrderElementsOf(join(SWEPT_CONTENT, SWEPT_TREE, SWEPT_SECURITY));
        assertThat(byLabel(pass)).containsKey("database_field_definition database:d1/field/fld1")
                .doesNotContainKey("database_entry database:d1/entry/row1");
    }

    @Test
    void aPassListsEveryCommentWithItsRepliesAndInlineCommentsOfEveryResolutionStatus() throws Exception {
        fake.stub("/wiki/api/v2/footer-comments/c1/children", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.footerCommentJson("c3", "200").replace("\"pageId\": \"200\",",
                        "\"parentCommentId\": \"c1\",")));
        fake.stub("/wiki/api/v2/footer-comments/c3/children", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/inline-comments/c2/children", ConfluenceFixtures.emptyListJson());

        PassRecorder.Pass pass = pass(request());

        assertThat(pass.entities()).extracting(ConfluenceExtractTest::withParents)
                .contains("comment c1 <- [page 200]", "comment c2 <- [page 200]", "comment c3 <- [comment c1]");
        Comment reply = byLabel(pass).get("comment c3").getPayload().unpack(Comment.class);
        assertThat(reply.getPageId()).as("set from the page the reply was listed under").isEqualTo("200");
        assertThat(reply.getParentCommentId()).isEqualTo("c1");
        assertThat(spaceMarker(pass, "100").getEnumeratedKindsList()).contains("comment");
        assertThat(spaceMarker(pass, "100").getEntityCountsMap()).containsEntry("comment", 3L);
        assertThat(fake.lastTo(PAGES + "/200/inline-comments").query())
                .contains("resolution-status=resolved%2Copen%2Cdangling%2Creopened");
        assertThat(fake.lastTo(PAGES + "/200/footer-comments").query()).doesNotContain("resolution-status");
        assertThat(fake.lastTo("/wiki/api/v2/footer-comments/c3/children").query())
                .doesNotContain("resolution-status");
    }

    @Test
    void aPassOfSomeKindsSendsCountsAndListsOnlyThose() {
        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true)
                .addKinds("page").addKinds("comment").addKinds("user"));

        assertThat(pass.entities()).extracting(ConfluenceExtractTest::label).containsExactlyInAnyOrder(
                "page 200", "page 201", "comment c1", "comment c2", "user abc", "user m1");
        ScopeCompleted space = spaceMarker(pass, "100");
        assertThat(space.getEnumeratedKindsList()).containsExactly("page", "comment");
        assertThat(space.getEntityCountsMap()).containsOnly(Map.entry("page", 2L), Map.entry("comment", 2L));
        ScopeCompleted connection = connectionMarker(pass);
        assertThat(connection.getEnumeratedKindsList()).as("the spaces were not sent").isEmpty();
        assertThat(connection.getEntityCountsMap()).containsOnly(Map.entry("user", 2L));
        assertThat(pass.completed().getEntityCountsMap()).containsOnly(Map.entry("page", 2L),
                Map.entry("comment", 2L), Map.entry("user", 2L));
        assertThat(pass.cursors()).containsExactly(cursor("100", PASS_CURSOR));
    }

    // ======================================================================
    // WHICH SPACES
    // ======================================================================

    @Test
    void aPassCoversTheSpacesTheRequestNamesAndListsTheSpacesOnlyWhenItNamesNone() {
        spaces.add(new String[] {"101", "OPS", "Operations"});

        PassRecorder.Pass all = pass(request());
        assertThat(all.scopes()).extracting(marker -> marker.getScope().getNativeId())
                .containsExactly("100", "101", "");
        assertThat(connectionMarker(all).getEnumeratedKindsList()).containsExactly("space");
        assertThat(all.cursors())
                .containsExactly(cursor("100", PASS_CURSOR), cursor("101", PASS_CURSOR));

        PassRecorder.Pass byRef = pass(request().addScope(ref("space", "101")));
        assertThat(byRef.scopes()).extracting(marker -> marker.getScope().getNativeId()).containsExactly("101", "");
        assertThat(connectionMarker(byRef).getEnumeratedKindsList()).isEmpty();
        assertThat(byRef.entities()).filteredOn(entity -> entity.getRef().getKind().equals("space"))
                .extracting(entity -> entity.getRef().getNativeId()).containsExactly("101");
        assertThat(byRef.cursors()).containsExactly(cursor("101", PASS_CURSOR));

        PassRecorder.Pass byKey = pass(request()
                .setOptions(Any.pack(ExtractOptions.newBuilder().addSpaceKeys("ENG").build())));
        assertThat(byKey.scopes()).extracting(marker -> marker.getScope().getNativeId()).containsExactly("100", "");
        assertThat(connectionMarker(byKey).getEnumeratedKindsList()).isEmpty();

        PassRecorder.Pass both = pass(request().addScope(ref("space", "101"))
                .setOptions(Any.pack(ExtractOptions.newBuilder().addSpaceKeys("ENG").build())));
        assertThat(both.scopes()).extracting(marker -> marker.getScope().getNativeId())
                .containsExactlyInAnyOrder("100", "101", "");
    }

    @Test
    void aConnectionOfSomeSpacesCoversThoseAndListsThemInFull() {
        spaces.add(new String[] {"101", "OPS", "Operations"});
        String narrow = platform.connect(settings().addSpaceKeys("OPS").build(), "token-123").getConnectionId();

        PassRecorder.Pass pass = recorder.record(narrow, platform.connector().extract(
                ExtractRequest.newBuilder().setConnection(platform.context(narrow)).build()));

        assertThat(pass.scopes()).extracting(marker -> marker.getScope().getNativeId()).containsExactly("101", "");
        assertThat(connectionMarker(pass).getEnumeratedKindsList()).containsExactly("space");
        assertThat(pass.entities()).allSatisfy(entity ->
                assertThat(entity.getRef().getConnectionId()).isEqualTo(narrow));
    }

    @Test
    void aSpaceThatConfluenceDoesNotReturnFailsThePassBeforeAnythingIsSent() {
        assertThat(code(request().addScope(ref("space", "999")))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(request().setOptions(Any.pack(ExtractOptions.newBuilder().addSpaceKeys("NOPE").build()))))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::path).containsOnly(SPACES);
    }

    // ======================================================================
    // CURSORS
    // ======================================================================

    @Test
    void aPassFromItsCursorsSendsWhatChangedAndListsNoContentKindInFull() {
        spaces.add(new String[] {"101", "OPS", "Operations"});
        PassRecorder.Pass first = pass(request());
        assertThat(first.completed().getFull()).isTrue();

        Instant later = PASS_START.plus(Duration.ofHours(1));
        now.set(later);
        addPage("202", "New", PASS_START.plus(Duration.ofMinutes(30)));
        PassRecorder.Pass second = pass(request().addAllSince(first.cursors()));

        assertThat(second.completed().getFull()).isFalse();
        assertThat(second.changes()).isNotEmpty().allSatisfy(change -> {
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_INCREMENTAL);
            assertThat(change.getCursor()).isEqualTo(PASS_START.minus(ConfluenceCrawler.CURSOR_OVERLAP).toString());
        });
        assertThat(second.entities()).extracting(ConfluenceExtractTest::label)
                .contains("page 202", "space 100", "space 101").doesNotContain("page 200", "page 201", "comment c1");
        assertThat(fake.requestsTo(PAGES)).anySatisfy(request ->
                assertThat(request.query()).contains("sort=-modified-date"));
        assertThat(spaceMarker(second, "100").getEnumeratedKindsList()).isEmpty();
        assertThat(spaceMarker(second, "101").getEnumeratedKindsList()).isEmpty();
        assertThat(spaceMarker(second, "100").getEntityCountsMap()).containsEntry("page", 1L);
        assertThat(connectionMarker(second).getEnumeratedKindsList()).containsExactly("space");
        String resumed = resume(later, Map.of());
        assertThat(second.cursors())
                .containsExactly(cursor("100", resumed), cursor("101", resumed));
        assertThat(second.written()).as("the new page is the one new row").isEqualTo(1);
        assertThat(second.deleted()).isEmpty();
        assertThat(checkpoint()).containsExactlyInAnyOrder(cursor("100", resumed), cursor("101", resumed));
    }

    @Test
    void aSpaceWithNoCursorIsSweptInFullBesideTheSpacesReadFromTheirs() {
        PassRecorder.Pass first = pass(request());
        spaces.add(new String[] {"101", "OPS", "Operations"});
        Instant later = PASS_START.plus(Duration.ofHours(1));
        now.set(later);

        PassRecorder.Pass second = pass(request().addAllSince(first.cursors()));

        assertThat(second.completed().getFull()).isFalse();
        assertThat(spaceMarker(second, "100").getEnumeratedKindsList()).isEmpty();
        assertThat(spaceMarker(second, "101").getEnumeratedKindsList())
                .containsExactlyInAnyOrderElementsOf(join(SWEPT_CONTENT, SWEPT_TREE, SWEPT_DATABASE_DATA));
        assertThat(connectionMarker(second).getEnumeratedKindsList()).containsExactly("space");
        String resumed = resume(later, Map.of());
        assertThat(second.cursors())
                .containsExactlyInAnyOrder(cursor("100", resumed), cursor("101", resumed));
        assertThat(second.changes()).filteredOn(change -> change.getEntity().getRef().getNativeId().equals("101"))
                .singleElement().satisfies(change ->
                        assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_CRAWL));
        assertThat(second.changes()).filteredOn(change -> change.getEntity().getRef().getNativeId().equals("100"))
                .singleElement().satisfies(change ->
                        assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_INCREMENTAL));
    }

    @Test
    void aPassThatFailsKeepsTheCursorsOfTheSpacesItFinished() {
        spaces.add(new String[] {"101", "OPS", "Operations"});
        String permissions = SPACES + "/101/permissions";
        fake.stub(permissions, new FakeConfluenceServer.Stub(503, "{}", Map.of()));

        assertThatThrownBy(() -> pass(request().setIncludeSecurity(true)))
                .isInstanceOf(StatusRuntimeException.class);
        assertThat(checkpoint()).as("only the space the full pass finished").containsExactly(cursor("100", PASS_CURSOR));

        fake.stub(permissions, ConfluenceFixtures.emptyListJson());
        Instant later = PASS_START.plus(Duration.ofHours(1));
        now.set(later);
        PassRecorder.Pass resumed = pass(request().setIncludeSecurity(true).addAllSince(checkpoint()));
        assertThat(spaceMarker(resumed, "100").getEnumeratedKindsList()).as("read from its cursor").isEmpty();
        assertThat(spaceMarker(resumed, "101").getEnumeratedKindsList()).as("swept in full").contains("page");
        assertThat(resumed.completed().getFull()).isFalse();
        assertThat(checkpoint()).containsExactlyInAnyOrder(cursor("100", resume(later, Map.of())),
                cursor("101", resume(later, Map.of())));

        fake.stub(permissions, new FakeConfluenceServer.Stub(503, "{}", Map.of()));
        now.set(later.plus(Duration.ofHours(1)));
        List<ScopeCursor> before = checkpoint();
        assertThatThrownBy(() -> pass(request().setIncludeSecurity(true).addAllSince(before)))
                .isInstanceOf(StatusRuntimeException.class);
        assertThat(checkpoint()).as("the space the pass from cursors finished moves on, the other stays")
                .containsExactlyInAnyOrder(cursor("100", resume(now.get(), Map.of())),
                        cursor("101", resume(later, Map.of())));
    }

    /** Lists the pages of the space one at a time: 200, then 201, which cannot be read, then 202. */
    private void listThreePages() {
        fake.stub(PAGES, ConfluenceFixtures.pageListJson("p2",
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString())));
        EngSite.stubListed(fake, PAGES, "p2", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageListJson("p3", EngSite.childPage())));
        EngSite.stubListed(fake, PAGES, "p3", FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("202", "100", "Third", T1.toString()))));
        EngSite.stubEmptyChildren(fake, "pages/202");
        fake.stub(PAGES + "/201/labels", new FakeConfluenceServer.Stub(403, "{}", Map.of()));
    }

    /** Runs a pass that fails at the last page of {@link #listThreePages}; returns where its sweep goes on. */
    private ScopeCursor brokenAtTheLastPage(ExtractRequest.Builder request) {
        listThreePages();
        if (request.getIncludeSecurity()) {
            // The listing of the access, which comes first, gets to the end of the pages.
            fake.stubOnce(PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson()));
        }
        EngSite.stubListed(fake, PAGES, "p3", new FakeConfluenceServer.Stub(401, "{}", Map.of()));
        List<ScopeProgress> progress = new ArrayList<>();
        assertThatThrownBy(() -> platform.connector().extract(request.build()).forEachRemaining(response -> {
            if (response.getEvent().hasScopeProgress()) {
                progress.add(response.getEvent().getScopeProgress());
            }
        })).isInstanceOf(StatusRuntimeException.class);
        listThreePages();
        assertThat(progress).isNotEmpty().allSatisfy(at -> assertThat(at.getScope()).isEqualTo(ref("space", "100")));
        SpaceSweep last = SpaceCursors.decodeSweep(progress.getLast().getCursor());
        assertThat(last.getPages().getCursor()).isEqualTo("p3");
        assertThat(last.getBlogPosts().getCompleted()).isTrue();
        return ScopeCursor.newBuilder().setScope(ref("space", "100")).setSweepCursor(progress.getLast().getCursor())
                .build();
    }

    private static List<String> pages(PassRecorder.Pass pass) {
        return pass.entities().stream().filter(entity -> entity.getRef().getKind().equals("page"))
                .map(entity -> entity.getRef().getNativeId()).toList();
    }

    @Test
    void aFullSweepSaysWhereItGoesOnAndAPassGoesOnFromThere() {
        ScopeCursor at = brokenAtTheLastPage(request().setIncludeSecurity(true));
        fake.stub(PAGES + "/201/labels", ConfluenceFixtures.emptyListJson());
        now.set(PASS_START.plus(Duration.ofHours(1)));

        PassRecorder.Pass rest = pass(request().setIncludeSecurity(true).addSince(at));

        assertThat(pages(rest)).containsExactly("202");
        assertThat(rest.entities()).extracting(entity -> entity.getRef().getKind()).doesNotContain("blog_post");
        assertThat(rest.errors()).isEmpty();
        ScopeCompleted marker = spaceMarker(rest, "100");
        assertThat(marker.getStartedAt()).isEqualTo(timestamp(PASS_START));
        assertThat(marker.getEnumeratedKindsList()).as("without what hangs on the page that was not read")
                .containsExactlyInAnyOrder("page", "blog_post", "space_property");
        assertThat(marker.getEntityCountsMap()).containsEntry("page", 3L).containsEntry("whiteboard", 1L)
                .containsEntry("blog_post", 1L);
        SpaceCursor cursor = SpaceCursors.decode(marker.getCursor());
        assertThat(cursor.getSince()).isEqualTo(SpaceCursors.decode(PASS_CURSOR).getSince());
        assertThat(cursor.getUnreadList()).singleElement().satisfies(items ->
                assertThat(items.getIdsList()).containsExactly("201"));
        assertThat(rest.entities()).as("the user a permission of the first page names").extracting(
                ConfluenceExtractTest::label).contains("user abc");
        assertThat(rest.completed().getFull()).isTrue();

        assertThat(pass(request().setIncludeSecurity(true).addSince(cursor("100", marker.getCursor()))).progress())
                .as("a pass from a cursor sweeps nothing").isEmpty();
    }

    @Test
    void aSweepWhoseCursorConfluenceNoLongerTakesStartsOver() {
        ScopeCursor at = brokenAtTheLastPage(request());
        fake.stub(PAGES + "?body-format=storage&cursor=p3&limit=100&space-id=100",
                new FakeConfluenceServer.Stub(400, "{}", Map.of()));
        fake.stub(PAGES + "/201/labels", ConfluenceFixtures.emptyListJson());

        now.set(PASS_START.plus(Duration.ofHours(1)));
        PassRecorder.Pass pass = pass(request().addSince(at));

        assertThat(pages(pass)).containsExactlyInAnyOrder("200", "201", "202");
        ScopeCompleted marker = spaceMarker(pass, "100");
        assertThat(marker.getCursor()).isEqualTo(resume(now.get(), Map.of()));
        assertThat(marker.getEntityCountsMap()).containsEntry("page", 3L);
        assertThat(marker.getEnumeratedKindsList()).contains("label");
    }

    @Test
    void aPassThatReadsSomethingElseStartsTheSweepOver() {
        ScopeCursor at = brokenAtTheLastPage(request());

        assertThat(pages(pass(request().setMetadataOnly(true).addSince(at)))).contains("200", "202");
        assertThat(pages(pass(request().addKinds("page").addSince(at)))).contains("200", "202");
    }

    @Test
    void aSweepCursorThisConnectorDidNotSendIsRefused() {
        ScopeCursor at = brokenAtTheLastPage(request());

        assertThat(List.of(at.toBuilder().clearScope().build(), at.toBuilder().setSweepCursor("p3").build(),
                at.toBuilder().setSweepCursor(PASS_CURSOR).build())).allSatisfy(since ->
                        assertThat(code(request().addSince(since))).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    void oneCursorWithNoScopeIsTheCursorOfEverySpace() {
        spaces.add(new String[] {"101", "OPS", "Operations"});

        PassRecorder.Pass pass = pass(request().addSince(ScopeCursor.newBuilder().setCursor(PASS_CURSOR)));

        assertThat(pass.completed().getFull()).isFalse();
        assertThat(pass.changes()).allSatisfy(change ->
                assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_INCREMENTAL));
        assertThat(pass.scopes()).filteredOn(ScopeCompleted::hasScope)
                .allSatisfy(marker -> assertThat(marker.getEnumeratedKindsList()).isEmpty());
        assertThat(pass.cursors()).extracting(one -> one.getScope().getNativeId())
                .containsExactly("100", "101");
    }

    /** The platform sends every stored cursor of the connection, whatever spaces the pass covers. */
    @Test
    void aPassOfOneSpaceLeavesTheCursorsOfTheOthersAlone() {
        spaces.add(new String[] {"101", "OPS", "Operations"});
        ScopeCursor other = cursor("101", resume(PASS_START.minus(Duration.ofDays(1)),
                Map.of(new Unread.Item("101", "page", "900"), Instant.MIN)));
        ScopeCursor everySpace = ScopeCursor.newBuilder()
                .setCursor(resume(PASS_START.minus(Duration.ofDays(2)), Map.of())).build();
        EntityRef space = ref("space", "100");

        PassRecorder.Pass pass = pass(request().addScope(space)
                .addSince(everySpace).addSince(other).addSince(cursor("100", PASS_CURSOR)));
        assertThat(pass.changes()).isNotEmpty().allSatisfy(change -> {
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_INCREMENTAL);
            assertThat(change.getCursor()).isEqualTo(PASS_START.minus(ConfluenceCrawler.CURSOR_OVERLAP).toString());
        });
        assertThat(pass.entities()).filteredOn(Entity::hasScope).isNotEmpty()
                .allSatisfy(entity -> assertThat(entity.getScope()).isEqualTo(space));
        assertThat(pass.cursors()).extracting(ScopeCursor::getScope).containsExactly(space);
        assertThat(fake.requests()).as("nothing of the other space is read").allSatisfy(request ->
                assertThat(request.path() + "?" + request.query()).doesNotContain("101").doesNotContain("900"));

        PassRecorder.Pass swept = pass(request().addScope(space).addSince(other));
        assertThat(swept.completed().getFull()).as("no cursor covers the space").isTrue();
        assertThat(spaceMarker(swept, "100").getEnumeratedKindsList()).contains("page");
        assertThat(swept.cursors()).extracting(ScopeCursor::getScope).containsExactly(space);
    }

    // ======================================================================
    // PARTIAL ENVELOPES
    // ======================================================================

    @Test
    void aMetadataOnlyPassSendsEveryEntityPartialAndNoBody() throws Exception {
        PassRecorder.Pass pass = pass(request().setMetadataOnly(true));

        assertThat(pass.entities()).isNotEmpty().allSatisfy(entity ->
                assertThat(entity.getPartial()).as(label(entity)).isTrue());
        Map<String, Entity> sent = byLabel(pass);
        Page page = sent.get("page 200").getPayload().unpack(Page.class);
        assertThat(page.hasBody()).isFalse();
        assertThat(page.getTitle()).isEqualTo("Design Doc");
        assertThat(sent.get("comment c1").getPayload().unpack(Comment.class).hasBody()).isFalse();
        assertThat(sent.get("attachment a1").getContent().getSizeBytes()).isEqualTo(12345);
    }

    @Test
    void aPassInAnotherBodyFormatThanTheConnectionsMarksTheEntitiesWithABodyPartial() {
        PassRecorder.Pass pass = pass(request().setOptions(Any.pack(ExtractOptions.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build())));

        assertThat(fake.requestsTo(PAGES).getFirst().params()).containsEntry("body-format", "atlas_doc_format");
        Map<String, Entity> sent = byLabel(pass);
        assertThat(sent.get("page 200").getPartial()).isTrue();
        assertThat(sent.get("comment c1").getPartial()).isTrue();
        assertThat(sent.get("attachment a1").getPartial()).isFalse();
        assertThat(sent.get("space 100").getPartial()).isFalse();

        PassRecorder.Pass own = pass(request().setOptions(Any.pack(ExtractOptions.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML).build())));
        assertThat(own.entities()).allSatisfy(entity -> assertThat(entity.getPartial()).isFalse());
    }

    // ======================================================================
    // REFUSALS
    // ======================================================================

    @Test
    void aRequestTheConnectorCannotRunIsRefusedBeforeAnyRequest() {
        EntityRef space = ref("space", "100");
        List<ExtractRequest.Builder> invalid = List.of(
                request().addKinds("task"),
                request().addKinds("no_such_kind"),
                request().addSince(ScopeCursor.newBuilder().setScope(space).setCursor("not-a-cursor")),
                request().addSince(ScopeCursor.newBuilder().setScope(space).setCursor(PASS_START.toString())),
                request().addSince(ScopeCursor.newBuilder().setScope(space).setCursor(resume(PASS_START,
                        Map.of(new Unread.Item("100", "task", "1"), Instant.MIN)))),
                // Unread items are those of one space, which the cursor must name.
                request().addSince(ScopeCursor.newBuilder().setCursor(resume(PASS_START,
                        Map.of(new Unread.Item("100", "page", "200"), Instant.MIN)))),
                request().addSince(ScopeCursor.newBuilder().setScope(ref("page", "200")).setCursor(PASS_CURSOR)),
                request().addScope(ref("page", "200")),
                request().addScope(space.toBuilder().setConnectionId("another-connection")),
                request().addScope(space.toBuilder().setConnectorId("microsoft")),
                request().addScope(space.toBuilder().clearNativeId()),
                request().setOptions(Any.pack(DiscoverOptions.getDefaultInstance())),
                request().setOptions(Any.pack(ExtractOptions.newBuilder()
                        .setBodyFormat(BodyFormat.BODY_FORMAT_RENDERED_XHTML).build())),
                request().setOnExpiredCursorValue(99),
                request().setConnection(ConnectionContext.getDefaultInstance()));
        for (ExtractRequest.Builder request : invalid) {
            assertThat(code(request)).as(request.toString()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aContentRouteConfluenceRefusesFailsThePassWithNoPassMarker() {
        fake.stub(BLOG_POSTS, new FakeConfluenceServer.Stub(403, "{\"message\":\"not allowed\"}", Map.of()));
        List<ExtractEvent> events = new ArrayList<>();
        Iterator<ExtractResponse> stream = platform.connector().extract(request().build());

        assertThatThrownBy(() -> stream.forEachRemaining(response -> events.add(response.getEvent())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
                    assertThat(e.getStatus().getDescription()).contains("403").doesNotContain("token-123");
                });
        assertThat(events).noneMatch(ExtractEvent::hasPassCompleted);
        assertThat(events).noneMatch(ExtractEvent::hasScopeCompleted);
    }

    @Test
    void aPageThatCannotBeReadIsAnEntityErrorAndThePassGoesOnWithoutDeletingWhatHangsOnIt() {
        pass(request().setIncludeSecurity(true));
        assertThat(status("label", "page:200/label/l1")).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        fake.stub(PAGES + "/200/labels", new FakeConfluenceServer.Stub(403, "{\"message\":\"not allowed\"}", Map.of()));
        fake.stub(PAGES + "/200/properties", ConfluenceFixtures.emptyListJson());

        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true));

        assertThat(pass.errors()).singleElement().satisfies(error -> {
            assertThat(error.getRef()).isEqualTo(ref("page", "200"));
            assertThat(Status.fromCodeValue(error.getStatus().getCode()).getCode())
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
            assertThat(error.getStatus().getMessage()).contains("403").doesNotContain("token-123");
        });
        // The other items of the space were read in full.
        assertThat(byLabel(pass)).containsKeys("page 201", "blog_post 300");
        // What hangs on a page is not listed in full, so the label and the property the page may still have stay.
        assertThat(spaceMarker(pass, "100").getEnumeratedKindsList())
                .containsExactlyInAnyOrder("page", "blog_post", "space_property");
        assertThat(pass.deleted()).isEmpty();
        assertThat(status("label", "page:200/label/l1")).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(status("content_property", "page:200/property/p1")).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        // The cursor moves on and holds the page, to be read again a day later.
        assertThat(pass.completed().getErrors()).isEqualTo(1);
        ScopeCursor cursor = cursor("100", resume(PASS_START, Map.of(new Unread.Item("100", "page", "200"),
                PASS_START.plus(ConfluenceLimits.DEFAULT_REFUSED_RETRY))));
        assertThat(pass.cursors()).containsExactly(cursor);
        assertThat(pass.checkpoint().getCursorsList()).containsExactly(cursor);

        // A pass of other kinds counts no error it did not send.
        PassRecorder.Pass attachments = pass(request().addKinds("attachment"));
        assertThat(attachments.errors()).isEmpty();
        assertThat(attachments.completed().getErrors()).isZero();
    }

    @Test
    void aPageLargerThanTheCallerAcceptsIsAnEntityErrorAndThePassGoesOn() throws Exception {
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString()),
                EngSite.childPage().replace("Hello Child", "x".repeat(100_000))));
        Server server = ConfluenceServer.startNetty(Transports.PLAINTEXT, 0, service);
        ManagedChannel caller = GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                GrpcTransport.ENV_MAX_MESSAGE_BYTES, "65536"))
                .channel("localhost:" + server.getPort()).build();
        try {
            PassRecorder.Pass pass = recorder.record(connectionId,
                    ConnectorServiceGrpc.newBlockingStub(caller).extract(request().build()));

            assertThat(pass.errors()).singleElement().satisfies(error -> {
                assertThat(error.getRef()).isEqualTo(ref("page", "201"));
                assertThat(error.getStatus().getDetails(0).unpack(ErrorInfo.class).getReason())
                        .isEqualTo(EntitySizeGuard.ENTITY_TOO_LARGE);
            });
            assertThat(byLabel(pass)).containsKeys("page 200", "blog_post 300").doesNotContainKey("page 201");
            assertThat(pass.completed().getErrors()).isEqualTo(1);
        } finally {
            caller.shutdownNow();
            server.shutdownNow();
        }
    }

    @Test
    void aCommentTheChangeStepCannotReadIsAnEntityErrorAndIsReadAgainById() {
        versionTheTree();
        PassRecorder.Pass first = pass(request());
        now.set(PASS_START.plus(Duration.ofHours(1)));
        fake.stub("/wiki/rest/api/user/current", "{\"type\":\"known\",\"timeZone\":\"UTC\"}");
        fake.stub("/wiki/rest/api/search", CqlSearchFixtures.page(null, CqlSearchFixtures.hit("c9", "comment",
                "200", "page", PASS_START.plus(Duration.ofMinutes(10)).toString(), "footer")));
        fake.stub("/wiki/api/v2/footer-comments/c9", new FakeConfluenceServer.Stub(403, "{}", Map.of()));

        PassRecorder.Pass second = pass(request().addAllSince(first.cursors())
                .setOptions(Any.pack(ExtractOptions.newBuilder().setCqlChangeStep(true).build())));

        assertThat(second.errors()).singleElement().satisfies(error -> {
            assertThat(error.getRef()).isEqualTo(ref("comment", "c9"));
            assertThat(Status.fromCodeValue(error.getStatus().getCode()).getCode())
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
        });
        Unread.Item comment = new Unread.Item("100", "comment", "c9");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(),
                Map.of(comment, now.get().plus(Duration.ofDays(1))))));

        // A day later the change step no longer finds the comment, and the pass reads it by id.
        now.set(now.get().plus(Duration.ofDays(1)));
        fake.stub("/wiki/rest/api/search", CqlSearchFixtures.page(null));
        fake.stub("/wiki/api/v2/footer-comments/c9", ConfluenceFixtures.footerCommentJson("c9", "200"));
        PassRecorder.Pass third = pass(request().addAllSince(checkpoint())
                .setOptions(Any.pack(ExtractOptions.newBuilder().setCqlChangeStep(true).build())));

        assertThat(third.errors()).isEmpty();
        assertThat(byLabel(third)).containsOnlyKeys("space 100", "comment c9", "space_property space:100/property/sp1",
                "group g1", "group_member group:g1/member/m1", "user m1");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(), Map.of())));
    }

    @Test
    void aSpaceWithAnItemThatAlwaysFailsEndsItsSecondPassFromItsCursorAndReadsOnlyThatItemAgain() {
        versionTheTree();
        fake.stub(PAGES + "/200/labels", new FakeConfluenceServer.Stub(500, "{}", Map.of()));
        fake.stub(PAGES + "/200", ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString()));
        Unread.Item page = new Unread.Item("100", "page", "200");
        PassRecorder.Pass first = pass(request());
        assertThat(first.completed().getFull()).isTrue();
        assertThat(first.errors()).hasSize(1);
        // A failure that may pass: the next pass reads the page again.
        assertThat(checkpoint()).containsExactly(cursor("100", resume(PASS_START, Map.of(page, Instant.MIN))));

        now.set(PASS_START.plus(Duration.ofHours(1)));
        PassRecorder.Pass second = pass(request().addAllSince(checkpoint()));

        assertThat(second.completed().getFull()).isFalse();
        assertThat(second.errors()).singleElement().satisfies(error ->
                assertThat(error.getRef()).isEqualTo(ref("page", "200")));
        assertThat(byLabel(second)).as("the one page is read again and nothing else of the space")
                .containsKeys("page 200", "comment c1").doesNotContainKeys("page 201", "blog_post 300");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(), Map.of(page, Instant.MIN))));

        now.set(PASS_START.plus(Duration.ofHours(2)));
        fake.stub(PAGES + "/200/labels", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.labelJson("l1", "design")));
        PassRecorder.Pass third = pass(request().addAllSince(checkpoint()));

        assertThat(third.errors()).isEmpty();
        assertThat(byLabel(third)).as("the page with all that hangs on it, the tree below it included")
                .containsKeys("page 200", "label page:200/label/l1", "folder f1", "whiteboard w1", "database d1")
                .doesNotContainKeys("page 201", "blog_post 300");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(), Map.of())));

        now.set(PASS_START.plus(Duration.ofHours(3)));
        assertThat(byLabel(pass(request().addAllSince(checkpoint())))).as("read once, the page is not read again")
                .doesNotContainKeys("page 200", "folder f1");
    }

    @Test
    void aBlogPostThatCouldNotBeReadIsReadAgainById() {
        fake.stub(BLOG_POSTS + "/300/labels", new FakeConfluenceServer.Stub(502, "{}", Map.of()));
        pass(request());
        assertThat(checkpoint()).containsExactly(cursor("100", resume(PASS_START,
                Map.of(new Unread.Item("100", "blog_post", "300"), Instant.MIN))));

        fake.stub(BLOG_POSTS + "/300/labels", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.labelJson("l7", "news")));
        fake.stub(BLOG_POSTS + "/300", ConfluenceFixtures.blogPostJson("300", "100", "Release notes", T1.toString()));
        now.set(PASS_START.plus(Duration.ofHours(1)));
        PassRecorder.Pass second = pass(request().addAllSince(checkpoint()));

        assertThat(second.completed().getFull()).isFalse();
        assertThat(byLabel(second)).containsKeys("blog_post 300", "label blogpost:300/label/l7")
                .doesNotContainKey("page 200");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(), Map.of())));
    }

    @Test
    void aRefusedItemIsLeftAloneUntilItsRetryIsDueUnlessItChanges() {
        versionTheTree();
        fake.stub(PAGES + "/200/labels", new FakeConfluenceServer.Stub(403, "{}", Map.of()));
        fake.stub(PAGES + "/200", ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString()));
        Instant retryAt = PASS_START.plus(Duration.ofDays(1));
        Unread.Item page = new Unread.Item("100", "page", "200");
        pass(request());
        assertThat(checkpoint()).containsExactly(cursor("100", resume(PASS_START, Map.of(page, retryAt))));

        now.set(PASS_START.plus(Duration.ofHours(1)));
        fake.clearRequests();
        PassRecorder.Pass early = pass(request().addAllSince(checkpoint()));
        assertThat(early.errors()).isEmpty();
        assertThat(byLabel(early)).doesNotContainKeys("page 200", "folder f1");
        assertThat(fake.requestsTo(PAGES + "/200")).isEmpty();
        assertThat(fake.requestsTo(PAGES + "/200/labels")).isEmpty();
        assertThat(checkpoint()).as("the retry keeps its time")
                .containsExactly(cursor("100", resume(now.get(), Map.of(page, retryAt))));

        now.set(retryAt);
        PassRecorder.Pass due = pass(request().addAllSince(checkpoint()));
        assertThat(due.errors()).hasSize(1);
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(),
                Map.of(page, retryAt.plus(Duration.ofDays(1))))));

        // An edit is a reason to read the page before its retry is due.
        now.set(retryAt.plus(Duration.ofHours(1)));
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null, ConfluenceFixtures.pageJson("200", "100",
                "Design Doc v2", now.get().minus(Duration.ofMinutes(10)).toString()), EngSite.childPage()));
        fake.stub(PAGES + "/200/labels", ConfluenceFixtures.emptyListJson());
        PassRecorder.Pass edited = pass(request().addAllSince(checkpoint()));
        assertThat(edited.errors()).isEmpty();
        assertThat(byLabel(edited)).as("the tree below the page was never walked").containsKeys("page 200", "folder f1");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(), Map.of())));
    }

    @Test
    void aDatabaseTheTokenHasNoScopeForIsAnEntityErrorAndThePassGoesOn() {
        pass(request().setIncludeSecurity(true));
        assertThat(status("database", "d1")).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        versionTheTree();
        fake.stub("/wiki/api/v2/databases/d1", new FakeConfluenceServer.Stub(401,
                "{\"code\":401,\"message\":\"Unauthorized; scope does not match\"}", Map.of()));

        PassRecorder.Pass pass = pass(request().setIncludeSecurity(true));

        assertThat(pass.errors()).singleElement().satisfies(error -> {
            assertThat(error.getRef()).isEqualTo(ref("database", "d1"));
            assertThat(Status.fromCodeValue(error.getStatus().getCode()).getCode())
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
            assertThat(error.getStatus().getMessage()).contains("scope does not match")
                    .doesNotContain("token-123");
        });
        // The rest of the space was read, the database and what hangs below it are not deleted.
        assertThat(byLabel(pass)).containsKeys("page 201", "blog_post 300", "whiteboard w1")
                .doesNotContainKey("database d1");
        // A database holds no comments, attachments, labels or properties: only the tree is not whole.
        assertThat(spaceMarker(pass, "100").getEnumeratedKindsList()).containsExactlyInAnyOrder("page",
                "blog_post", "comment", "attachment", "label", "content_property", "space_property");
        assertThat(pass.deleted()).isEmpty();
        assertThat(status("database", "d1")).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(pass.completed().getErrors()).isEqualTo(1);
        Instant retryAt = PASS_START.plus(Duration.ofDays(1));
        Unread.Item database = new Unread.Item("100", "database", "d1");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(PASS_START, Map.of(database, retryAt))));

        // Until the retry is due no pass asks for the database.
        now.set(PASS_START.plus(Duration.ofHours(1)));
        fake.clearRequests();
        PassRecorder.Pass early = pass(request().addAllSince(checkpoint()));
        assertThat(early.completed().getFull()).isFalse();
        assertThat(early.errors()).isEmpty();
        assertThat(fake.requestsTo("/wiki/api/v2/databases/d1")).isEmpty();
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(), Map.of(database, retryAt))));

        // The token has the scope now: the database is read with its data and what is below it.
        now.set(retryAt);
        versionTheTree();
        fake.stub("/wiki/api/v2/databases/d1/direct-children", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"w2\",\"type\":\"whiteboard\",\"title\":\"Sketch\",\"status\":\"current\"}"));
        fake.stub("/wiki/api/v2/whiteboards/w2", "{\"id\":\"w2\",\"type\":\"whiteboard\",\"title\":\"Sketch\","
                + "\"spaceId\":\"100\",\"status\":\"current\",\"parentId\":\"d1\",\"parentType\":\"database\","
                + "\"version\":{\"number\":1,\"createdAt\":\"" + T1 + "\"}}");
        fake.stub("/wiki/api/v2/whiteboards/w2/direct-children", ConfluenceFixtures.emptyListJson());
        PassRecorder.Pass due = pass(request().addAllSince(checkpoint()));
        assertThat(due.errors()).isEmpty();
        assertThat(byLabel(due)).containsKeys("database d1", "database_entry database:d1/entry/row1", "whiteboard w2")
                .doesNotContainKeys("page 200", "folder f1", "whiteboard w1");
        assertThat(checkpoint()).containsExactly(cursor("100", resume(now.get(), Map.of())));
    }

    @Test
    void anAdfNodeTheModelDoesNotNameIsSentAndOnlyABodyThatIsNoAdfIsAnEntityError() throws Exception {
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                adfPage("200", "{\"type\":\"doc\",\"version\":1,\"content\":[{\"type\":\"hologram\","
                        + "\"attrs\":{\"depth\":3}}]}"),
                adfPage("201", "{\"type\":\"doc\",\"version\":1,\"content\":[7]}")));

        PassRecorder.Pass pass = pass(request().setOptions(Any.pack(ExtractOptions.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build())));

        AdfNode node = byLabel(pass).get("page 200").getPayload().unpack(Page.class).getBody().getAtlasDocFormat()
                .getContent(0);
        assertThat(node.getOtherType()).isEqualTo("hologram");
        assertThat(node.getOtherAttrs(0).getKey()).isEqualTo("depth");
        assertThat(byLabel(pass)).containsKeys("blog_post 300", "label page:200/label/l1");
        assertThat(pass.errors()).singleElement().satisfies(error -> {
            assertThat(error.getRef()).isEqualTo(ref("page", "201"));
            assertThat(Status.fromCodeValue(error.getStatus().getCode()).getCode()).isEqualTo(Status.Code.INTERNAL);
            assertThat(error.getStatus().getMessage()).contains("ADF body this connector cannot read");
        });
    }

    @Test
    void aSignInThatIsRefusedOnOneItemStillFailsThePass() {
        fake.stub(PAGES + "/200/labels", new FakeConfluenceServer.Stub(401, "{\"message\":\"expired\"}", Map.of()));

        assertThat(code(request())).isEqualTo(Status.Code.UNAUTHENTICATED);
    }

    // ======================================================================
    // THROUGH THE LEDGER
    // ======================================================================

    @Test
    void theLedgerHoldsTheSiteAfterOnePassAndASecondPassWritesNothing() {
        PassRecorder.Pass first = pass(request().setIncludeSecurity(true));

        assertThat(first.written()).isEqualTo(35);
        assertThat(first.replayed()).isZero();
        assertThat(first.deleted()).isEmpty();
        assertThat(live("page")).containsExactlyInAnyOrder("200", "201");
        assertThat(live("space")).containsExactly("100");
        assertThat(platform.ledger().listAssets(ListAssetsRequest.newBuilder().setConnectionId(connectionId)
                .setScope(ref("space", "100")).setPageSize(100).build()).getAssetsCount())
                .as("every row of the space carries it as its scope").isEqualTo(30);
        assertThat(platform.ledger().listAssets(ListAssetsRequest.newBuilder().setConnectionId(connectionId)
                .setAccessControl(ref("access_chain", "page:200/access")).setPageSize(100).build())
                .getAssetsList()).extracting(asset -> asset.getRef().getKind() + " " + asset.getRef().getNativeId())
                .containsExactlyInAnyOrder("page 200", "comment c1", "comment c2", "attachment a1",
                        "label page:200/label/l1", "content_property page:200/property/p1");
        assertThat(checkpoint()).containsExactly(cursor("100", PASS_CURSOR));

        now.set(PASS_START.plus(Duration.ofHours(1)));
        PassRecorder.Pass second = pass(request().setIncludeSecurity(true));

        assertThat(second.changes()).hasSize(35);
        assertThat(second.written()).isZero();
        assertThat(second.replayed()).isEqualTo(35);
        assertThat(second.accessWritten()).isZero();
        assertThat(second.deleted()).isEmpty();
    }

    @Test
    void aFullPassDeletesWhatASpaceNoLongerListsAndWritesOnlyWhatChanged() {
        pass(request().setIncludeSecurity(true));

        // The child page is gone; the first page has a new title and is no longer restricted.
        now.set(PASS_START.plus(Duration.ofHours(1)));
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design Doc v2", T2.plus(Duration.ofDays(20)).toString())));
        fake.stub("/wiki/api/v2/pages/200/restriction-state", "{\"state\":\"OPEN\"}");
        PassRecorder.Pass second = pass(request().setIncludeSecurity(true));

        assertThat(second.deleted()).extracting(gone -> gone.getKind() + " " + gone.getNativeId())
                .containsExactlyInAnyOrder("page 201", "restriction_state page:201/restriction-state",
                        "access_chain page:201/access");
        assertThat(status("page", "201")).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(live("page")).containsExactly("200");
        assertThat(second.written()).as("the page, its restriction state and its access chain").isEqualTo(3);
        assertThat(platform.ledger().getAsset(GetAssetRequest.newBuilder().setRef(ref("page", "200")).build())
                .getAsset().getTitle()).isEqualTo("Design Doc v2");
        assertThat(status("comment", "c1")).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);

        // A pass of the pages alone reconciles the pages alone.
        now.set(PASS_START.plus(Duration.ofHours(2)));
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null));
        PassRecorder.Pass third = pass(request().addKinds("page"));
        assertThat(third.deleted()).extracting(EntityRef::getKind).contains("page");
        assertThat(live("page")).isEmpty();
        assertThat(live("blog_post")).containsExactly("300");
        assertThat(live("space")).containsExactly("100");
    }

    @Test
    void aFullPassDeletesACommentThatIsGone() {
        pass(request());
        assertThat(live("comment")).containsExactlyInAnyOrder("c1", "c2");

        now.set(PASS_START.plus(Duration.ofHours(1)));
        fake.stub(PAGES + "/200/footer-comments", ConfluenceFixtures.emptyListJson());
        PassRecorder.Pass second = pass(request());

        assertThat(second.deleted()).containsExactly(ref("comment", "c1"));
        assertThat(live("comment")).containsExactly("c2");
    }

    @Test
    void aPassThatReadsEveryGroupDeletesAGroupAndAMemberThatAreGone() {
        fake.stub("/wiki/rest/api/group", GROUPS.formatted("{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"},"
                + "{\"type\":\"group\",\"name\":\"guests\",\"id\":\"g2\"}"));
        fake.stub("/wiki/rest/api/group/g1/membersByGroupId", MEMBERS.formatted(member("m1") + "," + member("m2")));
        fake.stub("/wiki/rest/api/group/g2/membersByGroupId", MEMBERS.formatted(member("m2")));
        pass(request().setIncludeSecurity(true));
        assertThat(live("group")).containsExactlyInAnyOrder("g1", "g2");
        assertThat(live("group_member")).containsExactlyInAnyOrder("group:g1/member/m1", "group:g1/member/m2",
                "group:g2/member/m2");

        // One member left the first group and the second group is gone; a pass from a cursor finds both.
        now.set(PASS_START.plus(Duration.ofHours(1)));
        fake.stub("/wiki/rest/api/group", GROUPS.formatted("{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"}"));
        fake.stub("/wiki/rest/api/group/g1/membersByGroupId", MEMBERS.formatted(member("m1")));
        PassRecorder.Pass second = pass(request().setIncludeSecurity(true).addAllSince(checkpoint()));

        assertThat(second.completed().getFull()).isFalse();
        assertThat(connectionMarker(second).getEnumeratedKindsList()).containsExactly("space", "group", "group_member");
        assertThat(second.deleted()).containsExactlyInAnyOrder(ref("group", "g2"),
                ref("group_member", "group:g1/member/m2"), ref("group_member", "group:g2/member/m2"));
    }

    @Test
    void aGroupThatCouldNotBeReadLeavesTheMembersOrTheGroupsNotListed() {
        fake.stub(SPACES + "/100/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"sp-1\",\"principal\":{\"type\":\"group\",\"id\":\"g1\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}",
                "{\"id\":\"sp-2\",\"principal\":{\"type\":\"group\",\"id\":\"g9\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}"));
        FakeConfluenceServer.Stub refused = new FakeConfluenceServer.Stub(403, "{}", Map.of());

        // A permission can name a group that is gone.
        fake.stub("/wiki/rest/api/group/by-id", new FakeConfluenceServer.Stub(404, "{}", Map.of()));
        assertThat(connectionMarker(pass(request().setIncludeSecurity(true))).getEnumeratedKindsList())
                .containsExactly("space", "group", "group_member");
        fake.stub("/wiki/rest/api/group/by-id", refused);
        assertThat(connectionMarker(pass(request().setIncludeSecurity(true))).getEnumeratedKindsList())
                .containsExactly("space", "group");
        fake.stub("/wiki/rest/api/group/by-id", new FakeConfluenceServer.Stub(404, "{}", Map.of()));
        fake.stub("/wiki/rest/api/group/g1/membersByGroupId", refused);
        PassRecorder.Pass members = pass(request().setIncludeSecurity(true));
        assertThat(connectionMarker(members).getEnumeratedKindsList()).containsExactly("space", "group");
        assertThat(members.deleted()).isEmpty();
        fake.stub("/wiki/rest/api/group", refused);
        assertThat(connectionMarker(pass(request().setIncludeSecurity(true))).getEnumeratedKindsList())
                .containsExactly("space");

        // Without the permissions of every space, a group only a permission names may be missing.
        EngSite.stub(fake, spaces);
        spaces.removeLast();
        assertThat(connectionMarker(pass(request())).getEnumeratedKindsList()).containsExactly("space");
        assertThat(connectionMarker(pass(request().setIncludeSecurity(true).addScope(ref("space", "100"))))
                .getEnumeratedKindsList()).isEmpty();
        assertThat(connectionMarker(pass(request().setIncludeSecurity(true).addKinds("group_member")))
                .getEnumeratedKindsList()).containsExactly("group_member");
    }

    @Test
    void aSpaceOneListingLeavesOutIsNotDeletedUntilTheSiteConfirmsIt() {
        String[] operations = {"101", "OPS", "Operations"};
        spaces.add(operations);
        pass(request());
        assertThat(live("space")).containsExactlyInAnyOrder("100", "101");

        // The space is missing from the listing the pass starts with and is back while the pass runs.
        now.set(PASS_START.plus(Duration.ofHours(1)));
        spaces.remove(operations);
        fake.when("GET", PAGES, () -> {
            if (!spaces.contains(operations)) {
                spaces.add(operations);
            }
        });
        PassRecorder.Pass second = pass(request());
        assertThat(connectionMarker(second).getEnumeratedKindsList()).isEmpty();
        assertThat(second.deleted()).isEmpty();

        // A listing that cannot be repeated confirms nothing.
        spaces.remove(operations);
        fake.when("GET", PAGES, () -> fake.intercept(request -> request.path().equals(SPACES)
                ? new FakeConfluenceServer.Stub(500, "{}", Map.of()) : null));
        PassRecorder.Pass third = pass(request().setOptions(Any.pack(ExtractOptions.getDefaultInstance())));
        assertThat(connectionMarker(third).getEnumeratedKindsList()).isEmpty();
        assertThat(third.deleted()).isEmpty();

        // Both listings leave it out: it is gone, with what is in it.
        fake.when("GET", PAGES, () -> {
        });
        spaces.clear();
        EngSite.stub(fake, spaces);
        PassRecorder.Pass fourth = pass(request());
        assertThat(connectionMarker(fourth).getEnumeratedKindsList()).containsExactly("space");
        assertThat(fourth.deleted()).containsExactly(ref("space", "101"));
    }

    @Test
    void aSpaceCreatedWhileThePassRunsDoesNotKeepAGoneSpace() {
        String[] operations = {"101", "OPS", "Operations"};
        spaces.add(operations);
        now.set(Instant.parse("2024-01-01T00:00:00Z")); // before the spaces of the fixtures were created
        pass(request());

        now.set(Instant.parse("2024-01-01T01:00:00Z"));
        spaces.remove(operations);
        fake.when("GET", PAGES, () -> {
            if (spaces.size() == 1) {
                spaces.add(new String[] {"102", "NEW", "New"});
            }
        });
        PassRecorder.Pass second = pass(request());

        assertThat(connectionMarker(second).getEnumeratedKindsList()).containsExactly("space");
        assertThat(second.deleted()).containsExactly(ref("space", "101"));
    }

    @Test
    void aSpaceWithACursorThatTheListingLeavesOutIsReadById() {
        spaces.add(new String[] {"101", "OPS", "Operations"});
        pass(request());
        now.set(PASS_START.plus(Duration.ofHours(1)));
        spaces.removeLast();
        spaces.add(new String[] {"101", "OPS", "Operations", "not listed"});

        PassRecorder.Pass second = pass(request().addAllSince(checkpoint()));

        assertThat(second.scopes()).extracting(marker -> marker.getScope().getNativeId())
                .containsExactly("100", "101", "");
        assertThat(connectionMarker(second).getEnumeratedKindsList()).containsExactly("space");
        assertThat(second.deleted()).isEmpty();
        assertThat(live("space")).containsExactlyInAnyOrder("100", "101");
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    /** Puts one more page first in the ENG page list, with nothing under it. */
    private void addPage(String id, String title, Instant modified) {
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson(id, "100", title, modified.toString()),
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString()), EngSite.childPage()));
        EngSite.stubEmptyChildren(fake, "pages/" + id);
    }

    /** A page of the ENG space whose body is an ADF text. */
    private static String adfPage(String id, String adf) throws IOException {
        ObjectNode page = (ObjectNode) JSON.readTree(ConfluenceFixtures.pageJson(id, "100", "Page " + id, T2.toString()));
        page.putObject("body").putObject("atlas_doc_format").put("representation", "atlas_doc_format")
                .put("value", adf);
        return JSON.writeValueAsString(page);
    }

    private ConnectorSettings.Builder settings() {
        return ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai");
    }

    /** An Extract request of the test's connection, with the context the catalog resolves. */
    private ExtractRequest.Builder request() {
        return ExtractRequest.newBuilder().setConnection(platform.context(connectionId));
    }

    /** Runs one pass and records it in the ledger. */
    private PassRecorder.Pass pass(ExtractRequest.Builder request) {
        return recorder.record(connectionId, platform.connector().extract(request.build()));
    }

    private Status.Code code(ExtractRequest.Builder request) {
        try {
            platform.connector().extract(request.build()).forEachRemaining(event -> {
            });
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        }
        return Status.Code.OK;
    }

    private EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("confluence").setConnectionId(connectionId)
                .setKind(kind).setNativeId(nativeId).build();
    }

    /** One member of a group as {@code membersByGroupId} lists it. */
    private static String member(String accountId) {
        return "{\"accountId\":\"" + accountId + "\",\"accountType\":\"atlassian\",\"displayName\":\"" + accountId
                + "\"}";
    }

    /** Gives the tree below the first page versions, so that a pass from a cursor leaves it out unless it must not. */
    private void versionTheTree() {
        String[][] items = {{"folders", "f1", "folder", "page", "200"}, {"whiteboards", "w1", "whiteboard", "folder", "f1"},
                {"embeds", "e1", "embed", "folder", "f1"}, {"databases", "d1", "database", "page", "200"}};
        for (String[] item : items) {
            fake.stub("/wiki/api/v2/" + item[0] + "/" + item[1], "{\"id\":\"" + item[1] + "\",\"type\":\"" + item[2]
                    + "\",\"title\":\"" + item[1] + "\",\"spaceId\":\"100\",\"status\":\"current\",\"parentId\":\""
                    + item[4] + "\",\"parentType\":\"" + item[3] + "\",\"version\":{\"number\":1,\"createdAt\":\"" + T1
                    + "\"}}");
        }
    }

    /** The cursor of a space after a pass that began at {@code began} and left {@code unread}. */
    private static String resume(Instant began, Map<Unread.Item, Instant> unread) {
        return SpaceCursors.encode(ProtoTime.timestamp(began.minus(ConfluenceCrawler.CURSOR_OVERLAP)), unread,
                ByteString.EMPTY);
    }

    private ScopeCursor cursor(String spaceId, String cursor) {
        return ScopeCursor.newBuilder().setScope(ref("space", spaceId)).setCursor(cursor).build();
    }

    /** The cursors of the checkpoint the ledger holds for the connection. */
    private List<ScopeCursor> checkpoint() {
        return platform.ledger().getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(connectionId).build()).getCheckpoint().getCursorsList();
    }

    /** The native ids of the rows of a kind the ledger holds that are not deleted. */
    private List<String> live(String kind) {
        return platform.ledger().listAssets(ListAssetsRequest.newBuilder().setConnectionId(connectionId)
                .addKinds(kind).setPageSize(100).build()).getAssetsList().stream()
                .filter(asset -> asset.getStatus() != AssetStatus.ASSET_STATUS_DELETED)
                .map(asset -> asset.getRef().getNativeId()).toList();
    }

    private AssetStatus status(String kind, String nativeId) {
        return platform.ledger().getAsset(GetAssetRequest.newBuilder().setRef(ref(kind, nativeId)).build())
                .getAsset().getStatus();
    }

    private static ScopeCompleted spaceMarker(PassRecorder.Pass pass, String spaceId) {
        return pass.scopes().stream().filter(marker -> marker.getScope().getNativeId().equals(spaceId))
                .findFirst().orElseThrow(() -> new AssertionError("no marker of space " + spaceId));
    }

    private static ScopeCompleted connectionMarker(PassRecorder.Pass pass) {
        List<ScopeCompleted> markers = pass.scopes().stream().filter(marker -> !marker.hasScope()).toList();
        assertThat(markers).as("one connection-level marker").hasSize(1);
        assertThat(pass.scopes().getLast()).isEqualTo(markers.getFirst());
        return markers.getFirst();
    }

    /** The upserts of a pass by kind and native id; each is sent once. */
    private static Map<String, Entity> byLabel(PassRecorder.Pass pass) {
        Map<String, Entity> sent = new LinkedHashMap<>();
        for (Entity entity : pass.entities()) {
            assertThat(sent.put(label(entity), entity)).as(label(entity) + " is sent once").isNull();
        }
        return sent;
    }

    private static String label(Entity entity) {
        return entity.getRef().getKind() + " " + entity.getRef().getNativeId();
    }

    private static String withParents(Entity entity) {
        return label(entity) + " <- " + entity.getParentsList().stream()
                .map(parent -> parent.getKind() + " " + parent.getNativeId()).toList();
    }

    /** An entity's access as its completeness and the controls it names. */
    private static String access(Entity entity) {
        assertThat(entity.hasAccess()).as(label(entity) + " has access").isTrue();
        assertThat(entity.getAccess().getAllOfCount()).isZero();
        String completeness = entity.getAccess().getCompleteness() == AclCompleteness.ACL_COMPLETENESS_COMPLETE
                ? "COMPLETE" : entity.getAccess().getCompleteness() == AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE
                        ? "UNAVAILABLE" : "UNSPECIFIED";
        return completeness + " " + entity.getAccess().getControlsList().stream()
                .map(control -> control.getKind() + " " + control.getNativeId()).toList();
    }

    @SafeVarargs
    private static List<String> join(List<String>... lists) {
        List<String> all = new ArrayList<>();
        for (List<String> one : lists) {
            all.addAll(one);
        }
        return all;
    }

    private static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }

}
