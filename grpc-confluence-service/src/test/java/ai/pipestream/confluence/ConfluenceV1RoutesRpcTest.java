package ai.pipestream.confluence;

import ai.pipestream.confluence.FakeConfluenceServer.RecordedRequest;
import ai.pipestream.confluence.FakeConfluenceServer.Stub;
import ai.pipestream.confluence.v1.*;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The rpcs served by REST v1 content state, space, version, group picker and task routes. */
class ConfluenceV1RoutesRpcTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ContentState REVIEW = ContentState.newBuilder().setId(17).setName("In review")
            .setColor("#2684ff").build();
    private static final String REVIEW_JSON = "{\"id\":17,\"name\":\"In review\",\"color\":\"#2684ff\"}";

    private FakeConfluenceServer fake;
    private Server server;
    private ManagedChannel channel;
    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl()).email("bot@pipestream.ai").apiToken("token-123").build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        server = InProcessServerBuilder.forName("confluence-v1-routes-test")
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(config, client)
                        .build())
                .build().start();
        channel = InProcessChannelBuilder.forName("confluence-v1-routes-test").build();
        stub = ConfluenceServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stopStack() {
        channel.shutdownNow();
        server.shutdownNow();
        fake.close();
    }

    // ======================================================================
    // CONTENT STATES
    // ======================================================================

    @Test
    void contentStateIsReadFromTheVersionAskedFor() {
        fake.stub("/wiki/rest/api/content/501/state", "{\"contentState\":" + REVIEW_JSON
                + ",\"lastUpdated\":\"2026-12-01T10:00:00.000Z\"}");

        ContentStateAssignment current = stub.getContentState(GetContentStateRequest.newBuilder()
                .setContentId("501").build()).getAssignment();
        assertThat(current).isEqualTo(ContentStateAssignment.newBuilder().setState(REVIEW)
                .setLastUpdated("2026-12-01T10:00:00.000Z").build());
        assertThat(fake.lastTo("/wiki/rest/api/content/501/state").params()).isEmpty();

        stub.getContentState(GetContentStateRequest.newBuilder().setContentId("501")
                .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_ARCHIVED).build());
        assertThat(fake.lastTo("/wiki/rest/api/content/501/state").params())
                .containsOnly(Map.entry("status", "archived"));
    }

    @Test
    void contentWithoutAStateAnswersNoState() {
        fake.stub("/wiki/rest/api/content/501/state", "{\"contentState\":null,\"lastUpdated\":null}");

        ContentStateAssignment none = stub.getContentState(GetContentStateRequest.newBuilder()
                .setContentId("501").build()).getAssignment();

        assertThat(none.hasState()).isFalse();
        assertThat(none.getLastUpdated()).isEmpty();
    }

    @Test
    void aStateIsSetByIdOrByNameAndColor() throws Exception {
        fake.stub("PUT", "/wiki/rest/api/content/501/state", 200, "{\"contentState\":" + REVIEW_JSON
                + ",\"lastUpdated\":\"2026-12-01T10:00:00.000Z\"}");

        ContentStateAssignment set = stub.setContentState(SetContentStateRequest.newBuilder()
                .setContentId("501").setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT)
                .setStateId(0).build()).getAssignment();
        assertThat(set.getState()).isEqualTo(REVIEW);
        RecordedRequest byId = fake.lastTo("PUT", "/wiki/rest/api/content/501/state");
        assertThat(byId.params()).containsOnly(Map.entry("status", "current"));
        assertThat(JSON.readTree(byId.body())).isEqualTo(JSON.readTree("{\"id\":0}"));

        stub.setContentState(SetContentStateRequest.newBuilder().setContentId("501")
                .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_DRAFT)
                .setNewState(ContentStateInput.newBuilder().setName("In review").setColor("#2684ff"))
                .build());
        RecordedRequest byName = fake.lastTo("PUT", "/wiki/rest/api/content/501/state");
        assertThat(byName.params()).containsOnly(Map.entry("status", "draft"));
        assertThat(JSON.readTree(byName.body()))
                .isEqualTo(JSON.readTree("{\"name\":\"In review\",\"color\":\"#2684ff\"}"));
    }

    @Test
    void aStateIsRemovedWithOrWithoutAStatus() {
        fake.stub("DELETE", "/wiki/rest/api/content/501/state", 200,
                "{\"lastUpdated\":\"2026-12-01T10:00:00.000Z\"}");

        ContentStateAssignment removed = stub.removeContentState(RemoveContentStateRequest
                .newBuilder().setContentId("501")
                .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT).build()).getAssignment();
        assertThat(removed.hasState()).isFalse();
        assertThat(removed.getLastUpdated()).isEqualTo("2026-12-01T10:00:00.000Z");
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/content/501/state").params())
                .containsOnly(Map.entry("status", "current"));

        stub.removeContentState(RemoveContentStateRequest.newBuilder().setContentId("501")
                .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_DRAFT).build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/content/501/state").params())
                .containsOnly(Map.entry("status", "draft"));
    }

    @Test
    void contentStateWritesRefuseWhatTheRouteDoesNotTake() {
        List<Runnable> calls = List.of(
                () -> stub.setContentState(SetContentStateRequest.newBuilder().setContentId("501")
                        .setStateId(1).build()),
                () -> stub.setContentState(SetContentStateRequest.newBuilder().setContentId("501")
                        .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_ARCHIVED).setStateId(1).build()),
                () -> stub.setContentState(SetContentStateRequest.newBuilder().setContentId("501")
                        .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT).build()),
                () -> stub.setContentState(SetContentStateRequest.newBuilder().setContentId("501")
                        .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT)
                        .setNewState(ContentStateInput.newBuilder().setName("x")).build()),
                () -> stub.removeContentState(RemoveContentStateRequest.newBuilder().setContentId("501")
                        .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_ARCHIVED).build()),
                () -> stub.removeContentState(RemoveContentStateRequest.newBuilder().setContentId("501")
                        .build()),
                () -> stub.getContentState(GetContentStateRequest.getDefaultInstance()));
        for (Runnable call : calls) {
            assertInvalid(call);
        }
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void availableCustomAndSpaceStatesAreRead() {
        fake.stub("/wiki/rest/api/content/501/state/available", "{\"spaceContentStates\":["
                + REVIEW_JSON + "],\"customContentStates\":[{\"id\":90,\"name\":\"Mine\","
                + "\"color\":\"#ff7452\"}]}");
        fake.stub("/wiki/rest/api/content-states", "[" + REVIEW_JSON + "]");
        fake.stub("/wiki/rest/api/space/DOCS/state", "[" + REVIEW_JSON + "," + REVIEW_JSON + "]");
        fake.stub("/wiki/rest/api/space/DOCS/state/settings", "{\"contentStatesAllowed\":true,"
                + "\"customContentStatesAllowed\":false,\"spaceContentStatesAllowed\":true,"
                + "\"spaceContentStates\":[" + REVIEW_JSON + "]}");

        GetAvailableContentStatesResponse available = stub.getAvailableContentStates(
                GetAvailableContentStatesRequest.newBuilder().setContentId("501").build());
        assertThat(available.getSpaceContentStatesList()).containsExactly(REVIEW);
        assertThat(available.getCustomContentStatesList()).extracting(ContentState::getName)
                .containsExactly("Mine");
        assertThat(drain(stub.listCustomContentStates(
                ListCustomContentStatesRequest.getDefaultInstance())))
                .extracting(ListCustomContentStatesResponse::getState).containsExactly(REVIEW);
        assertThat(drain(stub.listSpaceContentStates(ListSpaceContentStatesRequest.newBuilder()
                .setSpaceKey("DOCS").build()))).hasSize(2);
        assertThat(stub.getContentStateSettings(GetContentStateSettingsRequest.newBuilder()
                .setSpaceKey("DOCS").build()).getSettings()).isEqualTo(ContentStateSettings.newBuilder()
                .setContentStatesAllowed(true).setSpaceContentStatesAllowed(true)
                .addSpaceContentStates(REVIEW).build());
    }

    @Test
    void aStateListThatIsNotAnArrayFailsTheCall() {
        fake.stub("/wiki/rest/api/content-states", "{\"message\":\"nope\"}");

        assertThatThrownBy(() -> drain(stub.listCustomContentStates(
                ListCustomContentStatesRequest.getDefaultInstance())))
                .isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void contentWithAStateIsPagedByTheLimitConfluenceApplied() {
        fake.intercept(request -> {
            if (!request.path().equals("/wiki/rest/api/space/DOCS/state/content")) {
                return null;
            }
            String start = request.params().get("start");
            String results = switch (start) {
                case "0" -> "{\"id\":\"1\",\"type\":\"page\",\"title\":\"One\"},"
                        + "{\"id\":\"2\",\"type\":\"page\",\"title\":\"Two\"}";
                case "2" -> "{\"id\":\"3\",\"type\":\"page\",\"title\":\"Three\"}";
                default -> throw new AssertionError("unexpected start " + start);
            };
            return new Stub(200, "{\"results\":[" + results + "],\"start\":" + start
                    + ",\"limit\":2,\"size\":2}", Map.of());
        });

        List<ListContentWithStateResponse> listed = drain(stub.listContentWithState(
                ListContentWithStateRequest.newBuilder().setSpaceKey("DOCS").setStateId(17)
                        .setPageSize(50)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_SPACE)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_BODY_STORAGE)
                        .build()));

        assertThat(listed).extracting(r -> r.getContent().getTitle())
                .containsExactly("One", "Two", "Three");
        List<RecordedRequest> requests = fake.requestsTo("/wiki/rest/api/space/DOCS/state/content");
        assertThat(requests).hasSize(2);
        assertThat(requests.getFirst().params()).containsOnly(Map.entry("expand", "space,body.storage"),
                Map.entry("limit", "50"), Map.entry("start", "0"), Map.entry("state-id", "17"));
    }

    @Test
    void contentWithAStateStopsAtMaxResultsAndRefusesBadPaging() {
        fake.stub("/wiki/rest/api/space/DOCS/state/content", "{\"results\":["
                + "{\"id\":\"1\",\"type\":\"page\"},{\"id\":\"2\",\"type\":\"page\"}],"
                + "\"start\":0,\"limit\":2,\"size\":2}");

        assertThat(drain(stub.listContentWithState(ListContentWithStateRequest.newBuilder()
                .setSpaceKey("DOCS").setMaxResults(1).build()))).hasSize(1);
        assertThat(fake.lastTo("/wiki/rest/api/space/DOCS/state/content").params())
                .containsEntry("limit", "25").containsEntry("state-id", "0");

        fake.clearRequests();
        assertInvalid(() -> drain(stub.listContentWithState(ListContentWithStateRequest.newBuilder()
                .setSpaceKey("DOCS").setPageSize(-1).build())));
        assertInvalid(() -> drain(stub.listContentWithState(ListContentWithStateRequest.newBuilder()
                .setSpaceKey("DOCS").setPageSize(26)
                .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_BODY_EXPORT_VIEW).build())));
        assertInvalid(() -> drain(stub.listContentWithState(ListContentWithStateRequest.newBuilder()
                .setSpaceKey("DOCS").setStateId(-1).build())));
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // SPACES
    // ======================================================================

    @Test
    void spaceSettingsAreReadAndUpdated() throws Exception {
        String settings = "{\"routeOverrideEnabled\":true,\"editor\":{\"page\":\"v2\","
                + "\"blogpost\":\"v2\",\"default\":\"v1\"},\"contentMode\":\"compact\",\"_links\":{}}";
        fake.stub("/wiki/rest/api/space/DOCS/settings", settings);
        fake.stub("PUT", "/wiki/rest/api/space/DOCS/settings", 200, settings);
        SpaceSettings expected = SpaceSettings.newBuilder().setSpaceKey("DOCS")
                .setRouteOverrideEnabled(true)
                .setEditor(SpaceEditorSettings.newBuilder().setPage("v2").setBlogPost("v2")
                        .setDefaultEditor("v1"))
                .setContentMode(SpaceContentMode.SPACE_CONTENT_MODE_COMPACT).build();

        assertThat(stub.getSpaceSettings(GetSpaceSettingsRequest.newBuilder().setSpaceKey("DOCS")
                .build()).getSettings()).isEqualTo(expected);
        assertThat(stub.updateSpaceSettings(UpdateSpaceSettingsRequest.newBuilder()
                .setSpaceKey("DOCS").setRouteOverrideEnabled(false)
                .setContentMode(SpaceContentMode.SPACE_CONTENT_MODE_COMPACT).build()).getSettings())
                .isEqualTo(expected);
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/space/DOCS/settings").body()))
                .isEqualTo(JSON.readTree("{\"routeOverrideEnabled\":false,\"contentMode\":\"compact\"}"));

        fake.clearRequests();
        assertInvalid(() -> stub.updateSpaceSettings(UpdateSpaceSettingsRequest.newBuilder()
                .setSpaceKey("DOCS").build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void updateSpaceSendsOnlyWhatIsSetAndReturnsTheSpace() throws Exception {
        fake.stub("PUT", "/wiki/rest/api/space/DOCS", 200, "{\"id\":98765,\"key\":\"DOCS\","
                + "\"name\":\"Docs\",\"type\":\"global\",\"status\":\"current\",\"alias\":\"DOCS\","
                + "\"description\":{\"plain\":{\"value\":\"All docs\",\"representation\":\"plain\"}},"
                + "\"homepage\":{\"id\":\"4242\"},\"_links\":{\"webui\":\"/spaces/DOCS\"}}");

        Space space = stub.updateSpace(UpdateSpaceRequest.newBuilder().setSpaceKey("DOCS")
                .setName("Docs").setDescription("").setHomepageId("4242").build()).getSpace();

        assertThat(space.getId()).isEqualTo("98765");
        assertThat(space.getKey()).isEqualTo("DOCS");
        assertThat(space.getType()).isEqualTo(SpaceType.SPACE_TYPE_GLOBAL);
        assertThat(space.getStatus()).isEqualTo(SpaceStatus.SPACE_STATUS_CURRENT);
        assertThat(space.getHomepageId()).isEqualTo("4242");
        assertThat(space.getDescription().getPlain().getValue()).isEqualTo("All docs");
        assertThat(space.getWebUrl()).endsWith("/wiki/spaces/DOCS");
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/space/DOCS").body()))
                .isEqualTo(JSON.readTree("{\"name\":\"Docs\",\"description\":{\"plain\":{\"value\":\"\","
                        + "\"representation\":\"plain\"}},\"homepage\":{\"id\":\"4242\"}}"));

        stub.updateSpace(UpdateSpaceRequest.newBuilder().setSpaceKey("DOCS")
                .setType(SpaceType.SPACE_TYPE_KNOWLEDGE_BASE).setStatus(SpaceStatus.SPACE_STATUS_ARCHIVED)
                .build());
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/space/DOCS").body()))
                .isEqualTo(JSON.readTree("{\"type\":\"knowledge_base\",\"status\":\"archived\"}"));

        stub.updateSpace(UpdateSpaceRequest.newBuilder().setSpaceKey("DOCS").setHomepageId("").build());
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/space/DOCS").body()))
                .isEqualTo(JSON.readTree("{\"homepage\":null}"));

        fake.clearRequests();
        assertInvalid(() -> stub.updateSpace(UpdateSpaceRequest.newBuilder().setSpaceKey("DOCS").build()));
        assertInvalid(() -> stub.updateSpace(UpdateSpaceRequest.newBuilder().setName("x").build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void spaceLabelsAreAddedAndRemoved() throws Exception {
        fake.stub("POST", "/wiki/rest/api/space/DOCS/label", 200, "{\"results\":[{\"prefix\":\"team\","
                + "\"name\":\"handbook\",\"id\":\"31\",\"label\":\"team:handbook\"}],\"size\":1}");
        fake.stub("DELETE", "/wiki/rest/api/space/DOCS/label", 204, "");

        List<Label> labels = stub.addSpaceLabels(AddSpaceLabelsRequest.newBuilder().setSpaceKey("DOCS")
                .addLabels(LabelInput.newBuilder().setPrefix(LabelPrefix.LABEL_PREFIX_TEAM)
                        .setName("handbook"))
                .addLabels(LabelInput.newBuilder().setName("faq")).build())
                .getLabelsList();
        assertThat(labels).containsExactly(Label.newBuilder().setId("31").setName("handbook")
                .setPrefix("team").build());
        assertThat(JSON.readTree(fake.lastTo("POST", "/wiki/rest/api/space/DOCS/label").body()))
                .isEqualTo(JSON.readTree("[{\"prefix\":\"team\",\"name\":\"handbook\"},"
                        + "{\"prefix\":\"global\",\"name\":\"faq\"}]"));

        stub.removeSpaceLabel(RemoveSpaceLabelRequest.newBuilder().setSpaceKey("DOCS")
                .setName("handbook").build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/space/DOCS/label").params())
                .containsOnly(Map.entry("name", "handbook"));
        stub.removeSpaceLabel(RemoveSpaceLabelRequest.newBuilder().setSpaceKey("DOCS")
                .setName("handbook").setPrefix(LabelPrefix.LABEL_PREFIX_TEAM).build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/space/DOCS/label").params())
                .containsOnly(Map.entry("name", "handbook"), Map.entry("prefix", "team"));

        fake.clearRequests();
        assertInvalid(() -> stub.addSpaceLabels(AddSpaceLabelsRequest.newBuilder().setSpaceKey("DOCS")
                .build()));
        assertInvalid(() -> stub.addSpaceLabels(AddSpaceLabelsRequest.newBuilder().setSpaceKey("DOCS")
                .addLabels(LabelInput.newBuilder().setPrefix(LabelPrefix.LABEL_PREFIX_TEAM)).build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void classicSpacePermissionsAreAddedAndRemoved() throws Exception {
        fake.stub("POST", "/wiki/rest/api/space/DOCS/permission", 200, "{\"id\":5501,"
                + "\"subject\":{\"type\":\"group\",\"identifier\":\"g-1\"},"
                + "\"operation\":{\"key\":\"read\",\"target\":\"space\"},\"_links\":{}}");
        fake.stub("DELETE", "/wiki/rest/api/space/DOCS/permission/5501", 204, "");
        SpacePermissionPrincipal group = SpacePermissionPrincipal.newBuilder()
                .setType(SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_GROUP)
                .setId("g-1").build();
        SpacePermissionOperation read = SpacePermissionOperation.newBuilder()
                .setKey(SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_READ)
                .setTargetType(SpacePermissionOperationTargetType
                        .SPACE_PERMISSION_OPERATION_TARGET_TYPE_SPACE).build();

        SpacePermissionAssignment made = stub.addSpacePermission(AddSpacePermissionRequest
                .newBuilder().setSpaceKey("DOCS").setPrincipal(group).setOperation(read).build())
                .getPermission();
        assertThat(made).isEqualTo(SpacePermissionAssignment.newBuilder().setId("5501")
                .setPrincipal(group).setOperation(read).build());
        assertThat(JSON.readTree(fake.lastTo("POST", "/wiki/rest/api/space/DOCS/permission").body()))
                .isEqualTo(JSON.readTree("{\"subject\":{\"type\":\"group\",\"identifier\":\"g-1\"},"
                        + "\"operation\":{\"key\":\"read\",\"target\":\"space\"}}"));

        stub.removeSpacePermission(RemoveSpacePermissionRequest.newBuilder().setSpaceKey("DOCS")
                .setPermissionId(made.getId()).build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/space/DOCS/permission/5501")).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> stub.addSpacePermission(AddSpacePermissionRequest.newBuilder()
                .setSpaceKey("DOCS").setOperation(read).setPrincipal(group.toBuilder().setType(
                        SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_ROLE)).build()));
        assertInvalid(() -> stub.addSpacePermission(AddSpacePermissionRequest.newBuilder()
                .setSpaceKey("DOCS").setPrincipal(group).build()));
        assertInvalid(() -> stub.removeSpacePermission(RemoveSpacePermissionRequest.newBuilder()
                .setSpaceKey("DOCS").build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void customContentPermissionsCarryEachOperation() throws Exception {
        fake.stub("POST", "/wiki/rest/api/space/DOCS/permission/custom-content", 200, "");

        stub.setSpaceCustomContentPermissions(SetSpaceCustomContentPermissionsRequest.newBuilder()
                .setSpaceKey("DOCS")
                .setPrincipal(SpacePermissionPrincipal.newBuilder()
                        .setType(SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_USER)
                        .setId("712020:abc"))
                .addOperations(SpaceCustomContentPermission.newBuilder()
                        .setKey(SpaceCustomContentOperation.SPACE_CUSTOM_CONTENT_OPERATION_READ)
                        .setTarget("ac:app:note").setAccess(true))
                .addOperations(SpaceCustomContentPermission.newBuilder()
                        .setKey(SpaceCustomContentOperation.SPACE_CUSTOM_CONTENT_OPERATION_DELETE)
                        .setTarget("ac:app:note"))
                .build());

        assertThat(JSON.readTree(fake.lastTo("POST",
                "/wiki/rest/api/space/DOCS/permission/custom-content").body()))
                .isEqualTo(JSON.readTree("{\"subject\":{\"type\":\"user\",\"identifier\":\"712020:abc\"},"
                        + "\"operations\":[{\"key\":\"read\",\"target\":\"ac:app:note\",\"access\":true},"
                        + "{\"key\":\"delete\",\"target\":\"ac:app:note\",\"access\":false}]}"));
    }

    // ======================================================================
    // PAGE TREE, VERSIONS, ATTACHMENT PROPERTIES
    // ======================================================================

    @Test
    void movePageNamesThePositionAndTheTarget() {
        fake.stub("PUT", "/wiki/rest/api/content/501/move/append/700", 200, "{\"pageId\":\"501\"}");
        fake.stub("PUT", "/wiki/rest/api/content/501/move/after/700", 200, "{\"pageId\":501}");

        assertThat(stub.movePage(MovePageRequest.newBuilder().setPageId("501")
                .setPosition(MovePagePosition.MOVE_PAGE_POSITION_APPEND).setTargetId("700").build())
                .getPageId()).isEqualTo("501");
        assertThat(fake.lastTo("PUT", "/wiki/rest/api/content/501/move/append/700").body()).isEmpty();
        assertThat(stub.movePage(MovePageRequest.newBuilder().setPageId("501")
                .setPosition(MovePagePosition.MOVE_PAGE_POSITION_AFTER).setTargetId("700").build())
                .getPageId()).isEqualTo("501");

        fake.clearRequests();
        assertInvalid(() -> stub.movePage(MovePageRequest.newBuilder().setPageId("501")
                .setTargetId("700").build()));
        assertInvalid(() -> stub.movePage(MovePageRequest.newBuilder().setPageId("501")
                .setPosition(MovePagePosition.MOVE_PAGE_POSITION_APPEND).setTargetId("7/00").build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void deletePageTreeReturnsTheTask() {
        fake.stub("DELETE", "/wiki/rest/api/content/501/pageTree", 202,
                "{\"id\":\"1180606\",\"links\":{\"status\":\"/rest/api/longtask/1180606\"}}");
        fake.stub("DELETE", "/wiki/rest/api/content/502/pageTree", 202, "{}");

        assertThat(stub.deletePageTree(DeletePageTreeRequest.newBuilder().setPageId("501").build())
                .getTaskId()).isEqualTo("1180606");
        assertThatThrownBy(() -> stub.deletePageTree(DeletePageTreeRequest.newBuilder()
                .setPageId("502").build())).isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void aVersionIsRestoredAndDeleted() throws Exception {
        fake.stub("POST", "/wiki/rest/api/content/501/version", 200, "{\"by\":{\"accountId\":"
                + "\"712020:abc\"},\"when\":\"2026-12-01T10:00:00.000Z\",\"message\":\"back to 2\","
                + "\"number\":5,\"minorEdit\":false,\"collaborators\":{\"users\":[{\"accountId\":"
                + "\"712020:abc\"},{\"accountId\":\"712020:def\"}]}}");
        fake.stub("DELETE", "/wiki/rest/api/content/501/version/3", 204, "");

        DetailedVersion version = stub.restoreContentVersion(RestoreContentVersionRequest.newBuilder()
                .setContentId("501").setVersionNumber(2).setMessage("back to 2").setRestoreTitle(true)
                .setIncludeCollaborators(true).build()).getVersion();
        assertThat(version.getNumber()).isEqualTo(5);
        assertThat(version.getAuthorId()).isEqualTo("712020:abc");
        assertThat(version.getMessage()).isEqualTo("back to 2");
        assertThat(version.getCreatedAt().getSeconds()).isEqualTo(1796119200L);
        assertThat(version.getCollaboratorsList()).containsExactly("712020:abc", "712020:def");
        RecordedRequest restore = fake.lastTo("POST", "/wiki/rest/api/content/501/version");
        assertThat(restore.params()).containsOnly(Map.entry("expand", "collaborators"));
        assertThat(JSON.readTree(restore.body())).isEqualTo(JSON.readTree("{\"operationKey\":\"restore\","
                + "\"params\":{\"versionNumber\":2,\"message\":\"back to 2\",\"restoreTitle\":true}}"));

        stub.deleteContentVersion(DeleteContentVersionRequest.newBuilder().setContentId("501")
                .setVersionNumber(3).build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/content/501/version/3")).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> stub.restoreContentVersion(RestoreContentVersionRequest.newBuilder()
                .setContentId("501").build()));
        assertInvalid(() -> stub.deleteContentVersion(DeleteContentVersionRequest.newBuilder()
                .setContentId("501").build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void attachmentPropertiesSendTheNextVersionAndTheNewContainer() throws Exception {
        fake.stub("PUT", "/wiki/rest/api/content/501/child/attachment/att78", 200,
                "{\"id\":\"att78\",\"title\":\"b.txt\",\"extensions\":{\"mediaType\":\"text/plain\","
                        + "\"fileSize\":3,\"comment\":\"renamed\"}}");

        Attachment attachment = stub.updateAttachmentProperties(UpdateAttachmentPropertiesRequest
                .newBuilder().setContentId("501").setAttachmentId("att78").setExpectedVersion(2)
                .setTitle("b.txt").setMediaType("text/plain").setComment("renamed").setMinorEdit(true)
                .setNewContainer(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_BLOG_POST)
                        .setId("900")).build()).getAttachment();

        assertThat(attachment.getId()).isEqualTo("att78");
        assertThat(attachment.getTitle()).isEqualTo("b.txt");
        assertThat(attachment.getComment()).isEqualTo("renamed");
        assertThat(JSON.readTree(fake.lastTo("PUT",
                "/wiki/rest/api/content/501/child/attachment/att78").body()))
                .isEqualTo(JSON.readTree("{\"id\":\"att78\",\"type\":\"attachment\",\"title\":\"b.txt\","
                        + "\"metadata\":{\"mediaType\":\"text/plain\",\"comment\":\"renamed\"},"
                        + "\"version\":{\"number\":3,\"minorEdit\":true},"
                        + "\"container\":{\"id\":\"900\",\"type\":\"blogpost\"}}"));

        fake.clearRequests();
        assertInvalid(() -> stub.updateAttachmentProperties(UpdateAttachmentPropertiesRequest
                .newBuilder().setContentId("501").setAttachmentId("att78").build()));
        assertInvalid(() -> stub.updateAttachmentProperties(UpdateAttachmentPropertiesRequest
                .newBuilder().setContentId("501").setAttachmentId("att78").setExpectedVersion(1)
                .setNewContainer(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_FOLDER)
                        .setId("9")).build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aCustomContentContainerIsNamedByItsType() throws Exception {
        fake.stub("/wiki/api/v2/custom-content/900", "{\"id\":\"900\",\"type\":\"ac:app:note\"}");
        fake.stub("PUT", "/wiki/rest/api/content/501/child/attachment/att78", 200,
                "{\"id\":\"att78\",\"title\":\"a.txt\"}");

        stub.updateAttachmentProperties(UpdateAttachmentPropertiesRequest.newBuilder()
                .setContentId("501").setAttachmentId("att78").setExpectedVersion(1)
                .setNewContainer(ContentRef.newBuilder()
                        .setType(ContentType.CONTENT_TYPE_CUSTOM_CONTENT).setId("900")).build());

        assertThat(JSON.readTree(fake.lastTo("PUT",
                "/wiki/rest/api/content/501/child/attachment/att78").body()).path("container"))
                .isEqualTo(JSON.readTree("{\"id\":\"900\",\"type\":\"ac:app:note\"}"));
    }

    // ======================================================================
    // GROUP PICKER, TASKS, ANONYMOUS USER
    // ======================================================================

    @Test
    void groupsAreSearchedPageByPageWithTheTotalAfterTheFirstPage() {
        fake.intercept(request -> {
            if (!request.path().equals("/wiki/rest/api/group/picker")) {
                return null;
            }
            String start = request.params().get("start");
            String results = "0".equals(start)
                    ? "{\"type\":\"group\",\"name\":\"docs-a\",\"id\":\"g-1\"},"
                            + "{\"type\":\"group\",\"name\":\"docs-b\",\"id\":\"g-2\"}"
                    : "{\"type\":\"group\",\"name\":\"docs-c\",\"id\":\"g-3\"}";
            return new Stub(200, "{\"results\":[" + results + "],\"start\":" + start
                    + ",\"limit\":2,\"size\":2,\"totalSize\":3}", Map.of());
        });

        List<SearchGroupsResponse> found = drain(stub.searchGroups(SearchGroupsRequest.newBuilder()
                .setQuery("docs").setPageSize(2).setReturnTotalSize(true).build()));

        assertThat(found).hasSize(4);
        assertThat(found.getFirst().getTotalSize()).isEqualTo(3);
        assertThat(found.subList(1, 4)).extracting(r -> r.getGroup().getName())
                .containsExactly("docs-a", "docs-b", "docs-c");
        assertThat(fake.requestsTo("/wiki/rest/api/group/picker").getFirst().params())
                .containsOnly(Map.entry("limit", "2"), Map.entry("query", "docs"),
                        Map.entry("shouldReturnTotalSize", "true"), Map.entry("start", "0"));

        fake.clearRequests();
        assertInvalid(() -> drain(stub.searchGroups(SearchGroupsRequest.getDefaultInstance())));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void activeLongRunningTasksAreListed() {
        fake.stub("/wiki/rest/api/longtask", "{\"results\":[{\"id\":\"77\",\"ari\":\"ari:task/77\","
                + "\"name\":{\"key\":\"space.export\",\"args\":[\"DOCS\",{\"x\":1}]},"
                + "\"elapsedTime\":1200,\"percentageComplete\":40,\"successful\":true,"
                + "\"finished\":false,\"messages\":[{\"translation\":\"Copied 3 pages\","
                + "\"args\":[\"3\",{\"x\":1}]}],\"errors\":[{\"translation\":\"One page failed\","
                + "\"args\":[]}],\"additionalDetails\":{\"destinationId\":\"901\","
                + "\"destinationUrl\":\"/spaces/DOCS/pages/901\",\"totalPageNeedToCopy\":4}}],"
                + "\"start\":0,\"limit\":100,\"size\":1}");

        List<ListLongRunningTasksResponse> tasks = drain(stub.listLongRunningTasks(
                ListLongRunningTasksRequest.newBuilder().setKey("space.export").build()));

        assertThat(tasks).hasSize(1);
        assertThat(tasks.getFirst().getTask().getNameKey()).isEqualTo("space.export");
        assertThat(tasks.getFirst().getTask().getPercentageComplete()).isEqualTo(40);
        LongRunningTask task = tasks.getFirst().getTask();
        assertThat(task.getAri()).isEqualTo("ari:task/77");
        assertThat(task.getNameArgsList()).containsExactly("DOCS");
        assertThat(task.getMessagesList()).containsExactly("Copied 3 pages");
        assertThat(task.getMessageDetailsList()).containsExactly(LongRunningTaskMessage.newBuilder()
                .setTranslation("Copied 3 pages").addArgs("3").build());
        assertThat(task.getErrorDetailsList()).containsExactly(LongRunningTaskMessage.newBuilder()
                .setTranslation("One page failed").build());
        assertThat(task.getAdditionalDetails()).isEqualTo(LongRunningTaskDetails.newBuilder()
                .setDestinationId("901").setDestinationUrl("/spaces/DOCS/pages/901")
                .setTotalPageNeedToCopy(4).build());
        assertThat(fake.lastTo("/wiki/rest/api/longtask").params()).containsOnly(
                Map.entry("key", "space.export"), Map.entry("limit", "100"), Map.entry("start", "0"));
    }

    @Test
    void theAnonymousUserIsReadWithItsOperationsWhenAsked() {
        fake.stub("/wiki/rest/api/user/anonymous", "{\"type\":\"anonymous\",\"profilePicture\":{"
                + "\"path\":\"/wiki/aa-avatar/anon\",\"width\":48,\"height\":48,\"isDefault\":true},"
                + "\"displayName\":\"Anonymous\",\"operations\":[{\"operation\":\"read\","
                + "\"targetType\":\"space\"}],\"_links\":{}}");

        AnonymousUser user = stub.getAnonymousUser(GetAnonymousUserRequest.newBuilder()
                .setIncludeOperations(true).build()).getUser();

        assertThat(user).isEqualTo(AnonymousUser.newBuilder().setType("anonymous")
                .setDisplayName("Anonymous")
                .setProfilePicture(Icon.newBuilder().setPath("/wiki/aa-avatar/anon").setIsDefault(true)
                        .setWidth(48).setHeight(48))
                .addOperations(Operation.newBuilder().setOperation("read").setTargetType("space"))
                .build());
        assertThat(fake.lastTo("/wiki/rest/api/user/anonymous").params())
                .containsOnly(Map.entry("expand", "operations"));
    }

    private static <T> List<T> drain(Iterator<T> stream) {
        List<T> all = new ArrayList<>();
        stream.forEachRemaining(all::add);
        return all;
    }

    private static void assertInvalid(Runnable call) {
        assertThatThrownBy(call::run).isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                assertThat(e.getStatus().getCode()).as(e.getMessage())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));
    }
}
