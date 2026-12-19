package ai.pipestream.confluence;

import ai.pipestream.confluence.FakeConfluenceServer.RecordedRequest;
import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Timestamp;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.Iterator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The rpcs served by REST v1 watch, template, relation, user property and blueprint draft routes. */
class ConfluenceV1PeopleRoutesRpcTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String USER_JSON = "{\"type\":\"known\",\"accountId\":\"712020:abc\","
            + "\"accountType\":\"atlassian\",\"displayName\":\"Ada\",\"publicName\":\"Ada\","
            + "\"email\":\"\",\"isExternalCollaborator\":false,\"operations\":[]}";
    private static final String TEMPLATE_JSON = "{\"templateId\":\"9001\",\"name\":\"Decision\","
            + "\"description\":\"Record a decision\",\"space\":{\"key\":\"DOCS\"},"
            + "\"labels\":[{\"prefix\":\"global\",\"name\":\"decision\",\"id\":\"31\",\"label\":\"decision\"}],"
            + "\"templateType\":\"page\",\"editorVersion\":\"v2\","
            + "\"body\":{\"storage\":{\"value\":\"<p>Why</p>\",\"representation\":\"storage\"}},"
            + "\"_links\":{}}";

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
        server = InProcessServerBuilder.forName("confluence-v1-people-routes-test")
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(config, client)
                        .build())
                .build().start();
        channel = InProcessChannelBuilder.forName("confluence-v1-people-routes-test").build();
        stub = ConfluenceServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stopStack() {
        channel.shutdownNow();
        server.shutdownNow();
        fake.close();
    }

    // ======================================================================
    // WATCHES
    // ======================================================================

    @Test
    void watchStatusIsReadForContentLabelAndSpace() {
        fake.stub("/wiki/rest/api/user/watch/content/501", "{\"watching\":true}");
        fake.stub("/wiki/rest/api/user/watch/label/faq", "{\"watching\":false}");
        fake.stub("/wiki/rest/api/user/watch/space/DOCS", "{\"watching\":true}");

        assertThat(stub.getWatchStatus(GetWatchStatusRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setContentId("501")).build()).getWatching())
                .isTrue();
        assertThat(fake.lastTo("/wiki/rest/api/user/watch/content/501").params()).isEmpty();
        assertThat(stub.getWatchStatus(GetWatchStatusRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setLabelName("faq"))
                .setAccountId("712020:abc").build()).getWatching()).isFalse();
        assertThat(fake.lastTo("/wiki/rest/api/user/watch/label/faq").params())
                .containsOnly(Map.entry("accountId", "712020:abc"));
        assertThat(stub.getWatchStatus(GetWatchStatusRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setSpaceKey("DOCS")).build()).getWatching())
                .isTrue();

        fake.stub("/wiki/rest/api/user/watch/content/502", "{}");
        assertThatThrownBy(() -> stub.getWatchStatus(GetWatchStatusRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setContentId("502")).build()))
                .isInstanceOf(StatusRuntimeException.class);

        fake.clearRequests();
        assertInvalid(() -> stub.getWatchStatus(GetWatchStatusRequest.getDefaultInstance()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aWatcherIsAddedAndRemovedWithoutATokenCheck() {
        fake.stub("POST", "/wiki/rest/api/user/watch/content/501", 204, "");
        fake.stub("DELETE", "/wiki/rest/api/user/watch/content/501", 204, "");
        fake.stub("POST", "/wiki/rest/api/user/watch/space/DOCS", 204, "");
        fake.stub("DELETE", "/wiki/rest/api/user/watch/label/faq", 204, "");

        stub.addWatcher(AddWatcherRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setContentId("501")).build());
        RecordedRequest added = fake.lastTo("POST", "/wiki/rest/api/user/watch/content/501");
        assertThat(added.params()).isEmpty();
        assertThat(added.body()).isEmpty();
        assertThat(added.header("X-Atlassian-Token")).isEqualTo("no-check");

        stub.removeWatcher(RemoveWatcherRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setContentId("501"))
                .setAccountId("712020:abc").build());
        RecordedRequest removed = fake.lastTo("DELETE", "/wiki/rest/api/user/watch/content/501");
        assertThat(removed.params()).containsOnly(Map.entry("accountId", "712020:abc"));
        assertThat(removed.header("X-Atlassian-Token")).isEqualTo("no-check");

        stub.addWatcher(AddWatcherRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setSpaceKey("DOCS")).build());
        assertThat(fake.lastTo("POST", "/wiki/rest/api/user/watch/space/DOCS")).isNotNull();
        stub.removeWatcher(RemoveWatcherRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setLabelName("faq")).build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/user/watch/label/faq")).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> stub.addWatcher(AddWatcherRequest.getDefaultInstance()));
        assertInvalid(() -> stub.removeWatcher(RemoveWatcherRequest.newBuilder()
                .setTarget(WatchTarget.newBuilder().setContentId("5/01")).build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void watchesOfAPageAndOfASpaceAreListed() {
        fake.stub("/wiki/rest/api/content/501/notification/child-created", "{\"results\":["
                + "{\"type\":\"CHILD_CREATED\",\"watcher\":" + USER_JSON + ",\"contentId\":501}],"
                + "\"start\":0,\"limit\":200,\"size\":1}");
        String spaceWatches = "{\"results\":[{\"type\":\"SPACE\",\"watcher\":" + USER_JSON
                + ",\"spaceKey\":\"DOCS\"},{\"type\":\"LABEL\",\"watcher\":" + USER_JSON
                + ",\"labelName\":\"faq\",\"prefix\":\"global\"}],\"start\":0,\"limit\":200,\"size\":2}";
        fake.stub("/wiki/rest/api/space/DOCS/watch", spaceWatches);
        fake.stub("/wiki/rest/api/content/501/notification/created", spaceWatches);

        List<ListContentWatchesResponse> page = drain(stub.listContentWatches(
                ListContentWatchesRequest.newBuilder().setContentId("501").build()));
        assertThat(page).hasSize(1);
        assertThat(page.get(0).getWatch().getType()).isEqualTo("CHILD_CREATED");
        assertThat(page.get(0).getWatch().getContentId()).isEqualTo("501");
        assertThat(page.get(0).getWatch().getWatcher().getAccountId()).isEqualTo("712020:abc");
        assertThat(fake.lastTo("/wiki/rest/api/content/501/notification/child-created").params())
                .containsOnly(Map.entry("start", "0"), Map.entry("limit", "200"));

        List<ListSpaceWatchesResponse> bySpace = drain(stub.listSpaceWatches(
                ListSpaceWatchesRequest.newBuilder().setSpaceKey("DOCS").setPageSize(50).build()));
        assertThat(bySpace).extracting(r -> r.getWatch().getType()).containsExactly("SPACE", "LABEL");
        assertThat(bySpace.get(0).getWatch().getSpaceKey()).isEqualTo("DOCS");
        assertThat(bySpace.get(1).getWatch().getLabelName()).isEqualTo("faq");
        assertThat(bySpace.get(1).getWatch().getPrefix()).isEqualTo("global");
        assertThat(fake.lastTo("/wiki/rest/api/space/DOCS/watch").params())
                .containsOnly(Map.entry("start", "0"), Map.entry("limit", "50"));

        assertThat(drain(stub.listSpaceWatches(ListSpaceWatchesRequest.newBuilder()
                .setContentId("501").build()))).hasSize(2);
        assertThat(fake.lastTo("/wiki/rest/api/content/501/notification/created")).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> drain(stub.listSpaceWatches(ListSpaceWatchesRequest
                .getDefaultInstance())));
        assertInvalid(() -> drain(stub.listContentWatches(ListContentWatchesRequest
                .getDefaultInstance())));
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // TEMPLATES
    // ======================================================================

    @Test
    void templatesAreListedAndReadWithTheirBodyWhenAsked() {
        fake.stub("/wiki/rest/api/template/page", "{\"results\":[" + TEMPLATE_JSON
                + "],\"start\":0,\"limit\":25,\"size\":1}");
        fake.stub("/wiki/rest/api/template/blueprint", "{\"results\":[{\"templateId\":"
                + "\"com.example:plan\",\"originalTemplate\":{\"pluginKey\":\"com.example\","
                + "\"moduleKey\":\"plan\"},\"referencingBlueprint\":\"com.example:plan-blueprint\","
                + "\"name\":\"Plan\",\"description\":\"\",\"labels\":[],\"templateType\":\"blueprint\","
                + "\"_links\":{}}],\"start\":0,\"limit\":25,\"size\":1}");
        fake.stub("/wiki/rest/api/template/9001", TEMPLATE_JSON);
        ContentTemplate decision = ContentTemplate.newBuilder().setTemplateId("9001")
                .setName("Decision").setDescription("Record a decision").setSpaceKey("DOCS")
                .addLabels(Label.newBuilder().setId("31").setName("decision").setPrefix("global"))
                .setTemplateType("page").setEditorVersion("v2")
                .setBody(Body.newBuilder().setStorage(BodyType.newBuilder()
                        .setFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML).setValue("<p>Why</p>")))
                .build();

        assertThat(drain(stub.listContentTemplates(ListContentTemplatesRequest.newBuilder()
                .setSpaceKey("DOCS").setIncludeBody(true).build())))
                .extracting(ListContentTemplatesResponse::getTemplate).containsExactly(decision);
        assertThat(fake.lastTo("/wiki/rest/api/template/page").params()).containsOnly(
                Map.entry("spaceKey", "DOCS"), Map.entry("expand", "body"),
                Map.entry("start", "0"), Map.entry("limit", "25"));

        ContentTemplate plan = drain(stub.listBlueprintTemplates(ListBlueprintTemplatesRequest
                .getDefaultInstance())).get(0).getTemplate();
        assertThat(plan.getOriginalTemplate()).isEqualTo(TemplateOrigin.newBuilder()
                .setPluginKey("com.example").setModuleKey("plan").build());
        assertThat(plan.getReferencingBlueprint()).isEqualTo("com.example:plan-blueprint");
        assertThat(plan.hasBody()).isFalse();
        assertThat(fake.lastTo("/wiki/rest/api/template/blueprint").params())
                .containsOnly(Map.entry("start", "0"), Map.entry("limit", "25"));

        assertThat(stub.getContentTemplate(GetContentTemplateRequest.newBuilder()
                .setTemplateId("9001").build()).getTemplate()).isEqualTo(decision);
        assertThat(fake.lastTo("/wiki/rest/api/template/9001").params()).isEmpty();
    }

    @Test
    void aTemplateBodyWithNoSlotFailsTheRead() {
        fake.stub("/wiki/rest/api/template/9001", "{\"templateId\":\"9001\",\"name\":\"Old\","
                + "\"description\":\"\",\"labels\":[],\"templateType\":\"page\","
                + "\"body\":{\"wiki\":{\"value\":\"h1. Old\",\"representation\":\"wiki\"}}}");

        assertThatThrownBy(() -> stub.getContentTemplate(GetContentTemplateRequest.newBuilder()
                .setTemplateId("9001").setIncludeBody(true).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL));
    }

    @Test
    void aTemplateIsCreatedUpdatedAndDeleted() throws Exception {
        fake.stub("POST", "/wiki/rest/api/template", 200, TEMPLATE_JSON);
        fake.stub("PUT", "/wiki/rest/api/template", 200, TEMPLATE_JSON);
        fake.stub("DELETE", "/wiki/rest/api/template/9001", 204, "");
        ContentBody body = ContentBody.newBuilder()
                .setStorage(StorageBody.newBuilder().setValue("<p>Why</p>")).build();

        ContentTemplate made = stub.createContentTemplate(CreateContentTemplateRequest.newBuilder()
                .setName("Decision").setBody(body).setDescription("Record a decision")
                .addLabels(LabelInput.newBuilder().setName("decision")).setSpaceKey("DOCS").build())
                .getTemplate();
        assertThat(made.getTemplateId()).isEqualTo("9001");
        assertThat(JSON.readTree(fake.lastTo("POST", "/wiki/rest/api/template").body()))
                .isEqualTo(JSON.readTree("{\"name\":\"Decision\",\"templateType\":\"page\","
                        + "\"body\":{\"storage\":{\"representation\":\"storage\",\"value\":\"<p>Why</p>\"}},"
                        + "\"description\":\"Record a decision\","
                        + "\"labels\":[{\"prefix\":\"global\",\"name\":\"decision\"}],"
                        + "\"space\":{\"key\":\"DOCS\"}}"));

        stub.updateContentTemplate(UpdateContentTemplateRequest.newBuilder().setTemplateId("9001")
                .setName("Decision record").setBody(body).build());
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/template").body()))
                .isEqualTo(JSON.readTree("{\"templateId\":\"9001\",\"name\":\"Decision record\","
                        + "\"templateType\":\"page\",\"body\":{\"storage\":"
                        + "{\"representation\":\"storage\",\"value\":\"<p>Why</p>\"}}}"));

        stub.deleteContentTemplate(DeleteContentTemplateRequest.newBuilder().setTemplateId("9001")
                .build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/template/9001")).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> stub.createContentTemplate(CreateContentTemplateRequest.newBuilder()
                .setBody(body).build()));
        assertInvalid(() -> stub.createContentTemplate(CreateContentTemplateRequest.newBuilder()
                .setName("Decision").build()));
        assertInvalid(() -> stub.createContentTemplate(CreateContentTemplateRequest.newBuilder()
                .setName("Decision").setBody(ContentBody.newBuilder()
                        .setWiki(WikiBody.newBuilder().setValue("h1. x"))).build()));
        assertInvalid(() -> stub.updateContentTemplate(UpdateContentTemplateRequest.newBuilder()
                .setName("Decision").setBody(body).build()));
        assertInvalid(() -> stub.deleteContentTemplate(DeleteContentTemplateRequest
                .getDefaultInstance()));
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // RELATIONS
    // ======================================================================

    @Test
    void aRelationIsCreatedReadAndDeleted() {
        String route = "/wiki/rest/api/relation/favourite/from/user/current/to/content/501";
        String relation = "{\"name\":\"favourite\",\"relationData\":{\"createdBy\":" + USER_JSON
                + ",\"createdDate\":\"2026-12-01T10:00:00.000Z\",\"friendlyCreatedDate\":\"today\"},"
                + "\"source\":" + USER_JSON + ",\"target\":{\"id\":\"501\",\"type\":\"page\","
                + "\"status\":\"current\",\"title\":\"Handbook\"},\"_links\":{}}";
        fake.stub("PUT", route, 200, relation);
        fake.stub(route, relation);
        fake.stub("DELETE", route, 204, "");
        RelationEntity me = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current").build();
        RelationEntity page = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey("501").build();

        Relation made = stub.createRelation(CreateRelationRequest.newBuilder()
                .setRelationName("favourite").setSource(me).setTarget(page).build()).getRelation();
        assertThat(made.getName()).isEqualTo("favourite");
        assertThat(made.getData().getCreatedBy().getAccountId()).isEqualTo("712020:abc");
        assertThat(made.getData().getCreatedAt())
                .isEqualTo(Timestamp.newBuilder().setSeconds(1796119200L).build());
        assertThat(made.getSource().getUser().getDisplayName()).isEqualTo("Ada");
        assertThat(made.getTarget().getContent().getId()).isEqualTo("501");
        assertThat(made.getTarget().getContent().getTitle()).isEqualTo("Handbook");
        RecordedRequest put = fake.lastTo("PUT", route);
        assertThat(put.params()).isEmpty();
        assertThat(put.body()).isEmpty();

        Relation read = stub.getRelation(GetRelationRequest.newBuilder()
                .setRelationName("favourite").setSource(me)
                .setTarget(page.toBuilder().setStatus(ContentStatus.CONTENT_STATUS_CURRENT).setVersion(3))
                .addExpand(RelationExpansion.RELATION_EXPANSION_RELATION_DATA)
                .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET).build()).getRelation();
        assertThat(read).isEqualTo(made);
        assertThat(fake.lastTo(route).params()).containsOnly(
                Map.entry("targetStatus", "current"), Map.entry("targetVersion", "3"),
                Map.entry("expand", "relationData,target"));

        stub.deleteRelation(DeleteRelationRequest.newBuilder().setRelationName("favourite")
                .setSource(me).setTarget(page).build());
        assertThat(fake.lastTo("DELETE", route)).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> stub.createRelation(CreateRelationRequest.newBuilder()
                .setRelationName("favourite").setSource(me).build()));
        assertInvalid(() -> stub.deleteRelation(DeleteRelationRequest.newBuilder()
                .setSource(me).setTarget(page).build()));
        assertInvalid(() -> stub.getRelation(GetRelationRequest.newBuilder()
                .setRelationName("favourite").setSource(me.toBuilder().clearType())
                .setTarget(page).build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void relationsAreListedFromASourceAndToATarget() {
        String space = "{\"id\":7,\"key\":\"DOCS\",\"name\":\"Docs\",\"type\":\"global\","
                + "\"status\":\"current\"}";
        fake.stub("/wiki/rest/api/relation/favourite/from/user/current/to/space", "{\"results\":["
                + "{\"name\":\"favourite\",\"target\":" + space + "}],"
                + "\"start\":0,\"limit\":25,\"size\":1}");
        fake.stub("/wiki/rest/api/relation/favourite/to/space/DOCS/from/user", "{\"results\":["
                + "{\"name\":\"favourite\",\"source\":" + USER_JSON + "}],"
                + "\"start\":0,\"limit\":25,\"size\":1}");

        List<ListRelationTargetsResponse> targets = drain(stub.listRelationTargets(
                ListRelationTargetsRequest.newBuilder().setRelationName("favourite")
                        .setSource(RelationEntity.newBuilder()
                                .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                                .setKey("current"))
                        .setTargetType(RelationEntityType.RELATION_ENTITY_TYPE_SPACE)
                        .setTargetStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                        .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET).build()));
        assertThat(targets).hasSize(1);
        assertThat(targets.get(0).getRelation().getTarget().getSpace().getKey()).isEqualTo("DOCS");
        assertThat(targets.get(0).getRelation().hasSource()).isFalse();
        assertThat(fake.lastTo("/wiki/rest/api/relation/favourite/from/user/current/to/space")
                .params()).containsOnly(Map.entry("targetStatus", "current"),
                Map.entry("expand", "target"), Map.entry("start", "0"), Map.entry("limit", "25"));

        List<ListRelationSourcesResponse> sources = drain(stub.listRelationSources(
                ListRelationSourcesRequest.newBuilder().setRelationName("favourite")
                        .setTarget(RelationEntity.newBuilder()
                                .setType(RelationEntityType.RELATION_ENTITY_TYPE_SPACE)
                                .setKey("DOCS"))
                        .setSourceType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                        .setSourceVersion(2).setPageSize(10).build()));
        assertThat(sources.get(0).getRelation().getSource().getUser().getAccountId())
                .isEqualTo("712020:abc");
        assertThat(fake.lastTo("/wiki/rest/api/relation/favourite/to/space/DOCS/from/user").params())
                .containsOnly(Map.entry("sourceVersion", "2"), Map.entry("start", "0"),
                        Map.entry("limit", "10"));

        fake.clearRequests();
        assertInvalid(() -> drain(stub.listRelationTargets(ListRelationTargetsRequest.newBuilder()
                .setRelationName("favourite").setSource(RelationEntity.newBuilder()
                        .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current"))
                .build())));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aRelationConfluenceDoesNotListAnswersUnimplemented() {
        fake.stub("GET", "/wiki/rest/api/relation/favourite/from/user/current/to/content", 501,
                "{\"statusCode\":501,\"message\":\"find relations not implemented for Favourites\"}");

        assertThatThrownBy(() -> drain(stub.listRelationTargets(ListRelationTargetsRequest
                .newBuilder().setRelationName("favourite")
                .setSource(RelationEntity.newBuilder()
                        .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current"))
                .setTargetType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).build())))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNIMPLEMENTED));
    }

    // ======================================================================
    // USER PROPERTIES
    // ======================================================================

    @Test
    void userPropertiesAreListedReadAndWritten() throws Exception {
        String route = "/wiki/rest/api/user/712020:abc/property";
        fake.stub(route, "{\"results\":[{\"key\":\"theme\"},{\"key\":\"layout\"}],"
                + "\"start\":0,\"limit\":5,\"size\":2}");
        fake.stub(route + "/theme", "{\"key\":\"theme\",\"value\":{\"mode\":\"dark\"},"
                + "\"id\":\"88\",\"lastModifiedDate\":\"2026-12-01T10:00:00.000Z\","
                + "\"createdDate\":\"2026-12-01T10:00:00.000Z\"}");
        fake.stub("POST", route + "/theme", 201, "");
        fake.stub("PUT", route + "/theme", 204, "");
        fake.stub("DELETE", route + "/theme", 204, "");
        PropertyValue dark = PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(PropertyEntry.newBuilder().setKey("mode")
                        .setValue(PropertyValue.newBuilder().setStringValue("dark")))).build();

        assertThat(drain(stub.listUserPropertyKeys(ListUserPropertyKeysRequest.newBuilder()
                .setUserId("712020:abc").build())))
                .extracting(ListUserPropertyKeysResponse::getKey).containsExactly("theme", "layout");
        assertThat(fake.lastTo(route).params())
                .containsOnly(Map.entry("start", "0"), Map.entry("limit", "5"));

        Timestamp at = Timestamp.newBuilder().setSeconds(1796119200L).build();
        assertThat(stub.getUserProperty(GetUserPropertyRequest.newBuilder()
                .setUserId("712020:abc").setKey("theme").build()).getProperty())
                .isEqualTo(UserProperty.newBuilder().setKey("theme").setValue(dark).setId("88")
                        .setLastModifiedAt(at).setCreatedAt(at).build());

        stub.createUserProperty(CreateUserPropertyRequest.newBuilder().setUserId("712020:abc")
                .setKey("theme").setValue(dark).build());
        assertThat(JSON.readTree(fake.lastTo("POST", route + "/theme").body()))
                .isEqualTo(JSON.readTree("{\"value\":{\"mode\":\"dark\"}}"));
        stub.updateUserProperty(UpdateUserPropertyRequest.newBuilder().setUserId("712020:abc")
                .setKey("theme").setValue(dark).build());
        assertThat(JSON.readTree(fake.lastTo("PUT", route + "/theme").body()))
                .isEqualTo(JSON.readTree("{\"value\":{\"mode\":\"dark\"}}"));
        stub.deleteUserProperty(DeleteUserPropertyRequest.newBuilder().setUserId("712020:abc")
                .setKey("theme").build());
        assertThat(fake.lastTo("DELETE", route + "/theme")).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> stub.createUserProperty(CreateUserPropertyRequest.newBuilder()
                .setUserId("712020:abc").setKey("theme").build()));
        assertInvalid(() -> stub.createUserProperty(CreateUserPropertyRequest.newBuilder()
                .setUserId("712020:abc").setKey("theme")
                .setValue(PropertyValue.newBuilder().setStringValue("dark")).build()));
        assertInvalid(() -> stub.updateUserProperty(UpdateUserPropertyRequest.newBuilder()
                .setUserId("712020:abc").setValue(dark).build()));
        assertInvalid(() -> stub.deleteUserProperty(DeleteUserPropertyRequest.newBuilder()
                .setKey("theme").build()));
        assertInvalid(() -> stub.getUserProperty(GetUserPropertyRequest.newBuilder()
                .setUserId("712020:abc").build()));
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // BLUEPRINT DRAFTS
    // ======================================================================

    @Test
    void aBlueprintDraftIsPublishedAsSharedOrLegacy() throws Exception {
        String route = "/wiki/rest/api/content/blueprint/instance/7001";
        String published = "{\"id\":\"7001\",\"type\":\"page\",\"status\":\"current\","
                + "\"title\":\"Plan\",\"space\":{\"id\":7,\"key\":\"DOCS\"}}";
        fake.stub("PUT", route, 200, published);
        fake.stub("POST", route, 200, published);
        fake.stub("/wiki/api/v2/pages/7001", "{\"id\":\"7001\",\"status\":\"current\","
                + "\"title\":\"Plan\",\"spaceId\":\"7\"}");

        Page page = stub.publishBlueprintDraft(PublishBlueprintDraftRequest.newBuilder()
                .setDraftId("7001").setTitle("Plan").setSpaceKey("DOCS").setParentId("500").build())
                .getPage();
        assertThat(page.getId()).isEqualTo("7001");
        assertThat(page.getTitle()).isEqualTo("Plan");
        RecordedRequest shared = fake.lastTo("PUT", route);
        assertThat(shared.params()).containsOnly(Map.entry("status", "draft"));
        assertThat(JSON.readTree(shared.body())).isEqualTo(JSON.readTree("{\"version\":{\"number\":1},"
                + "\"title\":\"Plan\",\"type\":\"page\",\"status\":\"current\","
                + "\"space\":{\"key\":\"DOCS\"},\"ancestors\":[{\"id\":\"500\"}]}"));

        stub.publishBlueprintDraft(PublishBlueprintDraftRequest.newBuilder().setDraftId("7001")
                .setTitle("Plan").setLegacyDraft(true).build());
        assertThat(JSON.readTree(fake.lastTo("POST", route).body())).isEqualTo(JSON.readTree(
                "{\"version\":{\"number\":1},\"title\":\"Plan\",\"type\":\"page\","
                        + "\"status\":\"current\"}"));

        fake.clearRequests();
        assertInvalid(() -> stub.publishBlueprintDraft(PublishBlueprintDraftRequest.newBuilder()
                .setDraftId("7001").build()));
        assertInvalid(() -> stub.publishBlueprintDraft(PublishBlueprintDraftRequest.newBuilder()
                .setTitle("Plan").build()));
        assertInvalid(() -> stub.publishBlueprintDraft(PublishBlueprintDraftRequest.newBuilder()
                .setDraftId("7001").setTitle("Plan").setParentId("500").build()));
        assertThat(fake.requests()).isEmpty();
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
