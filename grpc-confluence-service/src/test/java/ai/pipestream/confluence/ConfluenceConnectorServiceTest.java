package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.DiscoverOptions;
import ai.pipestream.confluence.v1.SortField;
import ai.pipestream.confluence.v1.SortOrder;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceDescriptionFormat;
import ai.pipestream.confluence.v1.SpaceStatus;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.catalog.CatalogGrpcService;
import ai.pipestream.integration.catalog.LedgerPositions;
import ai.pipestream.integration.entity.CelTransformCompiler;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.ledger.LedgerGrpcService;
import ai.pipestream.integration.ledger.LedgerWriteGrpcService;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectionStatus;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.DiscoverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.GetSchemaRequest;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.KindRole;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.UpdateConnectionRequest;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;
import ai.pipestream.integration.v1.ListConnectorsRequest;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.BindableService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The connector platform's {@code ConnectorService} of this connector, with
 * the platform's own catalog in front of it: the catalog registers what
 * Describe answers, keeps a connection with the connector's settings and
 * secrets types, and the context it resolves is what Probe and Discover
 * read the fake site with.
 */
class ConfluenceConnectorServiceTest {

    private static final String SPACES = "/wiki/api/v2/spaces";
    private static final String CURRENT_USER = "/wiki/rest/api/user/current";
    private static final String ENDPOINT = "confluence";
    private static final Instant NOW = Instant.parse("2026-12-07T23:00:00Z");

    private final String prefix = UUID.randomUUID() + "-";
    private final List<Server> servers = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private FakeConfluenceServer fake;
    private ConfluenceConnectorGrpcService service;
    private Catalog catalog;
    private CatalogServiceGrpc.CatalogServiceBlockingStub catalogStub;
    private ConnectorServiceGrpc.ConnectorServiceBlockingStub connector;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        fake.stub(CURRENT_USER, """
                {"type": "known", "accountId": "acc-bot", "accountType": "atlassian", "displayName": "Bot"}
                """);
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO),
                InstantSource.fixed(NOW));
        serve(ENDPOINT, service);
        Ledger ledger = new Ledger();
        serve("ledger", new LedgerWriteGrpcService(ledger), new LedgerGrpcService(ledger));
        catalog = Catalog.builder()
                .seal(AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(new byte[32])))
                .ledger(LedgerPositions.over(channel("ledger")))
                .endpoints(target -> InProcessChannelBuilder.forName(prefix + target).build())
                .transformCompiler(new CelTransformCompiler())
                .build();
        serve("catalog", new CatalogGrpcService(catalog));
        catalogStub = CatalogServiceGrpc.newBlockingStub(channel("catalog"));
        connector = ConnectorServiceGrpc.newBlockingStub(channel(ENDPOINT));
    }

    @AfterEach
    void stopStack() {
        channels.forEach(ManagedChannel::shutdownNow);
        servers.forEach(Server::shutdownNow);
        catalog.close();
        service.close();
        fake.close();
    }

    private void serve(String name, BindableService... services) throws Exception {
        InProcessServerBuilder builder = InProcessServerBuilder.forName(prefix + name)
                .executor(Executors.newVirtualThreadPerTaskExecutor());
        for (BindableService one : services) {
            builder.addService(one);
        }
        servers.add(builder.build().start());
    }

    private ManagedChannel channel(String name) {
        ManagedChannel channel = InProcessChannelBuilder.forName(prefix + name).build();
        channels.add(channel);
        return channel;
    }

    // ======================================================================
    // DESCRIBE AND THE CATALOG
    // ======================================================================

    @Test
    void describeDeclaresOneKindForEveryEntityVariant() {
        ConnectorDescriptor descriptor = connector.describe(DescribeRequest.getDefaultInstance()).getConnector();

        assertThat(descriptor.getConnectorId()).isEqualTo("confluence");
        assertThat(descriptor.getSettingsType()).isEqualTo("ai.pipestream.confluence.v1.ConnectorSettings");
        assertThat(descriptor.getSecretsType()).isEqualTo("ai.pipestream.confluence.v1.ConnectorSecrets");
        List<FieldDescriptor> variants = ConfluenceEntity.getDescriptor().getOneofs().get(0).getFields();
        assertThat(descriptor.getKindsList()).extracting(EntityKind::getKind)
                .containsExactlyElementsOf(variants.stream().map(FieldDescriptor::getName).toList());
        Map<String, EntityKind> kinds = descriptor.getKindsList().stream()
                .collect(Collectors.toMap(EntityKind::getKind, Function.identity()));
        for (FieldDescriptor variant : variants) {
            EntityKind kind = kinds.get(variant.getName());
            assertThat(kind.getPayloadType()).isEqualTo(variant.getMessageType().getFullName());
            assertThat(kind.getRole()).as(kind.getKind()).isNotEqualTo(KindRole.KIND_ROLE_UNSPECIFIED);
        }

        EntityKind space = kinds.get("space");
        assertThat(space.getTopLevel()).isTrue();
        assertThat(space.getScoped()).isFalse();
        assertThat(space.getRole()).isEqualTo(KindRole.KIND_ROLE_CONTENT);
        assertThat(space.getActionsList()).extracting(action -> action.getAction() + " " + action.getOptionsType())
                .containsExactly("ACTION_DISCOVER ai.pipestream.confluence.v1.DiscoverOptions",
                        "ACTION_EXTRACT ai.pipestream.confluence.v1.ExtractOptions",
                        "ACTION_WATCH ai.pipestream.confluence.v1.WatchOptions",
                        "ACTION_FETCH ai.pipestream.confluence.v1.FetchOptions",
                        "ACTION_WRITE ");
        assertThat(descriptor.getKindsList().stream().filter(EntityKind::getTopLevel)).containsExactly(space);
        assertThat(descriptor.getKindsList().stream().filter(EntityKind::getBinary))
                .extracting(EntityKind::getKind).containsExactly("attachment");
        assertThat(kinds.get("page").getScoped()).isTrue();
        assertThat(kinds.get("page").getActionsList()).extracting(action -> action.getAction())
                .containsExactly(Action.ACTION_EXTRACT, Action.ACTION_WATCH, Action.ACTION_FETCH, Action.ACTION_WRITE);
        // A label and a property are read and written by id through the item or space their native id names.
        for (String onAnOwner : List.of("label", "content_property", "space_property")) {
            assertThat(kinds.get(onAnOwner).getActionsList()).as(onAnOwner).extracting(action -> action.getAction())
                    .containsExactly(Action.ACTION_EXTRACT, Action.ACTION_WATCH, Action.ACTION_FETCH,
                            Action.ACTION_WRITE);
        }
        // An access control entity is read by id through the item or space its native id starts with.
        for (String access : List.of("content_permission", "restriction_state", "access_chain", "space_access",
                "space_permission_assignment", "space_role_assignment")) {
            assertThat(kinds.get(access).getActionsList()).as(access).extracting(action -> action.getAction())
                    .contains(Action.ACTION_FETCH);
        }
        // A user, a group and a member of a group are read by id.
        for (String principal : List.of("user", "group", "group_member")) {
            assertThat(kinds.get(principal).getActionsList()).as(principal).extracting(action -> action.getAction())
                    .contains(Action.ACTION_FETCH);
        }
        // The rows of a database are read with a pass, not by id.
        assertThat(kinds.get("database_entry").getActionsList()).extracting(action -> action.getAction())
                .containsExactly(Action.ACTION_EXTRACT, Action.ACTION_WATCH);
        assertThat(descriptor.getKindsList()).allSatisfy(kind ->
                assertThat(kind.getCapabilities().getSupportsRevisionFetch()).as(kind.getKind()).isFalse());
        assertThat(kinds.get("page").getParentKindsList()).contains("space", "page", "folder");
        assertThat(kinds.get("page").getCapabilities().getReportsAccess()).isTrue();
        assertThat(kinds.get("user").getCapabilities().getReportsAccess()).isFalse();
        // A kind no pass emits declares no Extract.
        assertThat(kinds.get("task").getActionsList()).isEmpty();
        assertThat(kinds.get("user").getRole()).isEqualTo(KindRole.KIND_ROLE_PRINCIPAL);
        assertThat(kinds.get("user").getScoped()).isFalse();
        assertThat(kinds.get("group").getRole()).isEqualTo(KindRole.KIND_ROLE_PRINCIPAL);
        assertThat(kinds.get("group_member").getRole()).isEqualTo(KindRole.KIND_ROLE_MEMBERSHIP);
        assertThat(kinds.get("access_chain").getRole()).isEqualTo(KindRole.KIND_ROLE_ACCESS_CONTROL);
        assertThat(kinds.get("space_access").getScoped()).isTrue();
    }

    @Test
    void theDescribedTypesAreAClosedSetThatHoldsEveryNamedType() throws Exception {
        ConnectorDescriptor descriptor = connector.describe(DescribeRequest.getDefaultInstance()).getConnector();

        Map<String, FileDescriptor> built = new HashMap<>();
        for (FileDescriptorProto file : descriptor.getTypes().getFileList()) {
            FileDescriptor[] dependencies = file.getDependencyList().stream()
                    .map(name -> {
                        assertThat(built).as("dependency of " + file.getName() + ", sent before it")
                                .containsKey(name);
                        return built.get(name);
                    })
                    .toArray(FileDescriptor[]::new);
            built.put(file.getName(), FileDescriptor.buildFrom(file, dependencies));
        }
        Map<String, Descriptor> messages = new HashMap<>();
        built.values().forEach(file -> file.getMessageTypes()
                .forEach(message -> messages.put(message.getFullName(), message)));
        assertThat(messages).containsKeys(descriptor.getSettingsType(), descriptor.getSecretsType(),
                "ai.pipestream.confluence.v1.DiscoverOptions", "ai.pipestream.confluence.v1.ExtractOptions",
                "ai.pipestream.confluence.v1.FetchOptions");
        for (EntityKind kind : descriptor.getKindsList()) {
            assertThat(messages).as(kind.getKind()).containsKey(kind.getPayloadType());
        }
    }

    @Test
    void theCatalogRegistersWhatDescribeAnswersAndTakesItAgainUnchanged() {
        ConnectorRegistration first = register();

        assertThat(first.getEndpoint()).isEqualTo(ENDPOINT);
        assertThat(first.getConnector())
                .isEqualTo(connector.describe(DescribeRequest.getDefaultInstance()).getConnector());
        assertThat(first.getSchemaFingerprint()).isNotEmpty();
        // The catalog keeps the bytes; the rpc_role options read back as unknown fields there.
        assertThat(catalogStub.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(first.getSchemaFingerprint()).build()).getTypes().toByteString())
                .isEqualTo(first.getConnector().getTypes().toByteString());

        ConnectorRegistration again = catalogStub.registerConnector(RegisterConnectorRequest.newBuilder()
                .setEndpoint(ENDPOINT).setReplace(true).build()).getRegistration();
        assertThat(again.getSchemaFingerprint()).isEqualTo(first.getSchemaFingerprint());
        assertThat(catalogStub.listConnectors(ListConnectorsRequest
                .getDefaultInstance()).getConnectorsList()).extracting(c -> c.getConnector().getConnectorId())
                .containsExactly("confluence");
    }

    @Test
    void theCatalogRefusesAConnectionWhoseSettingsAreNotTheConnectors() {
        register();

        assertThatThrownBy(() -> catalogStub.createConnection(CreateConnectionRequest.newBuilder()
                .setConnection(Connection.newBuilder().setConnectorId("confluence")
                        .setSettings(Any.pack(ConnectorSecrets.newBuilder().setApiToken("t").build()))).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    // ======================================================================
    // PROBE
    // ======================================================================

    @Test
    void aCatalogConnectionProbesTheSiteWithItsStoredSecret() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"),
                ConfluenceFixtures.spaceJson("200", "OPS", "Operations")));
        Connection connection = connect(settings().build(), "token-123");
        assertThat(connection.getStoredSecretsList()).containsExactly("api_token");
        assertThat(connection.hasSecrets()).isFalse();

        ProbeResponse probe = connector.probe(ProbeRequest.newBuilder()
                .setConnection(catalog.context(connection.getConnectionId())).build());

        assertThat(probe.getOk()).isTrue();
        assertThat(probe.getErrorMessage()).isEmpty();
        assertThat(probe.getIdentity()).isEqualTo("acc-bot");
        assertThat(probe.getEvidenceList()).containsExactly(
                ref(connection.getConnectionId(), "100"), ref(connection.getConnectionId(), "200"));
        assertThat(fake.lastTo(CURRENT_USER).authorization()).isEqualTo(basic("bot@pipestream.ai", "token-123"));
        assertThat(fake.lastTo(SPACES).authorization()).isEqualTo(basic("bot@pipestream.ai", "token-123"));
        assertThat(catalog.recordProbe(connection.getConnectionId(), probe.getErrorMessage()).getStatus())
                .isEqualTo(ConnectionStatus.CONNECTION_STATUS_READY);
    }

    @Test
    void probeEvidenceStopsAtTheLimitAndAtFiveWithoutOne() {
        String[] spaces = new String[7];
        for (int i = 0; i < spaces.length; i++) {
            spaces[i] = ConfluenceFixtures.spaceJson(String.valueOf(100 + i), "S" + i, "Space " + i);
        }
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson("next", spaces));
        ConnectionContext context = catalog.context(connect(settings().build(), "token-123").getConnectionId());

        assertThat(connector.probe(ProbeRequest.newBuilder().setConnection(context).build()).getEvidenceList())
                .extracting(EntityRef::getNativeId).containsExactly("100", "101", "102", "103", "104");
        assertThat(connector.probe(ProbeRequest.newBuilder().setConnection(context).setLimit(2).build())
                .getEvidenceList()).extracting(EntityRef::getNativeId).containsExactly("100", "101");
        assertThat(fake.requestsTo(SPACES)).as("no second page is read once the evidence is full")
                .allSatisfy(request -> assertThat(request.params()).doesNotContainKey("cursor"));
    }

    @Test
    void anUnsavedConnectionProbesWithoutAnId() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));

        ProbeResponse probe = connector.probe(ProbeRequest.newBuilder().setConnection(
                ConnectionContext.newBuilder()
                        .setSettings(Any.pack(settings().build()))
                        .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken("token-123").build())))
                .build());

        assertThat(probe.getOk()).isTrue();
        assertThat(probe.getEvidenceList()).containsExactly(ref("", "100"));
    }

    @Test
    void aRefusedTokenIsAProbeThatIsNotOkAndNamesNoSecret() {
        fake.stub(CURRENT_USER, new FakeConfluenceServer.Stub(401,
                "{\"message\": \"Basic authentication with passwords is deprecated\"}", Map.of()));
        Connection connection = connect(settings().build(), "wrong-token-9f3");

        ProbeResponse probe = connector.probe(ProbeRequest.newBuilder()
                .setConnection(catalog.context(connection.getConnectionId())).build());

        assertThat(probe.getOk()).isFalse();
        assertThat(probe.getErrorMessage()).contains("401").doesNotContain("wrong-token-9f3");
        assertThat(probe.getIdentity()).isEmpty();
        assertThat(probe.getEvidenceList()).isEmpty();
        Connection probed = catalog.recordProbe(connection.getConnectionId(), probe.getErrorMessage());
        assertThat(probed.getStatus()).isEqualTo(ConnectionStatus.CONNECTION_STATUS_ERROR);
        assertThat(probed.getLastError()).isEqualTo(probe.getErrorMessage());
    }

    @Test
    void anAnswerAsTheAnonymousUserIsAProbeThatIsNotOk() {
        fake.stub(CURRENT_USER, "{\"type\": \"anonymous\", \"displayName\": \"Anonymous\"}");
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null));

        ProbeResponse probe = connector.probe(ProbeRequest.newBuilder()
                .setConnection(catalog.context(connect(settings().build(), "token-123").getConnectionId()))
                .build());

        assertThat(probe.getOk()).isFalse();
        assertThat(probe.getErrorMessage()).contains("anonymous");
        assertThat(fake.requestsTo(SPACES)).isEmpty();
    }

    @Test
    void aSiteThatCannotBeReachedIsAProbeThatIsNotOk() {
        ConnectorSettings unreachable = settings().setBaseUrl("http://127.0.0.1:1/wiki").build();

        ProbeResponse probe = connector.probe(ProbeRequest.newBuilder()
                .setConnection(catalog.context(connect(unreachable, "token-123").getConnectionId())).build());

        assertThat(probe.getOk()).isFalse();
        assertThat(probe.getErrorMessage()).isNotEmpty().doesNotContain("token-123");
    }

    @Test
    void aTokenTheCatalogReplacedIsTheOneTheNextCallSends() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null));
        String id = connect(settings().build(), "token-123").getConnectionId();
        connector.probe(ProbeRequest.newBuilder().setConnection(catalog.context(id)).build());
        assertThat(fake.lastTo(SPACES).authorization()).isEqualTo(basic("bot@pipestream.ai", "token-123"));

        catalogStub.updateConnection(UpdateConnectionRequest.newBuilder()
                .setConnection(Connection.newBuilder().setConnectionId(id)
                        .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken("token-456").build())))
                .build());
        connector.probe(ProbeRequest.newBuilder().setConnection(catalog.context(id)).build());

        assertThat(fake.lastTo(CURRENT_USER).authorization()).isEqualTo(basic("bot@pipestream.ai", "token-456"));
        assertThat(fake.lastTo(SPACES).authorization()).isEqualTo(basic("bot@pipestream.ai", "token-456"));
    }

    // ======================================================================
    // DISCOVER
    // ======================================================================

    @Test
    void discoverStreamsEverySpaceAsAnEntityAcrossPages() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson("c2",
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub(SPACES + "?cursor=c2", ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("200", "OPS", "Operations")));
        String id = connect(settings().setPageSize(50).build(), "token-123").getConnectionId();

        List<Entity> entities = discover(DiscoverRequest.newBuilder().setConnection(catalog.context(id)).build());

        assertThat(entities).extracting(Entity::getRef).containsExactly(ref(id, "100"), ref(id, "200"));
        Entity first = entities.getFirst();
        assertThat(first.getTitle()).isEqualTo("Engineering");
        assertThat(first.getObservedAt()).isEqualTo(Timestamp.newBuilder().setSeconds(NOW.getEpochSecond()).build());
        assertThat(first.getSourceUri()).isEqualTo(fake.baseUrl() + "/spaces/ENG");
        assertThat(first.getRevisionId()).isEqualTo(ConfluenceEntities.revision(first));
        assertThat(first.getPartial()).isFalse();
        assertThat(first.getPayload().getTypeUrl()).isEqualTo("type.googleapis.com/ai.pipestream.confluence.v1.Space");
        Space space = unpack(first);
        assertThat(space.getId()).isEqualTo("100");
        assertThat(space.getKey()).isEqualTo("ENG");
        assertThat(space.getName()).isEqualTo("Engineering");
        assertThat(space.getType()).isEqualTo(SpaceType.SPACE_TYPE_GLOBAL);
        assertThat(space.getStatus()).isEqualTo(SpaceStatus.SPACE_STATUS_CURRENT);
        assertThat(fake.requestsTo(SPACES).getFirst().params()).containsExactlyInAnyOrderEntriesOf(
                Map.of("limit", "50", "description-format", "view"));
    }

    @Test
    void discoverMarksASpaceReadOtherwiseThanAPassReadsItPartial() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        ConnectionContext context = catalog.context(connect(settings().build(), "token-123").getConnectionId());

        assertThat(discover(DiscoverRequest.newBuilder().setConnection(context)
                .setOptions(Any.pack(DiscoverOptions.newBuilder()
                        .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_VIEW).build()))
                .build()).getFirst().getPartial()).isFalse();
        assertThat(discover(DiscoverRequest.newBuilder().setConnection(context)
                .setOptions(Any.pack(DiscoverOptions.newBuilder()
                        .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_PLAIN).build()))
                .build()).getFirst().getPartial()).isTrue();
        assertThat(fake.lastTo(SPACES).params()).containsEntry("description-format", "plain");
        assertThat(discover(DiscoverRequest.newBuilder().setConnection(context)
                .setOptions(Any.pack(DiscoverOptions.newBuilder().setIncludeIcon(true).build()))
                .build()).getFirst().getPartial()).isTrue();
    }

    @Test
    void discoverNamesTheSpaceKindOrNoKind() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        ConnectionContext context = catalog.context(connect(settings().build(), "token-123").getConnectionId());

        assertThat(discover(DiscoverRequest.newBuilder().setConnection(context).addKinds("space").build()))
                .hasSize(1);
        assertThat(code(() -> discover(DiscoverRequest.newBuilder().setConnection(context)
                .addKinds("space").addKinds("page").build()))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> discover(DiscoverRequest.newBuilder().setConnection(context)
                .setParent(ref(context.getConnectionId(), "100")).build()))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> discover(DiscoverRequest.newBuilder().setConnection(context).setLimit(-1).build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> discover(DiscoverRequest.newBuilder().setConnection(context)
                .setOptions(Any.pack(settings().build())).build()))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void discoverStopsAtTheLimitWithoutReadingTheNextPage() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson("c2",
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"),
                ConfluenceFixtures.spaceJson("200", "OPS", "Operations")));
        ConnectionContext context = catalog.context(connect(settings().build(), "token-123").getConnectionId());

        assertThat(discover(DiscoverRequest.newBuilder().setConnection(context).setLimit(1).build()))
                .extracting(entity -> entity.getRef().getNativeId()).containsExactly("100");
        assertThat(discover(DiscoverRequest.newBuilder().setConnection(context).setLimit(2).build())).hasSize(2);
        assertThat(fake.requestsTo(SPACES)).hasSize(2)
                .allSatisfy(request -> assertThat(request.params()).doesNotContainKey("cursor"));
    }

    @Test
    void discoverSendsEveryOptionAsTheSpacesQuery() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null));
        ConnectionContext context = catalog.context(connect(settings().build(), "token-123").getConnectionId());

        discover(DiscoverRequest.newBuilder().setConnection(context).setOptions(Any.pack(DiscoverOptions.newBuilder()
                .addSpaceKeys("ENG").addSpaceKeys("OPS")
                .addSpaceIds("100")
                .setType(SpaceType.SPACE_TYPE_KNOWLEDGE_BASE)
                .setStatus(SpaceStatus.SPACE_STATUS_ARCHIVED)
                .addLabels("team").addLabels("public")
                .setFavoritedBy("acc-1")
                .setNotFavoritedBy("acc-2")
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_NAME).setDescending(true))
                .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_VIEW)
                .setIncludeIcon(true)
                .build())).build());

        assertThat(fake.lastTo(SPACES).params()).containsExactlyInAnyOrderEntriesOf(Map.ofEntries(
                Map.entry("limit", "100"),
                Map.entry("keys", "ENG,OPS"),
                Map.entry("ids", "100"),
                Map.entry("type", "knowledge_base"),
                Map.entry("status", "archived"),
                Map.entry("labels", "team,public"),
                Map.entry("favorited-by", "acc-1"),
                Map.entry("not-favorited-by", "acc-2"),
                Map.entry("sort", "-name"),
                Map.entry("description-format", "view"),
                Map.entry("include-icon", "true")));
    }

    @Test
    void discoverCoversTheConnectionsSpaceKeysUnlessTheOptionsNameOthers() {
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null));
        ConnectionContext context = catalog.context(
                connect(settings().addSpaceKeys("ENG").addSpaceKeys("DOCS").build(), "token-123").getConnectionId());

        discover(DiscoverRequest.newBuilder().setConnection(context).build());
        assertThat(fake.lastTo(SPACES).params()).containsEntry("keys", "ENG,DOCS");

        discover(DiscoverRequest.newBuilder().setConnection(context)
                .setOptions(Any.pack(DiscoverOptions.newBuilder().addSpaceKeys("OPS").build())).build());
        assertThat(fake.lastTo(SPACES).params()).containsEntry("keys", "OPS");
    }

    @Test
    void discoverFailsWithConfluencesRefusal() {
        fake.stub(SPACES, new FakeConfluenceServer.Stub(403, "{\"message\": \"no access\"}", Map.of()));
        ConnectionContext context = catalog.context(connect(settings().build(), "token-123").getConnectionId());

        assertThat(code(() -> discover(DiscoverRequest.newBuilder().setConnection(context).build())))
                .isEqualTo(Status.Code.PERMISSION_DENIED);
    }

    @Test
    void discoverWithCredentialsConfluenceRejectsIsUnauthenticatedWithTheContractsReason() throws Exception {
        fake.stub(SPACES, new FakeConfluenceServer.Stub(401, "{\"message\": \"bad credentials\"}", Map.of()));
        ConnectionContext context = catalog.context(connect(settings().build(), "token-123").getConnectionId());

        try {
            discover(DiscoverRequest.newBuilder().setConnection(context).build());
            throw new AssertionError("the call did not fail");
        } catch (StatusRuntimeException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
            assertThat(e.getStatus().getDescription()).doesNotContain("token-123");
            assertThat(ConnectorErrorsTest.reasons(e)).containsExactly("UPSTREAM_UNAUTHENTICATED");
        }
    }

    // ======================================================================
    // THE CONNECTION CONTEXT AND THE CALLS NOT SERVED YET
    // ======================================================================

    @Test
    void aContextThatCannotReachASiteIsRefusedBeforeAnyRequest() {
        Any secrets = Any.pack(ConnectorSecrets.newBuilder().setApiToken("token-123").build());
        List<ConnectionContext> refused = List.of(
                ConnectionContext.getDefaultInstance(),
                ConnectionContext.newBuilder().setSettings(Any.pack(settings().build())).build(),
                ConnectionContext.newBuilder().setSecrets(secrets).build(),
                ConnectionContext.newBuilder().setSettings(secrets).setSecrets(secrets).build(),
                ConnectionContext.newBuilder().setSettings(Any.pack(settings().build()))
                        .setSecrets(Any.pack(settings().build())).build(),
                context(settings().clearBaseUrl().build(), "token-123"),
                context(settings().clearEmail().build(), "token-123"),
                context(settings().build(), " "),
                context(settings().setPageSize(-1).build(), "token-123"),
                context(settings().setMaxAttachmentBytes(-1).build(), "token-123"),
                context(settings().setBodyFormat(BodyFormat.BODY_FORMAT_RENDERED_XHTML).build(), "token-123"),
                context(settings().setBaseUrl("not a url").build(), "token-123"),
                context(settings().setApiBaseUrl("not a url").build(), "token-123"),
                context(settings().setApiBaseUrl("ftp://api.example.invalid/wiki").build(), "token-123"),
                context(settings().setApiBaseUrl("/ex/confluence/cloud/wiki").build(), "token-123"));

        for (ConnectionContext context : refused) {
            assertThat(code(() -> connector.probe(ProbeRequest.newBuilder().setConnection(context).build())))
                    .as(context.toString()).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(code(() -> discover(DiscoverRequest.newBuilder().setConnection(context).build())))
                    .as(context.toString()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
        assertThat(code(() -> connector.probe(ProbeRequest.newBuilder()
                .setConnection(context(settings().build(), "token-123")).setLimit(-1).build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aConnectionWithAnApiBaseUrlSendsItsCallsThereAndKeepsItsLinksOnTheSite() {
        String gateway = "/ex/confluence/11111111-2222-3333-4444-555555555555";
        String site = "https://example.invalid/wiki";
        fake.stub(gateway + CURRENT_USER, """
                {"type": "known", "accountId": "acc-bot", "accountType": "atlassian", "displayName": "Bot"}
                """);
        fake.stub(gateway + SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        Connection connection = connect(settings().setBaseUrl(site)
                .setApiBaseUrl(fake.baseUrl().replace("/wiki", gateway + "/wiki/")).build(), "token-123");
        ConnectionContext context = catalog.context(connection.getConnectionId());

        ProbeResponse probe = connector.probe(ProbeRequest.newBuilder().setConnection(context).build());
        List<Entity> entities = discover(DiscoverRequest.newBuilder().setConnection(context).build());

        assertThat(probe.getErrorMessage()).isEmpty();
        assertThat(probe.getOk()).isTrue();
        assertThat(probe.getIdentity()).isEqualTo("acc-bot");
        assertThat(entities).extracting(Entity::getSourceUri).containsExactly(site + "/spaces/ENG");
        assertThat(fake.requests()).isNotEmpty().allSatisfy(request ->
                assertThat(request.path()).startsWith(gateway + "/wiki/"));
        assertThat(fake.lastTo(gateway + CURRENT_USER).authorization())
                .isEqualTo(basic("bot@pipestream.ai", "token-123"));
    }

    @Test
    void aChangedApiBaseUrlIsTheOneTheNextCallOfTheConnectionSends() {
        String first = "/ex/confluence/first";
        String second = "/ex/confluence/second";
        for (String gateway : List.of(first, second)) {
            fake.stub(gateway + CURRENT_USER, """
                    {"type": "known", "accountId": "acc-bot", "accountType": "atlassian", "displayName": "Bot"}
                    """);
            fake.stub(gateway + SPACES, ConfluenceFixtures.spaceListJson(null));
        }

        for (String gateway : List.of(first, second)) {
            ConnectionContext context = ConnectionContext.newBuilder(context(settings()
                    .setApiBaseUrl(fake.baseUrl().replace("/wiki", gateway + "/wiki")).build(), "token-123"))
                    .setConnectionId("one-connection").build();
            assertThat(connector.probe(ProbeRequest.newBuilder().setConnection(context).build()).getOk())
                    .as(gateway).isTrue();
        }

        assertThat(fake.requestsTo(first + CURRENT_USER)).hasSize(1);
        assertThat(fake.requestsTo(second + CURRENT_USER)).hasSize(1);
    }

    @Test
    void theCallsNotServedYetAnswerUnimplemented() {
        assertThat(code(() -> connector.invokeAction(InvokeActionRequest.getDefaultInstance())
                .forEachRemaining(event -> {
                }))).isEqualTo(Status.Code.UNIMPLEMENTED);
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    /** A call that may fail with a status. */
    private interface Call {
        void run() throws Exception;
    }

    private static Status.Code code(Call call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        return Status.Code.OK;
    }

    private ConnectorRegistration register() {
        return catalogStub.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(ENDPOINT).build())
                .getRegistration();
    }

    /** Registers the connector when it is not registered yet and creates a connection of it. */
    private Connection connect(ConnectorSettings settings, String token) {
        if (catalog.listConnectors().getConnectorsCount() == 0) {
            register();
        }
        return catalogStub.createConnection(CreateConnectionRequest.newBuilder()
                .setConnection(Connection.newBuilder()
                        .setConnectorId("confluence")
                        .setDisplayName("test site")
                        .setSettings(Any.pack(settings))
                        .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken(token).build())))
                .build()).getConnection();
    }

    private ConnectorSettings.Builder settings() {
        return ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai");
    }

    private static ConnectionContext context(ConnectorSettings settings, String token) {
        return ConnectionContext.newBuilder()
                .setConnectionId("unsaved")
                .setSettings(Any.pack(settings))
                .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken(token).build()))
                .build();
    }

    private List<Entity> discover(DiscoverRequest request) {
        List<Entity> entities = new ArrayList<>();
        connector.discover(request).forEachRemaining((DiscoverResponse response) -> entities.add(response.getEntity()));
        return entities;
    }

    private static Space unpack(Entity entity) {
        try {
            return entity.getPayload().unpack(Space.class);
        } catch (InvalidProtocolBufferException e) {
            throw new AssertionError(e);
        }
    }

    private static EntityRef ref(String connectionId, String spaceId) {
        return EntityRef.newBuilder().setConnectorId("confluence").setConnectionId(connectionId)
                .setKind("space").setNativeId(spaceId).build();
    }

    private static String basic(String email, String token) {
        return "Basic " + Base64.getEncoder().encodeToString((email + ":" + token).getBytes(StandardCharsets.UTF_8));
    }
}
