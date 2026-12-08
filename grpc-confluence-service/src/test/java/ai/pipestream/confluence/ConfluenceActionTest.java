package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.GetAppPropertyRequest;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.confluence.v1.GetPageResponse;
import ai.pipestream.confluence.v1.GetSpaceRequest;
import ai.pipestream.confluence.v1.ListAppPropertiesRequest;
import ai.pipestream.confluence.v1.ListAppPropertiesResponse;
import ai.pipestream.confluence.v1.ListPagesRequest;
import ai.pipestream.confluence.v1.ListPagesResponse;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Message;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * InvokeAction of the connector platform's {@code ConnectorService} against
 * the fake site, called with the context the platform's catalog resolves:
 * every rpc of {@code ConfluenceService} that reads is a custom action that
 * answers what the rpc answers.
 */
class ConfluenceActionTest {

    private static final String V2 = "/wiki/api/v2/";

    private final List<String[]> spaces = new CopyOnWriteArrayList<>();
    private FakeConfluenceServer fake;
    private ConfluenceConnectorGrpcService service;
    private PlatformStack platform;
    private String connectionId;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO));
        platform = PlatformStack.start(service);
        EngSite.stub(fake, spaces);
        fake.stub(V2 + "spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
        fake.stub(V2 + "pages/200", ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()));
        connectionId = platform.connect(settings().build(), "token-123").getConnectionId();
    }

    @AfterEach
    void stopStack() {
        platform.close();
        service.close();
        fake.close();
    }

    // ======================================================================
    // WHAT THE CONNECTOR DECLARES
    // ======================================================================

    @Test
    void everyRpcIsServedByAGenericActionOrIsDeclaredOrChangesConfluence() {
        Set<String> declared = new TreeSet<>();
        actions().forEach(action -> declared.add(action.getCustomActionId()));
        Set<String> reading = new TreeSet<>();
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            int claims = (ConfluenceActions.GENERIC.containsKey(rpc) ? 1 : 0)
                    + (ConfluenceActions.MUTATING.contains(rpc) ? 1 : 0)
                    + (declared.contains(ConfluenceActions.id(rpc)) ? 1 : 0);
            assertThat(claims).as("rpc %s is one of: served by a generic action, changing, a custom action", rpc)
                    .isEqualTo(1);
            if (declared.contains(ConfluenceActions.id(rpc))) {
                reading.add(rpc);
            }
        }
        assertThat(declared).hasSameSizeAs(reading).hasSize(107);
        Set<String> writes = new TreeSet<>(ConfluenceWriteRoutes.rpcs());
        writes.removeAll(ConfluenceWriteRoutes.STREAMING);
        assertThat(ConfluenceActions.MUTATING).as("the rpcs that change Confluence are the write rpcs")
                .containsExactlyInAnyOrderElementsOf(writes);
    }

    @Test
    void anActionNamesItsRpcAndTheTypesTheDescriptorCarries() {
        ConnectorDescriptor descriptor = platform.connector().describe(DescribeRequest.getDefaultInstance())
                .getConnector();
        Set<String> messages = new HashSet<>();
        for (FileDescriptorProto file : descriptor.getTypes().getFileList()) {
            file.getMessageTypeList().forEach(type -> messages.add(file.getPackage() + "." + type.getName()));
        }
        assertThat(descriptor.getCustomActionsList()).allSatisfy(action -> {
            assertThat(action.getCustomActionId()).matches("[a-z][a-z0-9_]*");
            assertThat(action.getDisplayName()).isNotBlank();
            assertThat(action.getDescription()).isNotBlank();
            assertThat(action.getKindsList()).as("an action runs on the connection").isEmpty();
            assertThat(action.getMutating()).isFalse();
            assertThat(messages).contains(action.getRequestType(), action.getResponseType());
        });
        CustomAction getPage = descriptor.getCustomActionsList().stream()
                .filter(action -> action.getCustomActionId().equals("get_page")).findFirst().orElseThrow();
        assertThat(getPage.getDisplayName()).isEqualTo("Get page");
        assertThat(getPage.getRequestType()).isEqualTo("ai.pipestream.confluence.v1.GetPageRequest");
        assertThat(getPage.getResponseType()).isEqualTo("ai.pipestream.confluence.v1.GetPageResponse");
    }

    // ======================================================================
    // RUNNING AN ACTION
    // ======================================================================

    @Test
    void aUnaryActionAnswersTheRpcsResponseAsOneResult() throws Exception {
        List<InvokeActionResponse> frames = invoke("get_page", GetPageRequest.newBuilder().setId("200").build());

        assertThat(frames).hasSize(1);
        GetPageResponse response = frames.getFirst().getResult().unpack(GetPageResponse.class);
        assertThat(response.getPage().getId()).isEqualTo("200");
        assertThat(response.getPage().getTitle()).isEqualTo("Design Doc");
        assertThat(fake.lastTo(V2 + "pages/200").authorization()).startsWith("Basic ");
    }

    @Test
    void aStreamingActionAnswersOneResultForEachResponse() throws Exception {
        List<InvokeActionResponse> frames = invoke("list_pages", ListPagesRequest.newBuilder().setSpaceId("100")
                .build());

        assertThat(frames).hasSize(2).allSatisfy(frame -> assertThat(frame.hasResult()).isTrue());
        assertThat(frames.getFirst().getResult().unpack(ListPagesResponse.class).getPage().getId())
                .isEqualTo("200");
    }

    @Test
    void theCallsOfAStubAnswerTheSameThroughTheirActions() throws Exception {
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").build();
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(new ConfluenceGrpcService(config, new ConfluenceClient(config),
                        ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES))
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        ActionShadow shadow = new ActionShadow();
        try {
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub = ConfluenceServiceGrpc
                    .newBlockingStub(ClientInterceptors.intercept(channel, shadow));
            stub.getPage(GetPageRequest.newBuilder().setId("200").build());
            stub.getSpace(GetSpaceRequest.newBuilder().setId("100").build());
            stub.listPages(ListPagesRequest.newBuilder().setSpaceId("100").build()).forEachRemaining(page -> { });
            // A caller that stops after the first page.
            io.grpc.Context.CancellableContext context = io.grpc.Context.current().withCancellation();
            context.run(() -> stub.listPages(ListPagesRequest.newBuilder().setSpaceId("100").build()).next());
            context.cancel(null);
            assertThat(code(() -> stub.getPage(GetPageRequest.newBuilder().setId("999").build())))
                    .isEqualTo(Status.Code.NOT_FOUND);
            // A 401 is the rpc's PERMISSION_DENIED and the action's UNAUTHENTICATED.
            fake.stub(V2 + "pages/401", new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
            assertThat(code(() -> stub.getPage(GetPageRequest.newBuilder().setId("401").build())))
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
            // The connection names no Forge app: the action is refused, the rpc asks Confluence.
            fake.stub(V2 + "app/properties", new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
            assertThat(code(() -> stub.listAppProperties(ListAppPropertiesRequest.getDefaultInstance())
                    .forEachRemaining(property -> { }))).isEqualTo(Status.Code.PERMISSION_DENIED);
            // Not an action: a write is not made again.
            fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(
                    ConfluenceFixtures.pageJson("900", "100", "New", EngSite.T2.toString())));
            stub.createPage(CreatePageRequest.newBuilder().setSpaceId("100").setTitle("New").build());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (shadow.calls().size() < 8 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            fake.clearRequests();

            Map<String, String> outcomes = shadow.replay(platform.connector(), platform.context(connectionId),
                    Map.of("list_app_properties", Status.Code.FAILED_PRECONDITION));

            assertThat(outcomes).containsOnlyKeys("get_page", "get_space", "list_pages", "list_app_properties");
            assertThat(outcomes).containsEntry("list_app_properties", "REFUSED_FAILED_PRECONDITION");
            assertThat(outcomes.values()).allMatch(ActionShadow::passed);
            outcomes.remove("list_app_properties");
            assertThat(outcomes.values()).containsOnly(ActionShadow.OK);
            assertThat(ActionShadow.passed("STATUS_UNAUTHENTICATED_NOT_PERMISSION_DENIED")).isFalse();
            assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::method)
                    .containsOnly("GET");
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    @Test
    void everyDeclaredActionReachesTheHandlerOfItsRpc() {
        for (CustomAction action : actions()) {
            MethodDescriptor<?, ?> method = ConfluenceActions.method(action.getCustomActionId());
            Message empty = (Message) ((MethodDescriptor.PrototypeMarshaller<?>) method.getRequestMarshaller())
                    .getMessagePrototype();
            Status.Code code = code(() -> invoke(action.getCustomActionId(), empty));
            assertThat(code).as("%s with an empty request", action.getCustomActionId())
                    .isNotIn(Status.Code.UNIMPLEMENTED, Status.Code.UNKNOWN);
        }
    }

    // ======================================================================
    // APP PROPERTIES
    // ======================================================================

    @Test
    void anAppPropertyActionGoesThroughTheForgeAppTheConnectionNames() throws Exception {
        String trigger = fake.baseUrl().replace("/wiki", "") + "/trigger";
        fake.stub("POST", "/trigger", 200,
                "{\"status\":200,\"body\":{\"results\":[{\"key\":\"k\",\"value\":\"x\"}],\"_links\":{}}}");
        String withApp = platform.connect(settings().setForgeAppUrl(trigger).build(), ConnectorSecrets.newBuilder()
                .setApiToken("token-123").setForgeAppSecret("trigger-secret").build()).getConnectionId();

        List<InvokeActionResponse> frames = new ArrayList<>();
        platform.connector().invokeAction(InvokeActionRequest.newBuilder()
                .setConnection(platform.context(withApp)).setCustomActionId("list_app_properties")
                .setRequest(Any.pack(ListAppPropertiesRequest.getDefaultInstance())).build())
                .forEachRemaining(frames::add);

        assertThat(frames).hasSize(1);
        assertThat(frames.getFirst().getResult().unpack(ListAppPropertiesResponse.class).getProperty().getCustomKey())
                .isEqualTo("k");
        FakeConfluenceServer.RecordedRequest sent = fake.lastTo("POST", "/trigger");
        assertThat(sent.authorization()).isNull();
        assertThat(sent.headers().get("x-pipestream-queue-secret")).isEqualTo("trigger-secret");
        assertThat(fake.requestsTo("/wiki/api/v2/app/properties")).isEmpty();
    }

    @Test
    void anAppPropertyActionOfAConnectionWithNoForgeAppIsRefusedBeforeConfluenceIsCalled() {
        assertThat(code(() -> invoke("list_app_properties", ListAppPropertiesRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> invoke("get_app_property", GetAppPropertyRequest.newBuilder().setKey("k").build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aForgeAppWithoutItsSecretOrOverPlainHttpIsRefused() {
        ConnectorSecrets token = ConnectorSecrets.newBuilder().setApiToken("token-123").build();
        List<ConnectionContext> refused = List.of(
                platform.context(platform.connect(settings().setForgeAppUrl("https://app.example/trigger").build(),
                        token).getConnectionId()),
                platform.context(platform.connect(settings().setForgeAppUrl("http://app.example/trigger").build(),
                        token.toBuilder().setForgeAppSecret("s").build()).getConnectionId()));

        assertThat(refused).allSatisfy(connection -> assertThat(code(() -> platform.connector()
                .invokeAction(InvokeActionRequest.newBuilder().setConnection(connection)
                        .setCustomActionId("get_page")
                        .setRequest(Any.pack(GetPageRequest.newBuilder().setId("200").build())).build())
                .forEachRemaining(frame -> { }))).isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // WHAT IS REFUSED
    // ======================================================================

    @Test
    void anActionTheConnectorDoesNotDeclareIsUnimplementedWithTheContractsReason() throws Exception {
        for (String id : List.of("", "no_such_action", "create_page", "sync", "mutate", "get_page:1")) {
            try {
                invoke(id, GetPageRequest.newBuilder().setId("200").build());
                throw new AssertionError(id + " was run");
            } catch (StatusRuntimeException e) {
                assertThat(e.getStatus().getCode()).as(id).isEqualTo(Status.Code.UNIMPLEMENTED);
                assertThat(ConnectorErrorsTest.reasons(e)).as(id).containsExactly("ACTION_UNSUPPORTED");
            }
        }
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aRequestTheActionCannotTakeIsRefusedBeforeConfluenceIsCalled() {
        InvokeActionRequest.Builder getPage = InvokeActionRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setCustomActionId("get_page");
        List<InvokeActionRequest> refused = List.of(
                getPage.clone().build(),
                getPage.clone().setRequest(Any.pack(GetSpaceRequest.newBuilder().setId("100").build())).build(),
                getPage.clone().setRequest(Any.newBuilder().setTypeUrl(
                        "type.googleapis.com/ai.pipestream.confluence.v1.GetPageRequest")
                        .setValue(com.google.protobuf.ByteString.copyFromUtf8("\u0000not a message"))).build(),
                getPage.clone().setRequest(Any.pack(GetPageRequest.newBuilder().setId("200")
                        .setConnectionId("another").build())).build(),
                getPage.clone().setRequest(Any.pack(GetPageRequest.newBuilder().setId("200").build()))
                        .setTarget(EntityRef.newBuilder().setKind("page").setNativeId("200")).build(),
                InvokeActionRequest.newBuilder().setCustomActionId("get_page")
                        .setRequest(Any.pack(GetPageRequest.newBuilder().setId("200").build())).build());

        assertThat(refused).allSatisfy(request -> assertThat(code(() -> platform.connector().invokeAction(request)
                .forEachRemaining(frame -> { }))).isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aFailedActionEndsWithTheStatusAndTheReasonOfTheContract() throws Exception {
        assertThat(code(() -> invoke("get_page", GetPageRequest.newBuilder().setId("999").build())))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> invoke("get_page", GetPageRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);

        fake.stub(V2 + "pages/200", new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
        try {
            invoke("get_page", GetPageRequest.newBuilder().setId("200").build());
            throw new AssertionError("the action did not fail");
        } catch (StatusRuntimeException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
            assertThat(e.getStatus().getDescription()).doesNotContain("token-123");
            assertThat(ConnectorErrorsTest.reasons(e)).containsExactly("UPSTREAM_UNAUTHENTICATED");
        }
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private ConnectorSettings.Builder settings() {
        return ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai");
    }

    private List<CustomAction> actions() {
        return platform.connector().describe(DescribeRequest.getDefaultInstance()).getConnector()
                .getCustomActionsList();
    }

    private List<InvokeActionResponse> invoke(String actionId, Message request) {
        List<InvokeActionResponse> frames = new ArrayList<>();
        platform.connector().withDeadlineAfter(30, TimeUnit.SECONDS).invokeAction(InvokeActionRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setCustomActionId(actionId)
                .setRequest(Any.pack(request)).build()).forEachRemaining(frames::add);
        return frames;
    }

    private static Status.Code code(Runnable call) {
        try {
            call.run();
            return Status.Code.OK;
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        }
    }
}
