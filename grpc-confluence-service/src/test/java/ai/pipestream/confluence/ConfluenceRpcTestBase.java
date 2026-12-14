package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.SyncResponse;
import ai.pipestream.confluence.ConfluenceValidator;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import io.grpc.ServerServiceDefinition;
import org.assertj.core.api.ThrowableAssert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The stack every rpc test runs against: the fake REST server, an in-process gRPC server
 * (reflection on, virtual-thread executor like the real launcher) and the generated blocking stub,
 * so every test exercises the full wire path.
 */
abstract class ConfluenceRpcTestBase {

    static final Instant T1 = Instant.parse("2024-03-01T00:00:00Z");
    static final Instant T2 = Instant.parse("2024-03-02T00:00:00Z");
    static final Instant T3 = Instant.parse("2024-03-03T00:00:00Z");
    static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();

    FakeConfluenceServer fake;
    ConfluenceConnectorConfig config;
    ConfluenceClient client;
    Server server;
    ManagedChannel channel;
    ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        config = ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai")
                .apiToken("token-123")
                .build();
        client = new ConfluenceClient(config.baseUrl(), config.email(), config.apiToken(),
                Duration.ZERO);
        startServer(ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .build());
    }

    void startServer(ConfluenceGrpcService service) throws Exception {
        startServer(service.bindService());
    }

    void startServer(ServerServiceDefinition service) throws Exception {
        server = InProcessServerBuilder.forName("confluence-facade-test")
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(service)
                .addService(ProtoReflectionServiceV1.newInstance())
                .build().start();
        channel = InProcessChannelBuilder.forName("confluence-facade-test").build();
        stub = ConfluenceServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stopStack() {
        channel.shutdownNow();
        server.shutdownNow();
        fake.close();
    }

    static void assertInvalid(ThrowableAssert.ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    static ContentRef ref(ContentType type, String id) {
        return ContentRef.newBuilder().setType(type).setId(id).build();
    }

    /** Stubs one ENG space with one page (plus full sub-entities) and one blog post. */
    void stubWorkspace() {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());

        fake.stub("/wiki/api/v2/pages",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString())));
        fake.stub("/wiki/api/v2/pages/200/footer-comments",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.footerCommentJson("c1", "200")));
        fake.stub("/wiki/api/v2/pages/200/inline-comments", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/pages/200/attachments",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.attachmentJson("a1", "200")));
        fake.stub("/wiki/api/v2/pages/200/labels", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/pages/200/properties", ConfluenceFixtures.emptyListJson());

        fake.stub("/wiki/api/v2/blogposts",
                ConfluenceFixtures.blogPostListJson(null,
                        ConfluenceFixtures.blogPostJson("300", "100", "Release notes",
                                T1.toString())));
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub("/wiki/api/v2/blogposts/300/" + sub, ConfluenceFixtures.emptyListJson());
        }
    }

    List<SyncResponse> sync(SyncRequest request) {
        List<SyncResponse> events = new ArrayList<>();
        stub.sync(request).forEachRemaining(events::add);
        return events;
    }
}
