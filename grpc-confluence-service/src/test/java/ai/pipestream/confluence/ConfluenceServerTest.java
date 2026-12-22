package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.DescriptorProtos;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.reflection.v1.ServerReflectionGrpc;
import io.grpc.reflection.v1.ServerReflectionRequest;
import io.grpc.reflection.v1.ServerReflectionResponse;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import com.google.protobuf.ByteString;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ConfluenceServer#startNetty} end to end: a real Netty socket,
 * the health service reporting SERVING once listening, and reflection
 * serving the facade's descriptor.
 */
class ConfluenceServerTest {

    private Server server;
    private ManagedChannel channel;

    @AfterEach
    void stopStack() {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    private void startOnEphemeralPort() throws Exception {
        server = ConfluenceServer.startNetty(Transports.PLAINTEXT, 0,
                new ConfluenceServiceGrpc.ConfluenceServiceImplBase() {
                });
        channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                .usePlaintext()
                .build();
    }

    @Test
    void bindsTheEphemeralPortAndServesHealth() throws Exception {
        startOnEphemeralPort();

        assertThat(server.getPort()).isPositive();
        HealthCheckResponse response = HealthGrpc.newBlockingStub(channel)
                .check(HealthCheckRequest.getDefaultInstance());
        assertThat(response.getStatus())
                .isEqualTo(HealthCheckResponse.ServingStatus.SERVING);
    }

    @Test
    void aCallWithoutAnAcceptedTokenIsRefused() throws Exception {
        server = ConfluenceServer.startNetty(GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                GrpcTransport.ENV_AUTH_TOKENS, "core-token")), 0,
                new ConfluenceServiceGrpc.ConfluenceServiceImplBase() {
                });
        channel = Transports.PLAINTEXT.channel("127.0.0.1:" + server.getPort()).build();

        assertThatThrownBy(() -> ConfluenceServiceGrpc.newBlockingStub(channel)
                .getPage(GetPageRequest.getDefaultInstance()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, refused ->
                        assertThat(GrpcTransport.callerRefused(refused)).as(refused.getMessage()).isTrue());
        assertThat(HealthGrpc.newBlockingStub(channel).check(HealthCheckRequest.getDefaultInstance()).getStatus())
                .as("health is served to every caller").isEqualTo(HealthCheckResponse.ServingStatus.SERVING);
    }

    @Test
    void reflectionServesTheFacadeDescriptorOverTcp() throws Exception {
        startOnEphemeralPort();

        ServerReflectionGrpc.ServerReflectionStub reflection =
                ServerReflectionGrpc.newStub(channel);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<ServerReflectionResponse> response = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        StreamObserver<ServerReflectionRequest> requests = reflection.serverReflectionInfo(
                new StreamObserver<>() {
                    @Override
                    public void onNext(ServerReflectionResponse value) {
                        response.set(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        error.set(t);
                        done.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        done.countDown();
                    }
                });
        requests.onNext(ServerReflectionRequest.newBuilder()
                .setFileContainingSymbol("ai.pipestream.confluence.v1.ConfluenceService")
                .build());
        requests.onCompleted();

        assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(error.get()).isNull();
        assertThat(response.get().hasFileDescriptorResponse()).isTrue();
        List<String> files = new ArrayList<>();
        for (ByteString bytes
                : response.get().getFileDescriptorResponse().getFileDescriptorProtoList()) {
            files.add(DescriptorProtos.FileDescriptorProto.parseFrom(bytes).getName());
        }
        assertThat(files).contains("ai/pipestream/confluence/v1/confluence_service.proto");
    }

    @Test
    void aNumericSettingThatIsNotANumberIsRefusedByName() {
        assertThatThrownBy(() -> ConfluenceServer.intSetting(
                Map.of(ConfluenceServer.ENV_GRPC_PORT, "9o95"), ConfluenceServer.ENV_GRPC_PORT, 9095))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CONFLUENCE_GRPC_PORT")
                .hasMessageContaining("9o95");
        assertThatThrownBy(() -> ConfluenceServer.intSetting(
                Map.of(ConfluenceServer.ENV_DOWNLOAD_MAX_CHUNK_BYTES, "4294967296"),
                ConfluenceServer.ENV_DOWNLOAD_MAX_CHUNK_BYTES, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CONFLUENCE_DOWNLOAD_MAX_CHUNK_BYTES");
        assertThatThrownBy(() -> ConfluenceServer.longSetting(
                Map.of(ConfluenceServer.ENV_ATTACHMENT_MAX_BYTES, "25MiB"),
                ConfluenceServer.ENV_ATTACHMENT_MAX_BYTES, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CONFLUENCE_ATTACHMENT_MAX_BYTES")
                .hasMessageContaining("25MiB");
    }

    @Test
    void aNumericSettingIsReadTrimmedAndFallsBackOnlyWhenUnsetOrBlank() {
        assertThat(ConfluenceServer.intSetting(Map.of("X", " 7 "), "X", 1)).isEqualTo(7);
        assertThat(ConfluenceServer.intSetting(Map.of(), "X", 1)).isEqualTo(1);
        assertThat(ConfluenceServer.intSetting(Map.of("X", " "), "X", 1)).isEqualTo(1);
        assertThat(ConfluenceServer.longSetting(Map.of("X", "4294967296"), "X", 0L))
                .isEqualTo(4294967296L);
        assertThat(ConfluenceServer.longSetting(Map.of(), "X", 5L)).isEqualTo(5L);
    }
}
