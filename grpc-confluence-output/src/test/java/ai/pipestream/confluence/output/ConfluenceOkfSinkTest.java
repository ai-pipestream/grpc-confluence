package ai.pipestream.confluence.output;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.integration.sinks.SinkServer;
import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.okf.OkfPluginWriter;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF sink process loads this connector's rule files and writes its bundle. */
class ConfluenceOkfSinkTest {

    @TempDir
    Path root;

    @Test
    void aDeliveredPageLandsInTheConnectionsBundle() throws Exception {
        Page page = Page.newBuilder().setId("200").setTitle("Release notes").setSpaceId("S1")
                .setWebUrl("https://example.invalid/wiki/pages/200").build();
        DeliverRequest delivery = DeliverRequest.newBuilder().setDeliveryId("d1").setBindingId("okf")
                .setRunId("run-1").setSettings(Any.pack(OkfSinkSettings.newBuilder()
                        .setFilesystem(FilesystemSinkSettings.newBuilder().setDirectory(root.resolve("bundles").toString()))
                        .setQuiet(Duration.getDefaultInstance()).build()))
                .setChange(Change.newBuilder().setChangeId("c1").setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                        .setRowVersion(1).setEntity(Entity.newBuilder().setRef(EntityRef.newBuilder()
                                .setConnectorId("confluence").setConnectionId("conn-1").setKind("page")
                                .setNativeId("200")).setPayload(Any.pack(page))))
                .build();

        Path plugins = Files.createDirectories(root.resolve("plugins"));
        OkfPluginWriter.write(Path.of("src/main/okf/confluence.okf.txtpb"), ConfluenceEntity.getDescriptor().getFile(),
                plugins);
        Path bundles = Files.createDirectories(root.resolve("bundles"));
        try (SinkServer server = SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "okf",
                SinkServer.ENV_GRPC_PORT, "0", SinkServer.ENV_PLUGIN_DIR, plugins.toString()))) {
            ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", server.port()).usePlaintext().build();
            try {
                CompletableFuture<DeliverResponse> answer = new CompletableFuture<>();
                StreamObserver<DeliverRequest> stream = SinkServiceGrpc.newStub(channel).deliver(
                        new StreamObserver<>() {
                            @Override
                            public void onNext(DeliverResponse response) {
                                answer.complete(response);
                            }

                            @Override
                            public void onError(Throwable failure) {
                                answer.completeExceptionally(failure);
                            }

                            @Override
                            public void onCompleted() {
                            }
                        });
                stream.onNext(delivery);
                stream.onCompleted();
                assertThat(answer.get(10, TimeUnit.SECONDS).getAck().getReceipt()).isEqualTo("confluence/conn-1");

                Path concept = bundles.resolve("confluence/conn-1/okf/pages/200.md");
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!Files.exists(bundles.resolve("confluence/conn-1/bundle.warc.gz")) && System.nanoTime() < deadline) {
                    Thread.sleep(50);
                }
                assertThat(Files.readString(concept, StandardCharsets.UTF_8)).contains("Release notes");
                assertThat(bundles.resolve("confluence/conn-1/bundle.zip")).isNotEmptyFile();
            } finally {
                channel.shutdownNow();
            }
        }
    }
}
