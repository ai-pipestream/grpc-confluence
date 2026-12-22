package ai.pipestream.confluence.output;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.integration.sinks.SinkServer;
import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF sink process loads this connector's rule files and writes its bundle. */
class ConfluenceOkfSinkTest {

    private static final byte[] PNG = {(byte) 0x89, 0x50, 0x4e, 0x47};
    private static final String PLAINTEXT = "plaintext";
    private static final GrpcTransport TRANSPORT = GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, PLAINTEXT));

    @TempDir
    Path root;

    private final List<String> contentReads = new CopyOnWriteArrayList<>();
    private Server core;

    /** Starts the part of the core the sink reads content from: every entity's bytes are {@link #PNG}. */
    @BeforeEach
    void startCore() throws Exception {
        core = TRANSPORT.server(0).addService(new EntityServiceGrpc.EntityServiceImplBase() {
            @Override
            public void readContent(ReadContentRequest request, StreamObserver<ReadContentResponse> out) {
                contentReads.add(request.getReference());
                out.onNext(ReadContentResponse.newBuilder().setHeader(Content.newBuilder().setSizeBytes(PNG.length))
                        .build());
                out.onNext(ReadContentResponse.newBuilder().setChunk(ByteString.copyFrom(PNG)).build());
                out.onCompleted();
            }
        }).build().start();
    }

    @AfterEach
    void stopCore() {
        core.shutdownNow();
    }

    @Test
    void aDeliveredPageLandsInTheConnectionsBundle() throws Exception {
        Path bundle = deliver(entity("page", "200", Page.newBuilder().setId("200").setTitle("Release notes")
                .setSpaceId("S1").setWebUrl("https://example.invalid/wiki/pages/200").build()).build());

        assertThat(Files.readString(bundle.resolve("okf/pages/200.md"), StandardCharsets.UTF_8))
                .contains("Release notes");
        assertThat(bundle.resolve("bundle.zip")).isNotEmptyFile();
        assertThat(contentReads).isEmpty();
    }

    @Test
    void aCrawledAttachmentIsWrittenWithTheBytesItRefersTo() throws Exception {
        String download = "https://example.invalid/wiki/download/a1";
        String claimCheck = "claim-check-of-a1";
        // As the core delivers it: its claim check is on the envelope, and the payload holds no bytes.
        Entity attachment = entity("attachment", "a1", Attachment.newBuilder().setId("a1").setTitle("diagram.png")
                .setPageId("200").setMediaType("image/png").setFileSize(PNG.length).setDownloadUrl(download).build())
                .setRevisionId("r7")
                .setContent(Content.newBuilder().setMediaType("image/png").setSizeBytes(PNG.length)
                        .setReference(claimCheck))
                .build();

        Path bundle = deliver(attachment);

        assertThat(contentReads).containsExactly(claimCheck);
        assertThat(Files.readString(bundle.resolve("okf/attachments/a1.md"), StandardCharsets.UTF_8))
                .contains("title: diagram.png", "sha256: \"sha256:"
                        + "0f4636c78f65d3639ece5a064b5ae753e3408614a14fb18ab4d7540d2c248543\"")
                .doesNotContain("capture:");
        try (GZIPInputStream warc = new GZIPInputStream(Files.newInputStream(bundle.resolve("bundle.warc.gz")))) {
            assertThat(WarcParse.parse(warc.readAllBytes())).filteredOn(record -> download.equals(record.targetUri()))
                    .singleElement().satisfies(record -> {
                        assertThat(record.type()).isEqualTo("resource");
                        assertThat(record.block()).isEqualTo(PNG);
                        assertThat(record.headers().get("Content-Type")).isEqualTo("image/png");
                    });
        }
    }

    private static Entity.Builder entity(String kind, String nativeId, Message payload) {
        return Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("confluence")
                .setConnectionId("conn-1").setKind(kind).setNativeId(nativeId)).setPayload(Any.pack(payload));
    }

    /** Delivers one entity to a sink process with this connector's rules and returns the bundle it wrote. */
    private Path deliver(Entity entity) throws Exception {
        Path plugins = Files.createDirectories(root.resolve("plugins"));
        OkfPluginWriter.write(Path.of("src/main/okf/confluence.okf.txtpb"), ConfluenceEntity.getDescriptor().getFile(),
                plugins);
        Path bundles = Files.createDirectories(root.resolve("bundles"));
        DeliverRequest delivery = DeliverRequest.newBuilder().setDeliveryId("d1").setBindingId("okf")
                .setRunId("run-1").setSettings(Any.pack(OkfSinkSettings.newBuilder()
                        .setFilesystem(FilesystemSinkSettings.newBuilder().setDirectory(bundles.toString()))
                        .setQuiet(Duration.getDefaultInstance()).build()))
                .setChange(Change.newBuilder().setChangeId("c1").setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                        .setRowVersion(1).setEntity(entity))
                .build();
        try (SinkServer server = SinkServer.start(Map.of(GrpcTransport.ENV_SECURITY, PLAINTEXT,
                SinkServer.ENV_SINK_ID, "okf",
                SinkServer.ENV_GRPC_PORT, "0", SinkServer.ENV_PLUGIN_DIR, plugins.toString(),
                SinkServer.ENV_STATE_JDBC_URL, "jdbc:sqlite:" + root.resolve("okf.db"),
                SinkServer.ENV_SECRET_KEY, Base64.getEncoder().encodeToString(new byte[32]),
                SinkServer.ENV_INTEGRATION_TARGET, "localhost:" + core.getPort()))) {
            ManagedChannel channel = TRANSPORT.channel("localhost:" + server.port()).build();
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

                Path bundle = bundles.resolve("confluence/conn-1");
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!Files.exists(bundle.resolve("bundle.warc.gz")) && System.nanoTime() < deadline) {
                    Thread.sleep(50);
                }
                return bundle;
            } finally {
                channel.shutdownNow();
            }
        }
    }
}
