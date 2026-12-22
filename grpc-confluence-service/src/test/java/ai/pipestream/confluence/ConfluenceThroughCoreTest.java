package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.integration.host.HostSettings;
import ai.pipestream.integration.host.IntegrationHost;
import ai.pipestream.integration.sinks.SinkServer;
import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A pass from the site to an OKF bundle through the platform's own processes: the connector server, the
 * core and the OKF sink with this connector's rules, each on its port.
 */
class ConfluenceThroughCoreTest {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(Map.of());
    private static final Path RULES = Path.of("../grpc-confluence-output/src/main/okf/confluence.okf.txtpb");

    @TempDir
    Path root;

    private FakeConfluenceServer fake;
    private ConfluenceConnectorGrpcService service;
    private Server connector;
    private IntegrationHost core;
    private SinkServer sink;
    private ManagedChannel channel;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        EngSite.stub(fake, new ArrayList<>());
        service = new ConfluenceConnectorGrpcService(
                ConfluenceLimits.DEFAULTS.withRequestGap(java.time.Duration.ZERO));
        connector = ConfluenceServer.startNetty(TRANSPORT, 0, service);
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        String secretKey = Base64.getEncoder().encodeToString(key);
        core = IntegrationHost.start(HostSettings.from(Map.of(HostSettings.ENV_GRPC_PORT, "0",
                HostSettings.ENV_SECRET_KEY, secretKey)));
        Path plugins = Files.createDirectories(root.resolve("plugins"));
        OkfPluginWriter.write(RULES, ConfluenceEntity.getDescriptor().getFile(), plugins);
        sink = SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "okf", SinkServer.ENV_GRPC_PORT, "0",
                SinkServer.ENV_PLUGIN_DIR, plugins.toString(),
                SinkServer.ENV_STATE_JDBC_URL, "jdbc:sqlite:" + root.resolve("okf.db"),
                SinkServer.ENV_SECRET_KEY, secretKey,
                SinkServer.ENV_INTEGRATION_TARGET, "localhost:" + core.port()));
        channel = TRANSPORT.channel("localhost:" + core.port()).build();
    }

    @AfterEach
    void stop() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        core.close();
        sink.close();
        connector.shutdownNow().awaitTermination();
        service.close();
        fake.close();
    }

    @Test
    void aPassPutsEveryEntityAndTheBytesOfAnAttachmentIntoTheBundle() throws Exception {
        byte[] bytes = new byte[12_345];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 31 + i / 251);
        }
        fake.stub("/wiki/download/attachments/a1/diagram.png", FakeConfluenceServer.Binary.of(bytes));
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub(EngSite.PAGES + "/200",
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()));
        // The label of the first page is on the second one too.
        fake.stub(EngSite.PAGES + "/201/labels", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.labelJson("l1", "design")));
        Path bundles = Files.createDirectories(root.resolve("bundles"));
        connect(bundles);

        assertThat(extract().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);

        LedgerServiceGrpc.LedgerServiceBlockingStub ledger = LedgerServiceGrpc.newBlockingStub(channel);
        eventually(() -> assertThat(ledger.listAssets(ListAssetsRequest.newBuilder().setConnectionId("conn-1").build())
                .getAssetsList()).hasSizeGreaterThan(30).allSatisfy(row -> assertThat(row.getStatus())
                        .as("delivery of %s: %s", row.getAssetId(), row.getErrorMessage())
                        .isEqualTo(AssetStatus.ASSET_STATUS_SYNCED)));
        String download = fake.baseUrl() + "/download/attachments/a1/diagram.png";
        Path bundle = bundles.resolve("confluence/conn-1");
        eventually(() -> {
            assertThat(bundle.resolve("okf/pages/200.md")).content().contains("Hello Design Doc");
            assertThat(bundle.resolve("okf/labels/page_200_label_l1.md")).exists();
            assertThat(bundle.resolve("okf/labels/page_201_label_l1.md")).exists();
            assertThat(bundle.resolve("okf/attachments/a1.md")).content().contains("title: diagram.png")
                    .doesNotContain("capture:");
            try (GZIPInputStream warc = new GZIPInputStream(
                    Files.newInputStream(bundle.resolve("bundle.warc.gz")))) {
                assertThat(WarcParse.parse(warc.readAllBytes()))
                        .filteredOn(record -> download.equals(record.targetUri()))
                        .singleElement().satisfies(record -> assertThat(record.block()).isEqualTo(bytes));
            }
        });
    }

    /** Registers the connector and the sink in the core, and connects the fake site with a binding to the sink. */
    private void connect(Path bundles) {
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder()
                .setEndpoint("localhost:" + connector.getPort()).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId(ConfluenceKinds.CONNECTOR_ID).setDisplayName("test site")
                .setSettings(Any.pack(ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl())
                        .setEmail("bot@pipestream.ai").build()))
                .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken("token-123").build()))).build());
        catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("localhost:" + sink.port()).build());
        catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("okf-bundle").setSinkId("okf").setConnectionId("conn-1")
                .setSettings(Any.pack(OkfSinkSettings.newBuilder()
                        .setFilesystem(FilesystemSinkSettings.newBuilder().setDirectory(bundles.toString()))
                        .setQuiet(Duration.newBuilder().setSeconds(1)).build()))).build());
    }

    /** Runs one pass and returns the last entry of its log. */
    private WatchRunResponse extract() {
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(channel);
        String runId = entities.startExtract(StartExtractRequest.newBuilder().setConnectionId("conn-1")
                .setIncludeSecurity(true).build())
                .getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        entities.withDeadlineAfter(60, TimeUnit.SECONDS)
                .watchRun(WatchRunRequest.newBuilder().setRunId(runId).build()).forEachRemaining(log::add);
        return log.getLast();
    }

    /** A check that may read files. */
    private interface Check {
        void run() throws IOException;
    }

    /** Repeats {@code check} until it passes; after 30 seconds its failure is the test's. */
    private static void eventually(Check check) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            try {
                check.run();
                return;
            } catch (AssertionError | IOException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }
}
