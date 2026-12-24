package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.integration.host.HostSettings;
import ai.pipestream.integration.host.IntegrationHost;
import ai.pipestream.integration.sinks.SinkServer;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.server.GrpcTransport;
import ai.pipestream.server.TestAuthority;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A pass from the site to an OKF bundle through the platform's own processes: the connector server, the
 * core and the OKF sink with this connector's rules, each on its port, under TLS and with a token of its own.
 */
class ConfluenceThroughCoreTest {

    private static final Path RULES = Path.of("../grpc-confluence-output/src/main/okf/confluence.okf.txtpb");

    private static final Duration PATIENCE = Duration.ofSeconds(60);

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
                ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO));
        TestAuthority authority = TestAuthority.in(Files.createDirectories(root.resolve("tls")));
        connector = ConfluenceServer.startNetty(
                GrpcTransport.from(secured(authority, "connector", "connector-token", "core-token")), 0, service);
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        String secretKey = Base64.getEncoder().encodeToString(key);
        Map<String, String> coreEnv = secured(authority, "core", "core-token", "sink-token,operator-token");
        coreEnv.putAll(Map.of(HostSettings.ENV_GRPC_PORT, "0", HostSettings.ENV_SECRET_KEY, secretKey));
        core = IntegrationHost.start(HostSettings.from(coreEnv));
        Path plugins = Files.createDirectories(root.resolve("plugins"));
        OkfPluginWriter.write(RULES, ConfluenceEntity.getDescriptor().getFile(), plugins);
        Map<String, String> sinkEnv = secured(authority, "sink", "sink-token", "core-token");
        sinkEnv.putAll(Map.of(SinkServer.ENV_SINK_ID, "okf", SinkServer.ENV_GRPC_PORT, "0",
                SinkServer.ENV_PLUGIN_DIR, plugins.toString(),
                SinkServer.ENV_STATE_JDBC_URL, "jdbc:sqlite:" + root.resolve("okf.db"),
                SinkServer.ENV_SECRET_KEY, secretKey,
                SinkServer.ENV_INTEGRATION_TARGET, "localhost:" + core.port()));
        sink = SinkServer.start(sinkEnv);
        channel = GrpcTransport.from(Map.of(GrpcTransport.ENV_TLS_TRUST_FILE, authority.certificate().toString(),
                GrpcTransport.ENV_CALL_TOKEN, "operator-token")).channel("localhost:" + core.port()).build();
    }

    /** The transport settings of a process with a certificate and a token of its own and the tokens it accepts. */
    private static Map<String, String> secured(TestAuthority authority, String name, String token, String accepted)
            throws Exception {
        TestAuthority.Identity identity = authority.issue(name);
        return new HashMap<>(Map.of(GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString(),
                GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString(),
                GrpcTransport.ENV_TLS_TRUST_FILE, authority.certificate().toString(),
                GrpcTransport.ENV_CALL_TOKEN, token, GrpcTransport.ENV_AUTH_TOKENS, accepted));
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
        CoreOperator operator = new CoreOperator(channel);
        operator.connect("localhost:" + connector.getPort(), "localhost:" + sink.port(), ConnectorSettings.newBuilder()
                .setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai").build(), "token-123", bundles.toString());

        assertThat(operator.extract(false, PATIENCE).getLast().getCompleted().getState())
                .isEqualTo(RunState.RUN_STATE_COMPLETED);

        CoreOperator.eventually(PATIENCE, () -> assertThat(operator.rows()).hasSizeGreaterThan(30)
                .allSatisfy(row -> assertThat(row.getStatus())
                        .as("delivery of %s: %s", row.getAssetId(), row.getErrorMessage())
                        .isEqualTo(AssetStatus.ASSET_STATUS_SYNCED)));
        String download = fake.baseUrl() + "/download/attachments/a1/diagram.png";
        Path bundle = bundles.resolve("confluence/" + CoreOperator.CONNECTION);
        CoreOperator.eventually(PATIENCE, () -> {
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

        Map<String, String> before = CoreOperator.versions(operator.rows());
        List<WatchRunResponse> second = operator.extract(true, PATIENCE);
        assertThat(second.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(second).filteredOn(entry -> entry.getConnector().hasPassCompleted()).singleElement()
                .satisfies(entry -> assertThat(entry.getConnector().getPassCompleted().getFull())
                        .as("the second pass starts from the stored cursors").isFalse());
        assertThat(CoreOperator.versions(operator.rows())).as("it changes and delivers nothing").isEqualTo(before);
    }

    @Test
    void aPassThatFailsInsideASpaceGoesOnFromThePageOfTheListingItReached() throws Exception {
        String first = ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString());
        String gone = ConfluenceFixtures.pageJson("202", "100", "Gone", EngSite.T1.toString());
        EngSite.stubEmptyChildren(fake, "pages/202");
        fake.stub(EngSite.PAGES, ConfluenceFixtures.pageListJson(null, first, EngSite.childPage(), gone));
        CoreOperator operator = new CoreOperator(channel);
        operator.connect("localhost:" + connector.getPort(), "localhost:" + sink.port(), ConnectorSettings.newBuilder()
                .setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai").build(), "token-123",
                Files.createDirectories(root.resolve("bundles")).toString());
        assertThat(operator.extract(false, PATIENCE).getLast().getCompleted().getState())
                .isEqualTo(RunState.RUN_STATE_COMPLETED);

        fake.stub(EngSite.PAGES, ConfluenceFixtures.pageListJson("p2", first));
        // The listing of the access, which comes first, gets to the end of the pages.
        fake.stubOnce(EngSite.PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson()));
        EngSite.stubListed(fake, EngSite.PAGES, "p2", new FakeConfluenceServer.Stub(401, "{}", Map.of()));
        assertThat(operator.extract(false, PATIENCE).getLast().getCompleted().getState())
                .isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(operator.checkpoint()).filteredOn(entry -> !entry.getSweepCursor().isEmpty()).singleElement()
                .satisfies(entry -> assertThat(entry.getScope().getNativeId()).isEqualTo("100"));

        EngSite.stubListed(fake, EngSite.PAGES, "p2", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageListJson(null, EngSite.childPage())));
        fake.clearRequests();
        assertThat(operator.extract(true, PATIENCE).getLast().getCompleted().getState())
                .isEqualTo(RunState.RUN_STATE_COMPLETED);

        assertThat(fake.requests()).filteredOn(request -> request.path().equals(EngSite.PAGES)).singleElement()
                .satisfies(request -> assertThat(request.params()).containsEntry("cursor", "p2"));
        assertThat(operator.rows()).filteredOn(row -> row.getStatus() == AssetStatus.ASSET_STATUS_DELETED)
                .extracting(row -> row.getRef().getKind() + " " + row.getRef().getNativeId())
                .containsExactlyInAnyOrder("page 202", "restriction_state page:202/restriction-state",
                        "access_chain page:202/access");
        assertThat(operator.checkpoint()).allSatisfy(entry -> assertThat(entry.getSweepCursor()).isEmpty());
    }
}
