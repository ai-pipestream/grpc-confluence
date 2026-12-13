package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.integration.v1.EntityRef;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link LiveWatchProof} against the fake site and the fake Forge queue,
 * which answer its writes as Confluence and the Forge app do: every step
 * passes, so a step that fails in a live run is about the site.
 */
class LiveWatchProofTest {

    private static final String V2 = "/wiki/api/v2/";
    private static final FakeConfluenceServer.Stub NO_CONTENT = new FakeConfluenceServer.Stub(204, "", Map.of());

    private final List<String[]> spaces = new CopyOnWriteArrayList<>();
    private FakeConfluenceServer fake;
    private FakeForgeQueue queue;
    private ConfluenceConnectorGrpcService service;
    private PlatformStack platform;
    private String connectionId;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        queue = FakeForgeQueue.start();
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO),
                InstantSource.system(), new RereadRetry(Duration.ofSeconds(1), Duration.ofSeconds(1), 2));
        platform = PlatformStack.start(service);
        EngSite.stub(fake, spaces);
        fake.stub(V2 + "spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
        fake.stub(V2 + "pages/200", ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()));
        fake.stub(V2 + "pages/201", EngSite.childPage());
        fake.stub("/wiki/rest/api/user/current", "{\"type\":\"known\",\"timeZone\":\"UTC\"}");
        fake.stub("/wiki/rest/api/search", CqlSearchFixtures.page(null));
        connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl())
                .setEmail("bot@pipestream.ai").setForgeQueueUrl(queue.url()).build(),
                ConnectorSecrets.newBuilder().setApiToken("token-123").setForgeQueueSecret(FakeForgeQueue.SECRET)
                        .build()).getConnectionId();
    }

    @AfterEach
    void stopStack() {
        platform.close();
        service.close();
        queue.close();
        fake.close();
    }

    @Test
    void everyStepPassesAgainstASiteThatQueuesAnEventForEachWrite() throws Exception {
        // The page the run makes is page 200 of the site, with the title of the run.
        String made = ConfluenceFixtures.pageJson("200", "100", "run page", EngSite.T2.toString());
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(made));
        fake.when("POST", V2 + "pages", () -> {
            fake.stub(V2 + "pages/200", made);
            queue.add("evt:created", pageEvent("created"));
        });
        fake.stub("PUT", V2 + "pages/200/title", FakeConfluenceServer.Stub.json(made));
        fake.when("PUT", V2 + "pages/200/title", () -> {
            String changed = ConfluenceFixtures.pageJson("200", "100", "run page v2", Instant.now().toString());
            fake.stub(V2 + "pages/200", changed);
            fake.stub(EngSite.PAGES, ConfluenceFixtures.pageListJson(null, changed, EngSite.childPage()));
            queue.add("evt:updated", pageEvent("updated"));
        });
        fake.stub("DELETE", V2 + "pages/200", NO_CONTENT);
        AtomicBoolean deleted = new AtomicBoolean();
        fake.when("DELETE", V2 + "pages/200", () -> {
            if (deleted.compareAndSet(false, true)) {
                queue.add("evt:deleted", pageEvent("deleted"));
            }
        });
        EntityRef space = EntityRef.newBuilder().setConnectorId(ConfluenceKinds.CONNECTOR_ID)
                .setConnectionId(connectionId).setKind("space").setNativeId("100").build();
        ForgeEventQueue peek = new ForgeEventQueue(queue.url(), FakeForgeQueue.SECRET, HttpClient.newHttpClient());

        Map<String, String> outcomes = new LiveWatchProof(platform, connectionId, space, "run", peek,
                Duration.ofMillis(40), Duration.ofMillis(400)).run();

        assertThat(outcomes).allSatisfy((step, outcome) -> assertThat(outcome).as(step).isEqualTo("OK"));
        assertThat(outcomes).hasSize(16);
        assertThat(queue.held()).isEmpty();
    }

    private static String pageEvent(String action) {
        return "{\"eventType\":\"avi:confluence:" + action + ":page\",\"content\":{\"id\":\"200\","
                + "\"type\":\"page\",\"space\":{\"id\":\"100\",\"key\":\"ENG\"}}}";
    }
}
