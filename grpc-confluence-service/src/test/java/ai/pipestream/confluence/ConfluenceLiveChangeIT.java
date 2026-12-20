package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.DiscoverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import tools.jackson.databind.node.ObjectNode;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import opennlp.tools.util.StringUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs {@link ChangeScenarios} against the real Confluence site and the
 * deployed Forge app's event queue, writes {@code build/live-changes.md},
 * and records every REST and queue exchange, scrubbed, under
 * {@code src/test/resources/recordings/confluence-changes} for
 * {@link ConfluenceChangeReplayTest}. A second test then runs
 * {@link LiveWatchProof}: the connector platform's WatchChanges over the
 * same site and queue.
 *
 * <p>Gated on the live credentials, {@code CONFLUENCE_LIVE_CHANGES=1} and
 * {@link #ENV_QUEUE_URL} / {@link #ENV_QUEUE_SECRET}. The
 * space is {@code CONFLUENCE_SPACE_KEY} (default {@code CLAUDEGRPC}).
 * {@link ChangeScenarios#ENV_GROUP_MEMBER}{@code =1} also adds the caller to
 * the run's throwaway group and removes it. Run with
 * {@code ./gradlew :grpc-confluence-service:liveChangesTest}.</p>
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ConfluenceLiveChangeIT {

    /** Where the connections of the run send their REST calls; empty = the site. */
    private static final String API_BASE_URL =
            Objects.requireNonNullElse(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL), "");

    /** Where the recording lives, relative to the module directory. */
    static final String DEFAULT_RECORDINGS = "src/test/resources/recordings/confluence-changes";
    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    private static final String TAG = "[ConfluenceLiveChangeIT] ";
    /** Environment variable for the Forge queue web trigger URL of the live site. */
    static final String ENV_QUEUE_URL = "CONFLUENCE_FORGE_QUEUE_URL";
    /** Environment variable for the shared secret that web trigger checks. */
    static final String ENV_QUEUE_SECRET = "CONFLUENCE_FORGE_QUEUE_SECRET";

    private static String env(String name) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? null : value.strip();
    }

    @Test
    @Order(1)
    void everyChangeStepAgainstTheLiveSite() throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        String queueUrl = env(ENV_QUEUE_URL);
        String queueSecret = env(ENV_QUEUE_SECRET);
        assumeTrue(email != null && token != null, "no live Confluence credentials; skipping");
        assumeTrue("1".equals(env("CONFLUENCE_LIVE_CHANGES")),
                "CONFLUENCE_LIVE_CHANGES=1 is not set; skipping the live change run");
        assumeTrue(queueUrl != null && queueSecret != null, "no Forge event queue configured; skipping");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL);
        if (baseUrl == null) {
            baseUrl = DEFAULT_BASE_URL;
        }
        String spaceKey = env("CONFLUENCE_SPACE_KEY");
        if (spaceKey == null) {
            spaceKey = "CLAUDEGRPC";
        }
        String run = ChangeScenarios.RUN_PREFIX
                + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
                        .format(Instant.now())
                + "-" + UUID.randomUUID().toString().substring(0, 8);
        Path out = Path.of(System.getProperty("liveChanges.report", "build/live-changes.md"));
        Path recordings = Path.of(System.getProperty("liveChanges.recordings", DEFAULT_RECORDINGS));

        URI queue = URI.create(queueUrl);
        RecordingScrubber scrubber = new RecordingScrubber();
        scrubber.site(URI.create(baseUrl).getAuthority());
        scrubber.site(queue.getAuthority());
        for (String segment : StringUtil.split(queue.getPath(), '/')) {
            if (segment.length() >= 16) {
                scrubber.secret(segment);
            }
        }
        scrubber.email(email);
        scrubber.secret(token);
        scrubber.secret(queueSecret);
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build();
        RecordingTape tape = new RecordingTape(http, recordings, scrubber);

        // Peeks at the queue off the recording, so a step can wait for Forge.
        ForgeEventQueue peek = new ForgeEventQueue(queueUrl, queueSecret, http);
        List<Leftover> left = purge(peek);
        ChangeScenarios.Events events = new ChangeScenarios.Events() {
            @Override
            public void await(Predicate<ConfluenceEvent> match, Duration wait) throws Exception {
                ConfluenceLiveChangeIT.await(peek, match, wait);
            }

            @Override
            public void awaitQueued(int count) throws Exception {
                ConfluenceLiveChangeIT.awaitQueued(peek, count);
            }

            @Override
            public void pause(Duration time) throws InterruptedException {
                TimeUnit.MILLISECONDS.sleep(time.toMillis());
            }
        };

        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).apiBaseUrl(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL))
                .email(email).apiToken(token).pageSize(25).build();
        ConfluenceClient client = new ConfluenceClient(config.apiBaseUrl(), config.email(),
                config.apiToken(), Duration.ofMillis(100), tape);
        ConfluenceGrpcService read = ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .build();
        ForgeEventQueue recorded = new ForgeEventQueue(queueUrl, queueSecret, tape);
        ConnectorSettings settings = ConnectorSettings.newBuilder().setBaseUrl(baseUrl).setApiBaseUrl(API_BASE_URL).setEmail(email)
                .setForgeQueueUrl(queueUrl).build();
        ConnectorSecrets secrets = ConnectorSecrets.newBuilder().setApiToken(token)
                .setForgeQueueSecret(queueSecret).build();
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(read).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        ChangeSteps.Collector collector = ChangeSteps.Collector.start(tape, ConfluenceLimits.DEFAULTS, settings,
                secrets);
        ChangeSteps.Collector second = ChangeSteps.Collector.start(tape, ConfluenceLimits.DEFAULTS, settings,
                secrets);
        boolean memberSteps = "1".equals(env(ChangeScenarios.ENV_GROUP_MEMBER));
        ChangeScenarios scenarios = new ChangeScenarios(channel, config, client, collector, spaceKey, run,
                memberSteps, events, recorded, second, tape);
        Instant started = Instant.now();
        try {
            for (ChangeScenarios.Scenario scenario : scenarios.all()) {
                tape.scenario(scenario.id());
                scenarios.run(scenario);
                System.out.println(TAG + scenario.label() + ": " + scenarios.rows().getLast().outcome()
                        + " " + scenarios.rows().getLast().detail());
                if (scenarios.rows().getLast().outcome().equals("FAIL")) {
                    // Events a failed step left queued are read again by every later peek and drain.
                    System.out.println(TAG + "stopped after the first failed step");
                    break;
                }
            }
        } finally {
            tape.scenario("cleanup");
            scenarios.cleanUp();
            collector.close();
            second.close();
            channel.shutdownNow();
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
        }
        String report = report(scenarios, started, left);
        List<String> overdue = left.stream().filter(Leftover::overdue).map(Leftover::line).toList();
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.writeString(out, report, StandardCharsets.UTF_8);
        System.out.println(report);

        ObjectNode runFile = RecordedExchange.JSON.createObjectNode();
        runFile.put("baseUrl", config.baseUrl());
        runFile.put("queueUrl", queueUrl);
        runFile.put("spaceKey", spaceKey);
        runFile.put("run", run);
        runFile.put("groupMembers", memberSteps);
        scenarios.rows().forEach(row -> runFile.withArray("outcomes").addObject()
                .put("step", row.id()).put("outcome", row.outcome()));
        tape.finish(runFile);
        System.out.println(TAG + "recording written to " + recordings.toAbsolutePath());

        List<String> failures = new ArrayList<>();
        scenarios.rows().stream().filter(row -> row.outcome().equals("FAIL"))
                .forEach(row -> failures.add(row.label() + ": " + row.detail()));
        assertThat(failures).as("failed change steps (see %s)", out).isEmpty();
        assertThat(overdue).as("events still queued more than %s after they were stored",
                ChangeScenarios.EVENT_TTL.plus(ChangeScenarios.EXPIRY_LAG)).isEmpty();
    }

    /**
     * Watches the space through the connector platform's WatchChanges while
     * a page is made, changed and deleted through Write, with the Forge
     * queue named by the connection. Prints one row for each step: its
     * label and an outcome code.
     */
    @Test
    @Order(2)
    void watchesThroughTheConnectorPlatform() throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        String queueUrl = env(ENV_QUEUE_URL);
        String queueSecret = env(ENV_QUEUE_SECRET);
        assumeTrue(email != null && token != null, "no live Confluence credentials; skipping");
        assumeTrue("1".equals(env("CONFLUENCE_LIVE_CHANGES")),
                "CONFLUENCE_LIVE_CHANGES=1 is not set; skipping the live change run");
        assumeTrue(queueUrl != null && queueSecret != null, "no Forge event queue configured; skipping");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL) == null ? DEFAULT_BASE_URL
                : env(ConfluenceConnectorConfig.ENV_BASE_URL);
        String spaceKey = env("CONFLUENCE_SPACE_KEY") == null ? "CLAUDEGRPC" : env("CONFLUENCE_SPACE_KEY");
        String run = "pipestream-watch-"
                + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
                        .format(Instant.now())
                + "-" + UUID.randomUUID().toString().substring(0, 6);

        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build();
        ForgeEventQueue peek = new ForgeEventQueue(queueUrl, queueSecret, http);
        // What the change steps above left queued is not this run's.
        purge(peek);
        Map<String, String> outcomes;
        RereadRetry retry = new RereadRetry(Duration.ofSeconds(2), Duration.ofSeconds(10), 4);
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS,
                retry); PlatformStack platform = PlatformStack.start(service)) {
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setApiBaseUrl(API_BASE_URL)
                    .setEmail(email).addSpaceKeys(spaceKey).setForgeQueueUrl(queueUrl).build(),
                    ConnectorSecrets.newBuilder().setApiToken(token).setForgeQueueSecret(queueSecret).build())
                    .getConnectionId();
            EntityRef space = null;
            Iterator<DiscoverResponse> discovered = platform.connector().withDeadlineAfter(2, TimeUnit.MINUTES)
                    .discover(DiscoverRequest.newBuilder().setConnection(platform.context(connectionId)).build());
            while (discovered.hasNext()) {
                Entity entity = discovered.next().getEntity();
                if (entity.getRef().getKind().equals("space")) {
                    space = entity.getRef();
                }
            }
            assertThat(space).as("the space of the connection, from Discover").isNotNull();
            outcomes = new LiveWatchProof(platform, connectionId, space, run, peek,
                    LiveWatchProof.EVENT_INTERVAL, LiveWatchProof.QUIET).run();
        }
        String tag = "[ConfluenceLiveChangeIT watch] ";
        outcomes.forEach((step, outcome) -> System.out.println(tag + "| ConnectorService.WatchChanges [" + step
                + "] | " + outcome));
        Map<String, String> failed = new LinkedHashMap<>();
        outcomes.forEach((step, outcome) -> {
            if (!outcome.equals("OK")) {
                failed.put(step, outcome);
            }
        });
        assertThat(failed).as("steps of the live WatchChanges proof that did not pass").isEmpty();
        assertThat(outcomes).as("the steps of the proof").hasSize(16);
    }

    /**
     * One event that was still queued when the run started.
     *
     * @param line its type and when it happened
     * @param age how long ago the Forge app stored it; {@code null} when unknown
     */
    private record Leftover(String line, Duration age) {

        /** Whether Forge should have dropped the event by now. */
        boolean overdue() {
            return age != null
                    && age.compareTo(ChangeScenarios.EVENT_TTL.plus(ChangeScenarios.EXPIRY_LAG)) > 0;
        }
    }

    /**
     * Acknowledges everything already queued, so the run starts from an empty queue.
     *
     * @return the events that were still queued
     */
    private static List<Leftover> purge(ForgeEventQueue queue) throws Exception {
        List<Leftover> left = new ArrayList<>();
        Instant now = Instant.now();
        List<ForgeEventQueue.Queued> batch;
        while (!(batch = queue.take(ForgeEventQueue.DEFAULT_TAKE)).isEmpty()) {
            for (ForgeEventQueue.Queued queued : batch) {
                ConfluenceEvent event = queued.event();
                Duration delay = ChangeScenarios.delay(queued);
                Instant stored = ChangeScenarios.stored(queued);
                left.add(new Leftover(event.getEventType() + (event.hasOccurredAt() ? " of "
                        + Instant.ofEpochSecond(event.getOccurredAt().getSeconds()) : "")
                        + (delay == null ? "" : ", queued " + delay.toSeconds() + " s after it happened"),
                        stored == null ? null : Duration.between(stored, now)));
            }
            queue.ack(batch.stream().map(ForgeEventQueue.Queued::key).toList());
        }
        return left;
    }

    private static void await(ForgeEventQueue queue, Predicate<ConfluenceEvent> match,
            Duration wait) throws Exception {
        Instant until = Instant.now().plus(wait);
        Set<String> seen = new TreeSet<>();
        while (Instant.now().isBefore(until)) {
            for (ForgeEventQueue.Queued queued : queue.take(ForgeEventQueue.DEFAULT_TAKE)) {
                if (match.test(queued.event())) {
                    return;
                }
                seen.add(queued.event().getEventType());
            }
            TimeUnit.SECONDS.sleep(15);
        }
        throw new AssertionError("Forge queued no matching event within "
                + wait + "; queued types seen " + seen);
    }

    private static void awaitQueued(ForgeEventQueue queue, int count) throws Exception {
        Instant until = Instant.now().plus(ChangeScenarios.EVENT_WAIT);
        int queued = 0;
        while (Instant.now().isBefore(until)) {
            queued = queue.take(ForgeEventQueue.DEFAULT_TAKE).size();
            if (queued >= count) {
                return;
            }
            TimeUnit.SECONDS.sleep(15);
        }
        throw new AssertionError("only " + queued + " events were queued within "
                + ChangeScenarios.EVENT_WAIT);
    }

    private static String report(ChangeScenarios scenarios, Instant started, List<Leftover> left) {
        StringBuilder out = new StringBuilder("# Confluence live change run\n\n- Run: ")
                .append(started).append(" (")
                .append(Duration.between(started, Instant.now()).toSeconds()).append(" s)\n\n")
                .append("| step | outcome | detail |\n|---|---|---|\n");
        scenarios.rows().forEach(row -> out.append("| ").append(row.label()).append(" | ")
                .append(row.outcome().equals("FAIL") ? "**FAIL**" : row.outcome())
                .append(" | ").append(row.detail().replace("|", "\\|").replace("\n", " "))
                .append(" |\n"));
        out.append("\n## Forge delivery\n\nEvents the run drained, by type:\n\n");
        scenarios.deliveries().forEach(line -> out.append("- ").append(line).append('\n'));
        out.append("\nEvents still queued when the run started (queued after the run before ended): ")
                .append(left.size()).append("\n\n");
        left.forEach(event -> out.append("- ").append(event.line()).append('\n'));
        Duration oldest = left.stream().map(Leftover::age).filter(Objects::nonNull)
                .max(Duration::compareTo).orElse(null);
        out.append("\nExpiry: Forge drops an event ").append(ChangeScenarios.EVENT_TTL.toDays())
                .append(" days after it is stored, up to ").append(ChangeScenarios.EXPIRY_LAG.toHours())
                .append(" h late. ");
        if (oldest == null) {
            out.append("Nothing was queued, so this run says nothing about it.\n");
        } else if (left.stream().anyMatch(Leftover::overdue)) {
            out.append("**FAIL**: the oldest queued event was stored ").append(oldest.toHours())
                    .append(" h ago.\n");
        } else {
            out.append("The oldest queued event was stored ").append(oldest.toHours())
                    .append(" h ago, inside that time.\n");
        }
        return out.toString();
    }
}
