package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import tools.jackson.databind.JsonNode;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs {@link ChangeScenarios} against the recording {@link ConfluenceLiveChangeIT}
 * saved, with no network: the same steps and assertions, the queue and REST
 * answers served from the recording. Skipped when there is no recording.
 */
class ConfluenceChangeReplayTest {

    @Test
    void everyChangeStepAgainstTheRecording() throws Exception {
        Path recordings = Path.of(System.getProperty("changeReplay.recordings",
                ConfluenceLiveChangeIT.DEFAULT_RECORDINGS));
        assumeTrue(ReplayTape.recorded(recordings), "no recording under " + recordings
                + "; record one with :grpc-confluence-service:liveChangesTest");
        ReplayTape tape = new ReplayTape(recordings);
        JsonNode run = tape.run();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(run.path("baseUrl").asString())
                .email("replay@" + RecordingScrubber.PLACEHOLDER_DOMAIN).apiToken("replay")
                .pageSize(25).build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO, tape);
        ConfluenceGrpcService read = ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .build();
        String queueUrl = run.path("queueUrl").asString();
        ForgeEventQueue queue = new ForgeEventQueue(queueUrl, "replay", tape, time -> { });
        ConnectorSettings settings = ConnectorSettings.newBuilder().setBaseUrl(config.baseUrl())
                .setEmail(config.email()).setForgeQueueUrl(queueUrl).build();
        ConnectorSecrets secrets = ConnectorSecrets.newBuilder().setApiToken("replay")
                .setForgeQueueSecret("replay").build();
        ConfluenceLimits limits = ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO);
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(read).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        String[] current = {""};
        Set<String> lost = new HashSet<>();
        run.path("outcomes").forEach(row -> {
            if (row.path("outcome").asString().equals("LOST")) {
                lost.add(row.path("step").asString());
            }
        });
        ChangeSteps.Collector collector = ChangeSteps.Collector.start(tape, limits, settings, secrets);
        ChangeSteps.Collector second = ChangeSteps.Collector.start(tape, limits, settings, secrets);
        ChangeScenarios scenarios = new ChangeScenarios(channel, config, client, collector,
                run.path("spaceKey").asString(), run.path("run").asString(),
                run.path("groupMembers").asBoolean(), new ChangeScenarios.Events() {
                    @Override
                    public void await(Predicate<ConfluenceEvent> match,
                            Duration wait) {
                        // The recorded take answers already hold the event, unless it was lost.
                        if (lost.contains(current[0])) {
                            throw new AssertionError("recorded as lost");
                        }
                    }

                    @Override
                    public void awaitQueued(int count) {
                        // The recorded take answers already hold the events.
                    }

                    @Override
                    public void pause(Duration time) {
                        // Replay does not wait.
                    }
                }, queue, second, tape);
        try {
            for (ChangeScenarios.Scenario scenario : scenarios.all()) {
                tape.scenario(scenario.id());
                current[0] = scenario.id();
                scenarios.run(scenario);
                tape.finish();
                assertThat(tape.violations()).as("requests that differ from the recording, by "
                        + scenario.id()).isEmpty();
            }
            tape.scenario("cleanup");
            scenarios.cleanUp();
            tape.finish();
        } finally {
            collector.close();
            second.close();
            channel.shutdownNow();
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
        }
        assertThat(tape.violations()).as("requests that differ from the recording").isEmpty();
        List<String> outcomes = new ArrayList<>();
        scenarios.rows().forEach(row -> outcomes.add(row.id() + " " + row.outcome()));
        List<String> recorded = new ArrayList<>();
        run.path("outcomes").forEach(row -> recorded.add(row.path("step").asString() + " "
                + row.path("outcome").asString()));
        assertThat(outcomes).as("the outcome of every step, as recorded").isEqualTo(recorded);
        assertThat(scenarios.rows()).as("FAIL rows").noneMatch(row -> row.outcome().equals("FAIL"));
    }
}
