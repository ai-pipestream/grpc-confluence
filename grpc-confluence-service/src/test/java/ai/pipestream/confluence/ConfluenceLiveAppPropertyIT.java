package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.DeleteAppPropertyRequest;
import ai.pipestream.confluence.v1.GetAppPropertyRequest;
import ai.pipestream.confluence.v1.ListAppPropertiesRequest;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.SetAppPropertyRequest;
import ai.pipestream.integration.v1.InvokeActionRequest;
import com.google.protobuf.Any;
import tools.jackson.databind.node.ObjectNode;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;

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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs the app property scenario of {@link WriteScenarios} against the real
 * Confluence site through a deployed Forge app, writes one row per step to
 * {@code build/live-app-properties.md}, and records every exchange with the
 * app's trigger, scrubbed, under
 * {@code src/test/resources/recordings/confluence-app-properties} for
 * {@link ConfluenceWriteReplayTest}.
 *
 * <p>Gated on the credentials {@link ConfluenceLiveSmokeIT} uses and on
 * {@code CONFLUENCE_FORGE_APP_URL} and {@code CONFLUENCE_FORGE_APP_SECRET}.
 * Excluded from the default {@code test} task; run with
 * {@code ./gradlew :grpc-confluence-service:liveAppPropertiesTest}. The one
 * property the run sets is deleted at the end. The trigger URL and the
 * secret never reach the report, stdout or the recording.</p>
 */
class ConfluenceLiveAppPropertyIT {

    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    private static final String TAG = "[ConfluenceLiveAppPropertyIT] ";
    private static final String ACTIONS_TAG = "[ConfluenceLiveAppPropertyIT actions] ";

    private static String env(String name) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? null : value.strip();
    }

    private static String credential(String canonical, String alias) {
        String value = env(canonical);
        return value != null ? value : env(alias);
    }

    @Test
    void everyAppPropertyRpcThroughTheForgeApp() throws Exception {
        String email = credential(ConfluenceConnectorConfig.ENV_EMAIL,
                ConfluenceConnectorConfig.ENV_EMAIL_ALIAS);
        String token = credential(ConfluenceConnectorConfig.ENV_API_TOKEN,
                ConfluenceConnectorConfig.ENV_API_TOKEN_ALIAS);
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        String triggerUrl = env(ConfluenceClient.ForgeApp.ENV_URL);
        String secret = env(ConfluenceClient.ForgeApp.ENV_SECRET);
        assumeTrue(triggerUrl != null && secret != null, ConfluenceClient.ForgeApp.ENV_URL + " and "
                + ConfluenceClient.ForgeApp.ENV_SECRET + " are not set; skipping the app property run");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL);
        if (baseUrl == null) {
            baseUrl = DEFAULT_BASE_URL;
        }
        String run = "pipestream-live-app-"
                + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
                        .format(Instant.now())
                + "-" + UUID.randomUUID().toString().substring(0, 8);
        Path out = Path.of(System.getProperty("liveAppProperties.report",
                "build/live-app-properties.md"));
        Path recordings = Path.of(System.getProperty("liveAppProperties.recordings",
                ConfluenceWriteReplayTest.APP_PROPERTY_RECORDINGS));

        RecordingScrubber scrubber = new RecordingScrubber();
        scrubber.site(URI.create(baseUrl).getAuthority());
        scrubber.email(email);
        scrubber.secret(token);
        scrubber.secret(secret);
        scrubber.forgeTrigger(triggerUrl);
        RecordingTape tape = new RecordingTape(
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build(),
                recordings, scrubber);
        URI trigger = URI.create(triggerUrl);
        WriteScenarios.Backend backend = new WriteScenarios.Backend("", run, false, null, null,
                List.of(token, email, secret, triggerUrl, trigger.getAuthority(), trigger.getRawPath()),
                tape, 0);

        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).email(email).apiToken(token).pageSize(25).build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ofMillis(100), tape);
        client.forgeApp(new ConfluenceClient.ForgeApp(triggerUrl, secret));
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(new ConfluenceGrpcService(config, client,
                        ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES))
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        WriteScenarios scenarios = WriteScenarios.appProperties(channel, backend);
        Instant started = Instant.now();
        try {
            for (WriteScenarios.Scenario scenario : scenarios.scenarios()) {
                tape.scenario(scenario.name());
                scenario.body().run();
            }
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
        }
        scenarios.leftBehind().forEach(line -> System.out.println(TAG + "left behind: " + line));

        String report = scenarios.report(URI.create(baseUrl).getHost(), started);
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.writeString(out, report, StandardCharsets.UTF_8);
        System.out.println(report);

        ObjectNode runFile = ConfluenceLiveWriteIT.runFile(config.baseUrl(), backend, scenarios);
        runFile.put("forgeAppUrl", triggerUrl);
        tape.finish(runFile);
        System.out.println(TAG + "recording written to " + recordings.toAbsolutePath());

        List<String> failures = new ArrayList<>();
        scenarios.rows().stream().filter(row -> !row.outcome().equals("PASS"))
                .forEach(row -> failures.add(row.label() + ": " + row.outcome() + " " + row.detail()));
        assertThat(failures).as("app property steps that did not pass (see %s)", out).isEmpty();
        assertThat(scenarios.leftBehind()).as("left behind").isEmpty();
    }

    /**
     * The app property actions of the connector platform for a connection
     * that names the Forge app: the run sets one property, reads it and
     * lists the properties through {@code ConfluenceService}, makes those
     * reads again through InvokeAction, and deletes the property. A
     * connection that names no app must refuse the action. Prints one row
     * for each step, outcome codes only, and records nothing.
     */
    @Test
    void theAppPropertyActionsThroughTheForgeAppOfTheConnection() throws Exception {
        String email = credential(ConfluenceConnectorConfig.ENV_EMAIL,
                ConfluenceConnectorConfig.ENV_EMAIL_ALIAS);
        String token = credential(ConfluenceConnectorConfig.ENV_API_TOKEN,
                ConfluenceConnectorConfig.ENV_API_TOKEN_ALIAS);
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        String triggerUrl = env(ConfluenceClient.ForgeApp.ENV_URL);
        String secret = env(ConfluenceClient.ForgeApp.ENV_SECRET);
        assumeTrue(triggerUrl != null && secret != null, ConfluenceClient.ForgeApp.ENV_URL + " and "
                + ConfluenceClient.ForgeApp.ENV_SECRET + " are not set; skipping the app property run");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL);
        if (baseUrl == null) {
            baseUrl = DEFAULT_BASE_URL;
        }
        String key = "pipestream-action-" + UUID.randomUUID().toString().substring(0, 8);

        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).email(email).apiToken(token).pageSize(25).build();
        ConfluenceClient client = new ConfluenceClient(config);
        client.forgeApp(new ConfluenceClient.ForgeApp(triggerUrl, secret));
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(new ConfluenceGrpcService(config, client,
                        ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES))
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        ActionShadow shadow = new ActionShadow();
        ConfluenceServiceGrpc.ConfluenceServiceBlockingStub direct = ConfluenceServiceGrpc
                .newBlockingStub(ClientInterceptors.intercept(channel, shadow));
        Map<String, String> rows = new LinkedHashMap<>();
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            ConnectorSettings settings = ConnectorSettings.newBuilder().setBaseUrl(baseUrl).setEmail(email)
                    .setPageSize(25).build();
            String withApp = platform.connect(settings.toBuilder().setForgeAppUrl(triggerUrl).build(),
                    ConnectorSecrets.newBuilder().setApiToken(token).setForgeAppSecret(secret).build())
                    .getConnectionId();
            String withoutApp = platform.connect(settings, token).getConnectionId();
            direct.setAppProperty(SetAppPropertyRequest.newBuilder().setKey(key)
                    .setValue(PropertyValue.newBuilder().setStringValue("one")).build());
            try {
                direct.getAppProperty(GetAppPropertyRequest.newBuilder().setKey(key).build());
                List<String> listed = new ArrayList<>();
                direct.listAppProperties(ListAppPropertiesRequest.getDefaultInstance())
                        .forEachRemaining(property -> listed.add(property.getProperty().getCustomKey()));
                rows.put("the rpcs read the property the run set", listed.contains(key) ? "OK" : "NOT_LISTED");
                rows.put("a key that is not set is NOT_FOUND for the rpc", code(() -> direct.getAppProperty(
                        GetAppPropertyRequest.newBuilder().setKey(key + "-none").build())).name());
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (shadow.counts().values().stream().mapToInt(Integer::intValue).sum() < 3
                        && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }

                Map<String, String> outcomes = shadow.replay(platform.connector(), platform.context(withApp),
                        Map.of());
                for (String action : List.of("get_app_property", "list_app_properties")) {
                    rows.put("InvokeAction [" + action + "] through the connection's Forge app",
                            outcomes.getOrDefault(action, "NOT_CALLED"));
                }
                rows.put("InvokeAction [list_app_properties] of a connection with no Forge app is refused",
                        code(() -> platform.connector().withDeadlineAfter(1, TimeUnit.MINUTES)
                                .invokeAction(InvokeActionRequest.newBuilder()
                                        .setConnection(platform.context(withoutApp))
                                        .setCustomActionId("list_app_properties")
                                        .setRequest(Any.pack(ListAppPropertiesRequest.getDefaultInstance())).build())
                                .forEachRemaining(frame -> { })).name());
            } finally {
                direct.deleteAppProperty(DeleteAppPropertyRequest.newBuilder().setKey(key).build());
            }
            rows.put("the property the run set is deleted", code(() -> direct.getAppProperty(
                    GetAppPropertyRequest.newBuilder().setKey(key).build())).name());
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
        }

        rows.forEach((label, outcome) -> System.out.println(ACTIONS_TAG + label + " | " + outcome));
        assertThat(rows).containsEntry("the rpcs read the property the run set", "OK")
                .containsEntry("a key that is not set is NOT_FOUND for the rpc", "NOT_FOUND")
                .containsEntry("InvokeAction [get_app_property] through the connection's Forge app", ActionShadow.OK)
                .containsEntry("InvokeAction [list_app_properties] through the connection's Forge app",
                        ActionShadow.OK)
                .containsEntry("InvokeAction [list_app_properties] of a connection with no Forge app is refused",
                        "FAILED_PRECONDITION")
                .containsEntry("the property the run set is deleted", "NOT_FOUND");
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
