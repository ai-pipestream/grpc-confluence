package ai.pipestream.confluence;

import ai.pipestream.integration.v1.InvokeActionResponse;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

/**
 * The non-admin mode of the live suites, against a fake site: an admin-only step passes with the
 * refusal the live site gave the non-admin account and with nothing else, and an admin run judges
 * the same answers as it did before.
 */
class AdminOnlyTest {

    private static final String V2 = "/wiki/api/v2/";
    private static final String PAGE = "{\"id\":\"100\",\"title\":\"a page\",\"spaceId\":\"7\",\"authorId\":\"me\","
            + "\"status\":\"current\",\"version\":{\"number\":1},\"body\":{\"storage\":{\"representation\":"
            + "\"storage\",\"value\":\"<p>a page</p>\"}}}";
    private static final FakeConfluenceServer.Stub NOT_FOUND = new FakeConfluenceServer.Stub(404,
            "{\"errors\":[{\"status\":404,\"code\":\"NOT_FOUND\",\"title\":\"Not Found\",\"detail\":null}]}", Map.of());
    private static final FakeConfluenceServer.Stub FORBIDDEN = new FakeConfluenceServer.Stub(403,
            "{\"statusCode\":403,\"message\":\"User does not have permission\"}", Map.of());
    private static final FakeConfluenceServer.Stub NO_SCOPE = new FakeConfluenceServer.Stub(401,
            "{\"code\":401,\"message\":\"Unauthorized; scope does not match\"}", Map.of());
    private static final FakeConfluenceServer.Stub NO_CONTENT = new FakeConfluenceServer.Stub(204, "", Map.of());
    private static final Set<String> STEPS = Set.of("DeletePage", "CreateSpaceProperty", "GetContentStateSettings");

    @TempDir
    private Path recordings;
    private FakeConfluenceServer fake;

    @BeforeEach
    void startSite() throws Exception {
        fake = FakeConfluenceServer.start();
        fake.stub(V2 + "spaces", "{\"results\":[{\"id\":\"7\",\"key\":\"DEMO\",\"name\":\"Demo\"}]}");
        fake.stub(V2 + "spaces/7", "{\"id\":\"7\",\"key\":\"DEMO\",\"name\":\"Demo\"}");
        fake.stub("POST", V2 + "pages", 200, PAGE);
    }

    @AfterEach
    void stopSite() {
        fake.close();
    }

    @Test
    void theRefusalsOfTheNonAdminAccountPassTheirStepsInANonAdminRunAlone() throws Exception {
        site(NOT_FOUND, NOT_FOUND, FORBIDDEN);

        assertThat(run(true)).containsOnly(Map.entry("DeletePage", "PASS"), Map.entry("CreateSpaceProperty", "PASS"),
                Map.entry("GetContentStateSettings", "PASS"));
        assertThat(run(false)).containsOnly(Map.entry("DeletePage", "FAIL"),
                Map.entry("CreateSpaceProperty", "FAIL"), Map.entry("GetContentStateSettings", "FAIL"));
    }

    @Test
    void aRefusedScopeOfTheTokenFailsEachStepOfANonAdminRun() throws Exception {
        site(NO_SCOPE, NO_SCOPE, NO_SCOPE);

        assertThat(run(true)).containsOnly(Map.entry("DeletePage", "FAIL"), Map.entry("CreateSpaceProperty", "FAIL"),
                Map.entry("GetContentStateSettings", "FAIL"));
    }

    @Test
    void aStepTheNonAdminAccountIsNotRefusedFails() throws Exception {
        String property = "{\"id\":\"5\",\"key\":\"k\",\"value\":\"one\",\"version\":{\"number\":1}}";
        site(NO_CONTENT, FakeConfluenceServer.Stub.json(property), FakeConfluenceServer.Stub.json("{}"));

        assertThat(run(true)).containsOnly(Map.entry("DeletePage", "FAIL"), Map.entry("CreateSpaceProperty", "FAIL"),
                Map.entry("GetContentStateSettings", "FAIL"));
        // What was made against the expectation is still deleted.
        assertThat(fake.requestsTo(V2 + "spaces/7/properties/5"))
                .anyMatch(request -> request.method().equals("DELETE"));
    }

    @Test
    void anActionIsRefusedOnlyWithTheExpectedCodeAndAnswerAndNoFrame() {
        AdminOnly version = AdminOnly.DELETE_CONTENT_VERSION;
        String answer = "Confluence 400: You must be able to manage all content in space to delete content versions.";
        assertThat(new ActionProofSteps.Acted(List.of(), "INVALID_ARGUMENT", answer).refused(version)).isEqualTo("OK");
        assertThat(new ActionProofSteps.Acted(List.of(), "INVALID_ARGUMENT", "Confluence 400: other")
                .refused(version)).isEqualTo("FAILED_INVALID_ARGUMENT");
        assertThat(new ActionProofSteps.Acted(List.of(), "PERMISSION_DENIED",
                "Confluence 401: scope does not match").refused(AdminOnly.CREATE_SPACE))
                        .isEqualTo("FAILED_PERMISSION_DENIED");
        assertThat(new ActionProofSteps.Acted(List.of(), null, "").refused(version)).isEqualTo("NOT_REFUSED");
        assertThat(new ActionProofSteps.Acted(List.of(InvokeActionResponse.getDefaultInstance()),
                "INVALID_ARGUMENT", answer).refused(version)).isEqualTo("FRAMES_1");
    }

    @Test
    void theModeIsReadFromTheEnvironmentAndRefusesAnAdminRun() {
        assertThat(AdminOnly.nonAdmin(name -> null)).isFalse();
        assertThat(AdminOnly.nonAdmin(name -> "")).isFalse();
        assertThat(AdminOnly.nonAdmin(Map.of("CONFLUENCE_LIVE_NON_ADMIN", "1")::get)).isTrue();
        assertThatIllegalStateException().isThrownBy(
                () -> AdminOnly.nonAdmin(Map.of("CONFLUENCE_LIVE_NON_ADMIN", "true")::get));
        assertThatIllegalStateException().isThrownBy(() -> AdminOnly.nonAdmin(
                Map.of("CONFLUENCE_LIVE_NON_ADMIN", "1", "CONFLUENCE_LIVE_WRITE_ADMIN", "1")::get));
    }

    @Test
    void aRefusalNeedsItsOwnHttpAnswer() {
        assertThat(AdminOnly.CREATE_SPACE.isRefusal(Status.Code.PERMISSION_DENIED, "Confluence 403: no")).isTrue();
        assertThat(AdminOnly.CREATE_SPACE.isRefusal(Status.Code.PERMISSION_DENIED,
                "Confluence 401: scope does not match")).isFalse();
        assertThat(AdminOnly.CREATE_SPACE.isRefusal(Status.Code.NOT_FOUND, "Confluence 403: no")).isFalse();
        assertThat(AdminOnly.CREATE_SPACE.isRefusal(Status.Code.PERMISSION_DENIED, null)).isFalse();
    }

    /** The site's answers to a purge and the read of a trashed page, a new space property and the state settings. */
    private void site(FakeConfluenceServer.Stub purge, FakeConfluenceServer.Stub property,
            FakeConfluenceServer.Stub settings) {
        fake.intercept(request -> {
            boolean page = request.path().equals(V2 + "pages/100");
            String query = String.valueOf(request.query());
            if (page && request.method().equals("DELETE")) {
                return query.contains("purge=true") ? purge : NO_CONTENT;
            }
            if (page && query.contains("trashed")) {
                return purge == NO_CONTENT ? FakeConfluenceServer.Stub.json(
                        PAGE.replace("\"current\"", "\"trashed\"")) : purge;
            }
            if (page) {
                return FakeConfluenceServer.Stub.json(PAGE);
            }
            if (request.path().equals(V2 + "spaces/7/properties") && request.method().equals("POST")) {
                return property;
            }
            return request.path().endsWith("/state/settings") ? settings : null;
        });
    }

    /** Runs the scenarios that hold the steps and the clean-up; the outcome of each admin-only step. */
    private Map<String, String> run(boolean nonAdmin) throws Exception {
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").pageSize(25).build();
        ExchangeTape tape = new RecordingTape(HttpClient.newHttpClient(), recordings, new RecordingScrubber());
        WriteScenarios.Backend backend = new WriteScenarios.Backend("DEMO", "pipestream-live-write-test", false,
                null, null, List.of("token-123"), tape, 0, nonAdmin);
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder().defaultConnection(config, new ConfluenceClient(
                        config.baseUrl(), config.email(), config.apiToken(), Duration.ZERO, tape)).build())
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        try {
            WriteScenarios scenarios = new WriteScenarios(channel, backend);
            for (WriteScenarios.Scenario scenario : scenarios.scenarios()) {
                if (Set.of("setup", "space-properties", "delete-purge", "content-states", WriteScenarios.CLEANUP)
                        .contains(scenario.name())) {
                    tape.scenario(scenario.name());
                    scenario.body().run();
                }
            }
            Map<String, String> outcomes = new LinkedHashMap<>();
            scenarios.rows().stream().filter(row -> STEPS.contains(row.rpc()))
                    .forEach(row -> outcomes.put(row.rpc(), row.outcome()));
            return outcomes;
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }
}
