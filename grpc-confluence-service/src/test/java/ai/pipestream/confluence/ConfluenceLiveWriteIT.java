package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.CreateBlogPostRequest;
import ai.pipestream.confluence.v1.CreateFolderRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.CreateSmartLinkRequest;
import ai.pipestream.confluence.v1.CreateWhiteboardRequest;
import ai.pipestream.confluence.v1.DeleteBlogPostRequest;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeleteSmartLinkRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRequest;
import ai.pipestream.confluence.v1.DeleteWhiteboardRequest;
import ai.pipestream.confluence.v1.GetSpaceRequest;
import ai.pipestream.confluence.v1.InlineCommentSelection;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.DiscoverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import tools.jackson.databind.node.ObjectNode;
import io.grpc.Channel;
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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs {@link WriteScenarios} against the real Confluence workspace through
 * the in-process gRPC service, writes one row per rpc to
 * {@code build/live-write.md}, and records every HTTP exchange, scrubbed,
 * under {@code src/test/resources/recordings/confluence} for
 * {@link ConfluenceWriteReplayTest}.
 *
 * <p>Gated on the credentials {@link ConfluenceLiveSmokeIT} uses and on
 * {@code CONFLUENCE_LIVE_WRITE=1}; the target space is
 * {@code CONFLUENCE_SPACE_KEY} (default {@code CLAUDEGRPC}). Excluded from
 * the default {@code test} task; run with
 * {@code ./gradlew :grpc-confluence-service:liveWriteTest}.</p>
 *
 * <p>Everything is created under a fresh parent page named
 * {@code pipestream-live-write-<UTC timestamp>-<random>} and is deleted and
 * purged at the end; anything left behind is listed in the report. Tenant
 * level writes (space create, space roles, role assignments, the space
 * default classification, invitations, the admin key) run only with
 * {@code CONFLUENCE_LIVE_WRITE_ADMIN=1}; invitations also need
 * {@code CONFLUENCE_LIVE_WRITE_INVITE_EMAIL}. Custom content needs a type
 * in {@code CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE}. With
 * {@code CONFLUENCE_LIVE_WRITE_OVERSIZE_BYTES} set, an attachment of that
 * size is uploaded and must be refused as too large. The bulk permission
 * transitions and the Forge app properties are never run. Credential values
 * never reach the report, stdout or the recording.</p>
 *
 * <p>With {@code CONFLUENCE_LIVE_NON_ADMIN=1} the account is no admin: each
 * step only an admin may take must end with the refusal {@link AdminOnly}
 * names for it, and a refused scope of the API token still fails the run.</p>
 *
 * <p>A second test, under the same gates, proves the connector platform's
 * Extract and Fetch for the kinds the site holds only while a write run
 * has made them: a blog post, an inline comment, a folder, a whiteboard
 * and a Smart Link. It records nothing and deletes what it made.</p>
 */
class ConfluenceLiveWriteIT {

    /** Where the connections of the run send their REST calls; empty = the site. */
    static final String API_BASE_URL =
            java.util.Objects.requireNonNullElse(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL), "");

    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    private static final String DEFAULT_SPACE_KEY = "CLAUDEGRPC";
    private static final String TAG = "[ConfluenceLiveWriteIT] ";
    private static final String EDITOR_RUN = "pipestream-live-editor-";

    private static String env(String name) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? null : value.strip();
    }

    @Test
    void everyWriteRpcAgainstTheLiveWorkspace() throws Exception {
        record("pipestream-live-write-", Path.of(System.getProperty("liveWrite.report", "build/live-write.md")),
                Path.of(System.getProperty("liveWrite.recordings", ConfluenceWriteReplayTest.DEFAULT_RECORDINGS)),
                WriteScenarios::new, () -> { });
    }

    /**
     * Reads the space's home page, which Confluence made from an editor template, and a page with each
     * element of the editor's insert menu, writes both back, and records it for
     * {@link ConfluenceWriteReplayTest}. While the pages are there, one Extract pass of the space with
     * ADF bodies must send every page with no entity error; the pass is not recorded.
     */
    @Test
    void pagesAsTheConfluenceEditorSavesThem() throws Exception {
        record(EDITOR_RUN, Path.of(System.getProperty("liveEditorPages.report",
                        "build/live-editor-pages.md")),
                Path.of(System.getProperty("liveEditorPages.recordings",
                        ConfluenceWriteReplayTest.EDITOR_PAGE_RECORDINGS)),
                WriteScenarios::editorPages, ConfluenceLiveWriteIT::extractsEveryPageWithAdf);
    }

    /** Runs one Extract pass of the pages and blog posts of the space with ADF bodies. */
    private static void extractsEveryPageWithAdf() throws Exception {
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL) == null ? DEFAULT_BASE_URL
                : env(ConfluenceConnectorConfig.ENV_BASE_URL);
        String spaceKey = env("CONFLUENCE_SPACE_KEY") == null ? DEFAULT_SPACE_KEY : env("CONFLUENCE_SPACE_KEY");
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setApiBaseUrl(API_BASE_URL).setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT)
                    .setEmail(LiveCredentials.email()).addSpaceKeys(spaceKey).build(), LiveCredentials.token())
                    .getConnectionId();
            PassRecorder recorder = new PassRecorder(platform.ledgerWrite());
            ExtractRequest request = ExtractRequest.newBuilder().setConnection(platform.context(connectionId))
                    .addKinds("page").addKinds("blog_post").build();
            long ofTheRun = 0;
            // A listing can lag a create by a few seconds: up to three passes.
            for (int attempt = 1; attempt <= 3 && ofTheRun < 4; attempt++) {
                if (attempt > 1) {
                    TimeUnit.SECONDS.sleep(10);
                }
                PassRecorder.Pass pass = recorder.record(connectionId,
                        platform.connector().withDeadlineAfter(30, TimeUnit.MINUTES).extract(request));
                ofTheRun = pass.entities().stream().filter(entity -> entity.getTitle().startsWith(EDITOR_RUN)).count();
                System.out.println(TAG + "| ConnectorService.Extract [the space with ADF bodies] | "
                        + pass.entities().size() + " pages and blog posts, " + pass.errors().size()
                        + " entity errors");
                assertThat(pass.errors()).as("pages and blog posts the pass could not read").isEmpty();
            }
            assertThat(ofTheRun).as("the pages of the run that the pass sent").isGreaterThanOrEqualTo(4);
        }
    }

    /** What runs while the pages of a suite are there. */
    @FunctionalInterface
    private interface Meanwhile {
        void run() throws Exception;
    }

    /** Runs a suite against the site, writes its report and records its exchanges; a FAIL row fails the test. */
    private static void record(String prefix, Path out, Path recordings,
            BiFunction<Channel, WriteScenarios.Backend, WriteScenarios> suite, Meanwhile meanwhile) throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        assumeTrue("1".equals(env("CONFLUENCE_LIVE_WRITE")),
                "CONFLUENCE_LIVE_WRITE=1 is not set; skipping the live write run");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL);
        if (baseUrl == null) {
            baseUrl = DEFAULT_BASE_URL;
        }
        String spaceKey = env("CONFLUENCE_SPACE_KEY");
        if (spaceKey == null) {
            spaceKey = DEFAULT_SPACE_KEY;
        }
        String run = prefix
                + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
                        .format(Instant.now())
                + "-" + UUID.randomUUID().toString().substring(0, 8);

        RecordingScrubber scrubber = new RecordingScrubber();
        scrubber.site(URI.create(baseUrl).getAuthority());
        scrubber.email(email);
        scrubber.secret(token);
        RecordingTape tape = new RecordingTape(
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build(),
                recordings, scrubber);
        WriteScenarios.Backend backend = new WriteScenarios.Backend(spaceKey, run,
                "1".equals(env("CONFLUENCE_LIVE_WRITE_ADMIN")),
                env("CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE"),
                env("CONFLUENCE_LIVE_WRITE_INVITE_EMAIL"), List.of(token, email), tape,
                env("CONFLUENCE_LIVE_WRITE_OVERSIZE_BYTES") == null ? 0
                        : Long.parseLong(env("CONFLUENCE_LIVE_WRITE_OVERSIZE_BYTES")),
                AdminOnly.nonAdmin(System::getenv));

        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).apiBaseUrl(API_BASE_URL).email(email).apiToken(token).pageSize(25).build();
        ConfluenceClient client = new ConfluenceClient(config.apiBaseUrl(), config.email(),
                config.apiToken(), Duration.ofMillis(100), tape);
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(config, client)
                        .build())
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        WriteScenarios scenarios = suite.apply(channel, backend);
        Instant started = Instant.now();
        try {
            for (WriteScenarios.Scenario scenario : scenarios.scenarios()) {
                if (!scenario.name().equals(WriteScenarios.CLEANUP)) {
                    tape.scenario(scenario.name());
                    scenario.body().run();
                }
            }
            meanwhile.run();
        } finally {
            try {
                tape.scenario(WriteScenarios.CLEANUP);
                scenarios.scenarios().getLast().body().run();
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
                server.awaitTermination(10, TimeUnit.SECONDS);
            }
        }
        scenarios.leftBehind().forEach(line -> System.out.println(TAG + "left behind: " + line));

        String report = scenarios.report(URI.create(baseUrl).getHost(), started);
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.writeString(out, report, StandardCharsets.UTF_8);
        System.out.println(report);
        System.out.println(TAG + "report written to " + out.toAbsolutePath());

        tape.finish(runFile(config.baseUrl(), backend, scenarios));
        System.out.println(TAG + "recording written to " + recordings.toAbsolutePath());

        List<String> failures = new ArrayList<>();
        scenarios.rows().stream().filter(row -> row.outcome().equals("FAIL"))
                .forEach(row -> failures.add(row.label() + ": " + row.detail()));
        assertThat(failures).as("failed write rpcs (see %s)", out).isEmpty();
    }

    /**
     * Makes a page with an inline comment, a folder, a whiteboard and a
     * Smart Link under it, and a blog post; runs one Extract pass of the
     * space with security into the platform's ledger; fetches each of the
     * five by id, which must be the envelope the pass sent and a replay in
     * the ledger; then deletes what it made. Prints one row for each kind,
     * with outcome codes only.
     */
    @Test
    void theKindsOnlyAWriteRunMakesThroughTheConnectorPlatform() throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        assumeTrue("1".equals(env("CONFLUENCE_LIVE_WRITE")),
                "CONFLUENCE_LIVE_WRITE=1 is not set; skipping the live write run");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL) == null ? DEFAULT_BASE_URL
                : env(ConfluenceConnectorConfig.ENV_BASE_URL);
        String spaceKey = env("CONFLUENCE_SPACE_KEY") == null ? DEFAULT_SPACE_KEY : env("CONFLUENCE_SPACE_KEY");
        // Confluence caps the title of a whiteboard and of a Smart Link at 60 characters.
        String run = "pipestream-platform-"
                + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
                        .format(Instant.now())
                + "-" + UUID.randomUUID().toString().substring(0, 8);

        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).apiBaseUrl(API_BASE_URL).email(email).apiToken(token).pageSize(25).build();
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(config, new ConfluenceClient(config.apiBaseUrl(),
                        config.email(), config.apiToken(), Duration.ofMillis(100)))
                        .build())
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        ConfluenceServiceGrpc.ConfluenceServiceBlockingStub calls = ConfluenceServiceGrpc.newBlockingStub(channel);
        // Each call gets a deadline of its own.
        Supplier<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub> stub =
                () -> calls.withDeadlineAfter(2, TimeUnit.MINUTES);
        boolean nonAdmin = AdminOnly.nonAdmin(System::getenv);
        Deque<Runnable> cleanups = new ArrayDeque<>();
        Map<String, String> made = new LinkedHashMap<>();
        Map<String, String> outcomes = new LinkedHashMap<>();
        List<String> leftBehind = new ArrayList<>();
        List<String> inTrash = new ArrayList<>();
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            Space space = stub.get().getSpace(GetSpaceRequest.newBuilder().setKey(spaceKey).build()).getSpace();
            Page parent;
            try {
                parent = stub.get().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId()).setTitle(run)
                        .setBody(storage("<p>Parent of the live platform run " + run + " inlinetarget</p>"))
                        .build()).getPage();
            } catch (StatusRuntimeException e) {
                assumeTrue(e.getStatus().getCode() != Status.Code.PERMISSION_DENIED,
                        "the account may not create a page in the space; skipping");
                throw e;
            }
            cleanups.push(() -> {
                stub.get().deletePage(DeletePageRequest.newBuilder().setId(parent.getId()).build());
                if (AdminOnly.PURGE.call(nonAdmin, () -> stub.get().deletePage(DeletePageRequest.newBuilder()
                        .setId(parent.getId()).setPurge(true).build()))) {
                    inTrash.add("page");
                }
            });
            make("comment", made, outcomes, () -> stub.get().createInlineComment(
                    CreateInlineCommentRequest.newBuilder().setPageId(parent.getId())
                            .setBody(storage("<p>inline " + run + "</p>"))
                            .setSelection(InlineCommentSelection.newBuilder().setTextSelection("inlinetarget")
                                    .setTextSelectionMatchCount(1).setTextSelectionMatchIndex(0)).build())
                    .getComment().getId());
            make("folder", made, outcomes, () -> {
                String id = stub.get().createFolder(CreateFolderRequest.newBuilder().setSpaceId(space.getId())
                        .setParentId(parent.getId()).setTitle(run + " folder").build()).getFolder().getId();
                cleanups.push(() -> stub.get().deleteFolder(DeleteFolderRequest.newBuilder().setId(id).build()));
                return id;
            });
            make("whiteboard", made, outcomes, () -> {
                String id = stub.get().createWhiteboard(CreateWhiteboardRequest.newBuilder()
                        .setSpaceId(space.getId()).setParentId(parent.getId()).setTitle(run + " whiteboard")
                        .build()).getWhiteboard().getId();
                cleanups.push(() -> stub.get().deleteWhiteboard(
                        DeleteWhiteboardRequest.newBuilder().setId(id).build()));
                return id;
            });
            make("smart_link", made, outcomes, () -> {
                String id = stub.get().createSmartLink(CreateSmartLinkRequest.newBuilder()
                        .setSpaceId(space.getId()).setParentId(parent.getId()).setTitle(run + " smart link")
                        .setEmbedUrl("https://www.atlassian.com/").build()).getSmartLink().getId();
                cleanups.push(() -> stub.get().deleteSmartLink(
                        DeleteSmartLinkRequest.newBuilder().setId(id).build()));
                return id;
            });
            make("blog_post", made, outcomes, () -> {
                String id = stub.get().createBlogPost(CreateBlogPostRequest.newBuilder().setSpaceId(space.getId())
                        .setTitle(run + " blog").setBody(storage("<p>blog " + run + "</p>")).build())
                        .getBlogPost().getId();
                cleanups.push(() -> {
                    stub.get().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(id).build());
                    if (AdminOnly.PURGE.call(nonAdmin, () -> stub.get().deleteBlogPost(
                            DeleteBlogPostRequest.newBuilder().setId(id).setPurge(true).build()))) {
                        inTrash.add("blog post");
                    }
                });
                return id;
            });

            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setApiBaseUrl(API_BASE_URL)
                    .setEmail(email).addSpaceKeys(spaceKey).build(), token).getConnectionId();
            PassRecorder recorder = new PassRecorder(platform.ledgerWrite());
            ExtractRequest request = ExtractRequest.newBuilder()
                    .setConnection(platform.context(connectionId)).setIncludeSecurity(true).build();
            // A listing can lag a create by a few seconds: up to three passes, each recorded.
            Map<EntityRef, Entity> sent = new HashMap<>();
            for (int attempt = 1; attempt <= 3; attempt++) {
                recorder.record(connectionId, platform.connector().withDeadlineAfter(30, TimeUnit.MINUTES)
                        .extract(request)).entities().forEach(entity -> sent.put(entity.getRef(), entity));
                if (made.entrySet().stream().allMatch(one -> sent.containsKey(
                        ref(connectionId, one.getKey(), one.getValue())))) {
                    break;
                }
                TimeUnit.SECONDS.sleep(10);
            }
            made.forEach((kind, id) -> {
                Entity passed = sent.get(ref(connectionId, kind, id));
                String outcome;
                if (passed == null) {
                    outcome = "NOT_EXTRACTED";
                } else {
                    try {
                        List<String> problems = FetchCheck.problems(platform, recorder, passed, 10);
                        outcome = problems.isEmpty() ? "OK" : String.join(" ", problems);
                    } catch (StatusRuntimeException e) {
                        outcome = e.getStatus().getCode().name();
                    }
                }
                outcomes.put(kind, outcome);
            });
        } finally {
            for (Runnable cleanup : cleanups) {
                try {
                    cleanup.run();
                } catch (StatusRuntimeException e) {
                    leftBehind.add(e.getStatus().getCode().name());
                } catch (AssertionError e) {
                    leftBehind.add(e.getMessage());
                }
            }
            channel.shutdownNow();
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
        }
        String tag = "[ConfluenceLiveWriteIT platform] ";
        outcomes.forEach((kind, outcome) -> System.out.println(tag + "| ConnectorService.Extract and Fetch ["
                + (kind.equals("comment") ? "inline comment" : kind)
                + " made by the run: extracted, fetched by id as the same envelope, a replay] | " + outcome));
        System.out.println(tag + "cleanups refused: " + leftBehind);
        if (!inTrash.isEmpty()) {
            System.out.println(tag + "left in the trash, the purge refused: " + inTrash);
        }
        assertThat(outcomes).as("one outcome for each kind made").hasSize(5);
        Map<String, String> notMade = new LinkedHashMap<>();
        outcomes.forEach((kind, outcome) -> {
            if (!outcome.equals("OK") && !(ScopeLeftOut.kind(kind)
                    && outcome.equals("CREATE_" + ScopeLeftOut.OUTCOME))) {
                notMade.put(kind, outcome);
            }
        });
        assertThat(notMade).as("outcomes by kind: %s", outcomes).isEmpty();
        assertThat(leftBehind).as("cleanups that were refused").isEmpty();
    }

    /**
     * Makes, changes and deletes one entity of each written kind through
     * the connector platform's Write stream alone, as {@link LiveWriteProof}
     * lists, and prints one row for each step, with outcome codes only.
     * With {@code CONFLUENCE_LIVE_WRITE_ADMIN=1} it also makes, renames and
     * deletes a space and makes and deletes a group with the caller as member.
     */
    @Test
    void writesThroughTheConnectorPlatform() throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        assumeTrue("1".equals(env("CONFLUENCE_LIVE_WRITE")),
                "CONFLUENCE_LIVE_WRITE=1 is not set; skipping the live write run");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL) == null ? DEFAULT_BASE_URL
                : env(ConfluenceConnectorConfig.ENV_BASE_URL);
        String spaceKey = env("CONFLUENCE_SPACE_KEY") == null ? DEFAULT_SPACE_KEY : env("CONFLUENCE_SPACE_KEY");
        // Confluence caps the title of a whiteboard and of a Smart Link at 60 characters.
        String run = "pipestream-write-"
                + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
                        .format(Instant.now())
                + "-" + UUID.randomUUID().toString().substring(0, 6);

        Map<String, String> outcomes;
        List<String> inTrash;
        int writes;
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setApiBaseUrl(API_BASE_URL)
                    .setEmail(email).addSpaceKeys(spaceKey).build(), token).getConnectionId();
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
            LiveWriteProof proof = new LiveWriteProof(platform, connectionId, space, run,
                    "1".equals(env("CONFLUENCE_LIVE_WRITE_ADMIN")))
                            .withNonAdmin(AdminOnly.nonAdmin(System::getenv));
            outcomes = proof.run();
            writes = proof.writes();
            inTrash = proof.inTrash();
        }
        String tag = "[ConfluenceLiveWriteIT write] ";
        outcomes.forEach((step, outcome) -> System.out.println(tag + "| ConnectorService.Write [" + step + "] | "
                + outcome));
        if (!inTrash.isEmpty()) {
            System.out.println(tag + "left in the trash, the purge refused: " + inTrash);
        }
        System.out.println(tag + writes + " writes sent, " + outcomes.size() + " steps");
        assumeTrue(!outcomes.getOrDefault("create a page under the space", "").startsWith("PERMISSION_DENIED"),
                "the account may not create a page in the space; skipping");
        Map<String, String> failed = new LinkedHashMap<>();
        outcomes.forEach((step, outcome) -> {
            if (!outcome.equals("OK") && !outcome.startsWith("OK NOTES")
                    && !(ScopeLeftOut.writeStep(step) && outcome.equals(ScopeLeftOut.OUTCOME))) {
                failed.put(step, outcome);
            }
        });
        assertThat(failed).as("steps of the live Write proof that did not pass").isEmpty();
        assertThat(outcomes).as("the steps of the proof").hasSizeGreaterThan(30);
    }

    /**
     * Makes, changes and deletes one item of each kind the changing custom
     * actions write, through the connector platform's InvokeAction alone,
     * as {@link LiveActionProof} lists, and prints one row for each step,
     * with outcome codes only. With {@code CONFLUENCE_LIVE_WRITE_ADMIN=1} the
     * proof also makes a space of its own, changes one role assignment in it
     * and has it deleted, and makes and deletes a group with one member and a
     * space role; with a type in
     * {@code CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE} it makes, changes and
     * deletes custom content.
     */
    @Test
    void changesThroughTheCustomActionsOfTheConnectorPlatform() throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        assumeTrue("1".equals(env("CONFLUENCE_LIVE_WRITE")),
                "CONFLUENCE_LIVE_WRITE=1 is not set; skipping the live write run");
        String baseUrl = env(ConfluenceConnectorConfig.ENV_BASE_URL) == null ? DEFAULT_BASE_URL
                : env(ConfluenceConnectorConfig.ENV_BASE_URL);
        String spaceKey = env("CONFLUENCE_SPACE_KEY") == null ? DEFAULT_SPACE_KEY : env("CONFLUENCE_SPACE_KEY");
        // Confluence caps the title of a whiteboard and of a Smart Link at 60 characters.
        String run = "pipestream-act-"
                + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
                        .format(Instant.now())
                + "-" + UUID.randomUUID().toString().substring(0, 6);

        Map<String, String> outcomes;
        int actions;
        List<String> notes;
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setApiBaseUrl(API_BASE_URL)
                    .setEmail(email).addSpaceKeys(spaceKey).build(), token).getConnectionId();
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
            if ("1".equals(env("CONFLUENCE_LIVE_WRITE_ADMIN"))) {
                // The space the proof makes is deleted through the rpc: DeleteSpace is no action.
                ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                        .baseUrl(baseUrl).apiBaseUrl(API_BASE_URL).email(email).apiToken(token).pageSize(25).build();
                String name = InProcessServerBuilder.generateName();
                Server server = InProcessServerBuilder.forName(name)
                        .executor(Executors.newVirtualThreadPerTaskExecutor())
                        .addService(ConfluenceGrpcService.builder()
                                .defaultConnection(config, new ConfluenceClient(config))
                                .build())
                        .build().start();
                ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
                try {
                    ConfluenceServiceGrpc.ConfluenceServiceBlockingStub direct =
                            ConfluenceServiceGrpc.newBlockingStub(channel);
                    LiveActionProof proof = new LiveActionProof(platform, connectionId, space, run,
                            (key, id) -> deleteSpace(direct, key, id))
                                    .withCustomContent(env("CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE"));
                    outcomes = proof.run();
                    actions = proof.actions();
                    notes = proof.notes();
                } finally {
                    channel.shutdownNow();
                    server.shutdownNow();
                    server.awaitTermination(10, TimeUnit.SECONDS);
                }
            } else {
                LiveActionProof proof = new LiveActionProof(platform, connectionId, space, run)
                        .withNonAdmin(AdminOnly.nonAdmin(System::getenv))
                        .withCustomContent(env("CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE"));
                outcomes = proof.run();
                actions = proof.actions();
                notes = proof.notes();
            }
        }
        String tag = "[ConfluenceLiveWriteIT action] ";
        outcomes.forEach((step, outcome) -> System.out.println(tag + "| ConnectorService.InvokeAction [" + step
                + "] | " + outcome));
        notes.forEach(note -> System.out.println(tag + "seen: " + note));
        System.out.println(tag + actions + " actions invoked, " + outcomes.size() + " steps");
        assumeTrue(!outcomes.getOrDefault("create_page makes a page", "").equals("FAILED_PERMISSION_DENIED"),
                "the account may not create a page in the space; skipping");
        Map<String, String> failed = new LinkedHashMap<>();
        outcomes.forEach((step, outcome) -> {
            if (!outcome.equals("OK") && !(ScopeLeftOut.actionStep(step)
                    && outcome.equals("FAILED_" + ScopeLeftOut.OUTCOME))) {
                failed.put(step, outcome);
            }
        });
        assertThat(failed).as("steps of the live action proof that did not pass").isEmpty();
        assertThat(outcomes).as("the steps of the proof").hasSizeGreaterThan(30);
    }

    /**
     * Deletes a space and waits up to two minutes for it to be gone.
     *
     * @param id the id of the space; empty when it is not known, and the wait is left out
     * @return {@code OK}, {@code NOT_FOUND} when there is no space of the key, or the code
     *         the delete or a read ended with
     */
    private static String deleteSpace(ConfluenceServiceGrpc.ConfluenceServiceBlockingStub direct, String key,
            String id) {
        try {
            direct.withDeadlineAfter(2, TimeUnit.MINUTES)
                    .deleteSpace(DeleteSpaceRequest.newBuilder().setKey(key).build());
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode().name();
        }
        try {
            for (int attempt = 0; attempt < 40 && !id.isEmpty(); attempt++) {
                direct.withDeadlineAfter(1, TimeUnit.MINUTES)
                        .getSpace(GetSpaceRequest.newBuilder().setId(id).build());
                TimeUnit.SECONDS.sleep(3);
            }
            return id.isEmpty() ? "OK" : "STILL_THERE";
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode() == Status.Code.NOT_FOUND ? "OK"
                    : "READ_" + e.getStatus().getCode().name();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "INTERRUPTED";
        }
    }

    /**
     * Makes one item of the run; a refused create is the kind's outcome,
     * with Confluence's answer on stdout.
     */
    private static void make(String kind, Map<String, String> made, Map<String, String> outcomes,
            Supplier<String> create) {
        try {
            made.put(kind, create.get());
        } catch (StatusRuntimeException e) {
            outcomes.put(kind, "CREATE_" + (ScopeLeftOut.refused(e.getStatus()) ? ScopeLeftOut.OUTCOME
                    : e.getStatus().getCode().name()));
            String description = String.valueOf(e.getStatus().getDescription());
            System.out.println("[ConfluenceLiveWriteIT platform] the " + kind + " was not made: "
                    + description.substring(0, Math.min(300, description.length())));
        }
    }

    private static EntityRef ref(String connectionId, String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId(ConfluenceKinds.CONNECTOR_ID).setConnectionId(connectionId)
                .setKind(kind).setNativeId(nativeId).build();
    }

    private static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }

    /** What a replay needs to run the same steps: the backend values and each step's outcome. */
    static ObjectNode runFile(String baseUrl, WriteScenarios.Backend backend,
            WriteScenarios scenarios) {
        ObjectNode run = RecordedExchange.JSON.createObjectNode();
        run.put("baseUrl", baseUrl);
        run.put("spaceKey", backend.spaceKey());
        run.put("run", backend.run());
        run.put("admin", backend.admin());
        run.put("customContentType", backend.customContentType());
        run.put("inviteEmail", backend.inviteEmail());
        scenarios.rows().stream().filter(row -> !row.label().equals(WriteScenarios.OVERSIZE_STEP))
                .forEach(row -> run.withArray("outcomes").addObject().put("rpc", row.rpc())
                        .put("step", row.label()).put("outcome", row.outcome()));
        return run;
    }
}
