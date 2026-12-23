package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.InvokeActionResponse;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Duration;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    /** Whether the site answers a delete of a page well and keeps the page. */
    private boolean keepsPages;
    /** Whether the platform site takes an upload. */
    private boolean takesAttachments;
    /** The status the platform site serves an attachment with after its first delete; empty when it serves none. */
    private String deletedAttachment = "";
    /** Whether the platform site stops serving the space once a page is made, which ends the action proof. */
    private boolean abortsActions;
    /** Whether the action proof runs its custom content steps alone. */
    private boolean customContentAlone;
    /** What the last platform run said it left in the trash. */
    private List<String> inTrash = List.of();
    /** Whether the platform site purges what is in the trash. */
    private boolean purges;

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
    void aRefusedScopeOfTheTokenFailsEachStepOfANonAdminRunThatScopeLeftOutDoesNotName() throws Exception {
        site(NO_SCOPE, NO_SCOPE, NO_SCOPE);

        assertThat(run(true)).containsOnly(Map.entry("DeletePage", "FAIL"),
                Map.entry("CreateSpaceProperty", ScopeLeftOut.OUTCOME), Map.entry("GetContentStateSettings", "FAIL"));
    }

    @Test
    void scopeLeftOutNamesRpcsKindsAndTheStepsOfTheProofs() {
        assertThat(ScopeLeftOut.refused(Status.Code.PERMISSION_DENIED,
                "Confluence 401: {\"code\":401,\"message\":\"Unauthorized; scope does not match\"}")).isTrue();
        assertThat(ScopeLeftOut.refused(Status.Code.PERMISSION_DENIED, "Confluence 403: no")).isFalse();
        assertThat(ScopeLeftOut.refused(Status.Code.UNAUTHENTICATED, "scope does not match")).isFalse();
        assertThat(ScopeLeftOut.rpc("CreateDatabase")).isTrue();
        assertThat(ScopeLeftOut.rpc("CreatePage")).isFalse();
        assertThat(ScopeLeftOut.actionStep("create_database makes a database under the page")).isTrue();
        assertThat(ScopeLeftOut.actionStep("create_page makes a page")).isFalse();
        assertThat(ScopeLeftOut.kind("smart_link")).isTrue();
        assertThat(ScopeLeftOut.kind("page")).isFalse();
        assertThat(ScopeLeftOut.writeStep("create a property of the space")).isTrue();
        assertThat(ScopeLeftOut.writeStep("create a page under the space")).isFalse();
        assertThat(new ActionProofSteps.Acted(List.of(), ScopeLeftOut.OUTCOME, "Confluence 401: scope does not match")
                .refused(AdminOnly.CREATE_SPACE)).isEqualTo("FAILED_" + ScopeLeftOut.OUTCOME);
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
    void aPurgeThatSucceedsAfterARefusedReadOfTheTrashFails() throws Exception {
        site(NO_CONTENT, NOT_FOUND, FORBIDDEN);

        assertThat(run(true)).containsEntry("DeletePage", "FAIL").containsEntry("CreateSpaceProperty", "PASS");
        assertThat(fake.requestsTo(V2 + "pages/100")).anyMatch(request -> request.method().equals("DELETE")
                && String.valueOf(request.query()).contains("purge=true"));
    }

    @Test
    void aDeletedPageTheSiteStillServesFails() throws Exception {
        keepsPages = true;
        site(NOT_FOUND, NOT_FOUND, FORBIDDEN);

        assertThat(run(true)).containsEntry("DeletePage", "FAIL");
    }

    @Test
    void theWriteProofTellsARefusedPurgeFromAPageThatNeverReachedTheTrash() throws Exception {
        String cleanUp = "everything the run made is deleted through Write";
        // The page goes to the trash and its purge is refused.
        assertThat(platformRun(true, true, true)).containsEntry(cleanUp, "OK");
        assertThat(platformRun(true, false, true).get(cleanUp)).startsWith("LEFT_BEHIND [page:NOT_FOUND");
        // The move to the trash is refused: the page is still on the site.
        assertThat(platformRun(true, true, false).get(cleanUp)).startsWith("LEFT_BEHIND [page:NOT_FOUND");
    }

    @Test
    void theWriteProofNeedsAnAttachmentItTrashedToBeGoneFromTheSite() throws Exception {
        String deleted = "delete the attachment from the trash for good";
        takesAttachments = true;
        // The live site serves the account a trashed attachment, as trashed, and refuses its purge.
        deletedAttachment = "\"status\": \"trashed\"";
        assertThat(platformRun(true, true, true)).containsEntry("move the attachment to the trash", "OK")
                .containsEntry(deleted, "OK").containsEntry("everything the run made is deleted through Write", "OK");
        // It would be as well if the site no longer served it.
        deletedAttachment = "";
        assertThat(platformRun(true, true, true)).containsEntry("move the attachment to the trash", "OK")
                .containsEntry(deleted, "OK");
        // The site took the first delete and still serves the attachment, whose next delete it refuses.
        deletedAttachment = "\"status\": \"current\"";
        assertThat(platformRun(true, true, true)).containsEntry("move the attachment to the trash", "OK")
                .containsEntry(deleted, "NOT_FOUND WRITE_TARGET_MISSING");
    }

    @Test
    void theCleanUpOfAnAbortedActionProofNeedsTheRefusedPurge() throws Exception {
        String cleanUp = "everything the run made is deleted through the actions";
        abortsActions = true;
        assertThat(platformRun(false, true, true)).containsKey("the run").containsEntry(cleanUp, "OK");
        assertThat(platformRun(false, false, true).get(cleanUp)).startsWith("LEFT_BEHIND [page:NOT_FOUND");
        purges = true;
        assertThat(platformRun(false, true, true).get(cleanUp)).startsWith("LEFT_BEHIND [page:NOT_REFUSED");
    }

    @Test
    void theCustomContentActionNeedsTheRefusedPurge() throws Exception {
        String deleted = "delete_custom_content answers its result and no receipt";
        customContentAlone = true;
        assertThat(platformRun(false, true, true)).containsEntry(deleted, "OK");
        assertThat(platformRun(false, false, true)).containsEntry(deleted, "FAILED_NOT_FOUND");
        purges = true;
        assertThat(platformRun(false, true, true)).containsEntry(deleted, "NOT_REFUSED");
        assertThat(platformRun(false, false, true)).containsEntry(deleted, "OK");
    }

    @Test
    void aCleanUpPurgeThatIsNotRefusedFailsANonAdminRun() throws Exception {
        site(NOT_FOUND, NOT_FOUND, FORBIDDEN);
        assertThat(scenarioRun(true, Set.of("setup", WriteScenarios.CLEANUP))).doesNotContainKey("Purge");
        site(NO_CONTENT, NOT_FOUND, FORBIDDEN);
        assertThat(scenarioRun(true, Set.of("setup", WriteScenarios.CLEANUP))).containsEntry("Purge", "FAIL");
        assertThat(scenarioRun(false, Set.of("setup", WriteScenarios.CLEANUP))).doesNotContainKey("Purge");
        site(NO_SCOPE, NOT_FOUND, FORBIDDEN);
        assertThat(scenarioRun(true, Set.of("setup", WriteScenarios.CLEANUP))).containsEntry("Purge", "FAIL");
    }

    @Test
    void whatStaysInTheTrashIsReported() throws Exception {
        assertThat(aclRun(true, false, NOT_FOUND).report("site")).contains("page 100 (in the trash, not purged)");
        assertThat(aclRun(false, false, NO_CONTENT).report("site")).contains("Nothing.");
        platformRun(true, true, true);
        assertThat(inTrash).containsExactly("page");
        platformRun(false, true, true);
        assertThat(inTrash).containsExactly("left in the trash, the purge refused: page");
    }

    @Test
    void theAttachmentStepNeedsTheRefusedPurge() throws Exception {
        assertThat(attachmentRun(true, NOT_FOUND)).isEqualTo("PASS");
        assertThat(attachmentRun(true, NO_CONTENT)).isEqualTo("FAIL");
        assertThat(attachmentRun(true, NO_SCOPE)).isEqualTo("FAIL");
        assertThat(attachmentRun(false, NO_CONTENT)).isEqualTo("PASS");
    }

    @Test
    void theActionProofExpectsTheRefusedPurgeAndNoOtherRefusal() throws Exception {
        String deleted = "delete_page deletes the page";
        assertThat(platformRun(false, true, true)).containsEntry(deleted, "OK");
        assertThat(platformRun(false, false, true)).containsEntry(deleted, "FAILED_NOT_FOUND");
        assertThat(platformRun(false, true, false)).containsEntry(deleted, "FAILED_NOT_FOUND");
    }

    @Test
    void theAclRunAsksForTheDeleteOfASpaceOnlyWhenNoneHasTheKeyOfTheRun() throws Exception {
        AclScenarios none = aclRun(true, false, NOT_FOUND);
        assertThat(deleteSpace(none)).containsExactly("PASS");
        assertThat(none.leftBehind()).isEmpty();
        assertThat(spaceDeletes()).hasSize(1);

        fake.clearRequests();
        assertThat(deleteSpace(aclRun(true, true, NOT_FOUND))).containsExactly("FAIL");
        assertThat(spaceDeletes()).isEmpty();

        fake.clearRequests();
        assertThat(aclRun(true, false, NO_CONTENT).leftBehind()).hasSize(2)
                .allSatisfy(left -> assertThat(left).contains("NOT_REFUSED"));

        fake.clearRequests();
        aclRun(false, false, NOT_FOUND);
        assertThat(spaceDeletes()).isEmpty();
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
        // What the live site answered, and a malformed request.
        assertThat(new ActionProofSteps.Acted(List.of(), "INVALID_ARGUMENT", "Confluence 400: {\"errors\":[{"
                + "\"message\":{\"key\":\"only.personal.labels.permitted\"}}]}").refused(AdminOnly.ADD_SPACE_LABELS))
                        .isEqualTo("OK");
        assertThat(new ActionProofSteps.Acted(List.of(), "INVALID_ARGUMENT",
                "Confluence 400: Unrecognized field prefx").refused(AdminOnly.ADD_SPACE_LABELS))
                        .isEqualTo("FAILED_INVALID_ARGUMENT");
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

    @Test
    void aRefusedPurgeSaysThatTheItemStaysInTheTrash() {
        StatusRuntimeException refusal = Status.NOT_FOUND.withDescription("Confluence 404: {}").asRuntimeException();
        assertThat(AdminOnly.PURGE.call(true, () -> {
            throw refusal;
        })).isTrue();
        assertThat(AdminOnly.PURGE.call(false, () -> { })).isFalse();
        assertThatThrownBy(() -> AdminOnly.PURGE.call(false, () -> {
            throw refusal;
        })).isSameAs(refusal);
    }

    /** The site's answers to a purge, a new space property and the state settings; a trashed page is not served. */
    private void site(FakeConfluenceServer.Stub purge, FakeConfluenceServer.Stub property,
            FakeConfluenceServer.Stub settings) {
        AtomicBoolean trashed = new AtomicBoolean();
        fake.intercept(request -> {
            boolean page = request.path().equals(V2 + "pages/100");
            String query = String.valueOf(request.query());
            if (page && request.method().equals("DELETE")) {
                if (query.contains("purge=true")) {
                    return purge;
                }
                trashed.set(!keepsPages);
                return NO_CONTENT;
            }
            if (page) {
                return trashed.get() || query.contains("trashed") ? NOT_FOUND : FakeConfluenceServer.Stub.json(PAGE);
            }
            if (request.path().equals(V2 + "pages") && request.method().equals("POST")) {
                trashed.set(false);
                return null;
            }
            if (request.path().equals(V2 + "spaces/7/properties") && request.method().equals("POST")) {
                return property;
            }
            return request.path().endsWith("/state/settings") ? settings : null;
        });
    }

    /** Runs the scenarios that hold the steps and the clean-up; the outcome of each admin-only step. */
    private Map<String, String> run(boolean nonAdmin) throws Exception {
        Map<String, String> outcomes = scenarioRun(nonAdmin, Set.of("setup", "space-properties", "delete-purge",
                "content-states", WriteScenarios.CLEANUP));
        outcomes.keySet().retainAll(STEPS);
        return outcomes;
    }

    /** Runs the named scenarios; the outcome of the last step of each rpc. */
    private Map<String, String> scenarioRun(boolean nonAdmin, Set<String> names) throws Exception {
        ConfluenceConnectorConfig config = config();
        ExchangeTape tape = new RecordingTape(HttpClient.newHttpClient(), recordings, new RecordingScrubber());
        WriteScenarios.Backend backend = new WriteScenarios.Backend("DEMO", "pipestream-live-write-test", false,
                null, null, List.of("token-123"), tape, 0, nonAdmin);
        return serve(config, new ConfluenceClient(config.baseUrl(), config.email(), config.apiToken(),
                Duration.ZERO, tape), channel -> {
            WriteScenarios scenarios = new WriteScenarios(channel, backend);
            for (WriteScenarios.Scenario scenario : scenarios.scenarios()) {
                if (names.contains(scenario.name())) {
                    tape.scenario(scenario.name());
                    scenario.body().run();
                }
            }
            Map<String, String> outcomes = new LinkedHashMap<>();
            scenarios.rows().forEach(row -> outcomes.put(row.rpc(), row.outcome()));
            return outcomes;
        });
    }

    /**
     * Runs the write proof, or the action proof or its delete steps, against a site that makes one page.
     *
     * @param write whether the write proof runs
     * @param trashes whether the site moves the page to the trash; its purge is refused unless {@link #purges}
     * @return the outcome of each step
     */
    private Map<String, String> platformRun(boolean write, boolean nonAdmin, boolean trashes) throws Exception {
        try (FakeConfluenceServer site = FakeConfluenceServer.start();
                ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(
                        ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO), InstantSource.system(),
                        new RereadRetry(Duration.ofSeconds(1), Duration.ofSeconds(1), 2));
                PlatformStack platform = PlatformStack.start(service)) {
            EngSite.stub(site, new CopyOnWriteArrayList<>());
            site.stub(V2 + "spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
            String page = ConfluenceFixtures.pageJson("200", "100", "run page", EngSite.T2.toString());
            site.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page));
            site.stub(V2 + "pages/200", page);
            site.stub(V2 + "pages/201", EngSite.childPage());
            site.stub("/wiki/rest/api/user/current", "{\"type\":\"known\",\"timeZone\":\"UTC\"}");
            if (takesAttachments) {
                // The deletes come after a pass, which lists the spaces.
                site.stub(V2 + "spaces", ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
                site.stub(EngSite.PAGES, ConfluenceFixtures.pageListJson(null, page, EngSite.childPage()));
                site.stub(EngSite.PAGES + "/200/attachments", ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.attachmentJson("a9", "200")));
                site.stub("POST", "/wiki/rest/api/content/200/child/attachment", 200, "{\"results\":[{\"id\":\"a9\"}]}");
            }
            String attachment = ConfluenceFixtures.attachmentJson("a9", "200");
            AtomicBoolean deleted = new AtomicBoolean();
            AtomicBoolean made = new AtomicBoolean();
            site.intercept(request -> {
                boolean delete = request.method().equals("DELETE");
                if (request.path().equals(V2 + "pages") && request.method().equals("POST")) {
                    made.set(true);
                }
                if (request.path().equals(V2 + "spaces/100") && abortsActions && made.get()) {
                    return NOT_FOUND;
                }
                if (request.path().startsWith(V2 + "custom-content") && !delete) {
                    return FakeConfluenceServer.Stub.json("{\"id\":\"c1\",\"type\":\"ac:demo:thing\","
                            + "\"title\":\"run-abcdef custom edited\",\"version\":{\"number\":1}}");
                }
                if ((request.path().equals(V2 + "pages/200") || request.path().equals(V2 + "custom-content/c1"))
                        && delete) {
                    return trashes && (purges || !String.valueOf(request.query()).contains("purge=true"))
                            ? NO_CONTENT : NOT_FOUND;
                }
                if (request.path().equals(V2 + "attachments/a9")) {
                    if (delete) {
                        return deleted.getAndSet(true) ? NOT_FOUND : NO_CONTENT;
                    }
                    return !deleted.get() ? FakeConfluenceServer.Stub.json(attachment)
                            : deletedAttachment.isEmpty() ? NOT_FOUND : FakeConfluenceServer.Stub.json(
                                    attachment.replace("\"status\": \"current\"", deletedAttachment));
                }
                return null;
            });
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(site.baseUrl())
                    .setEmail("bot@pipestream.ai").build(), "token-123").getConnectionId();
            EntityRef space = EntityRef.newBuilder().setConnectorId(ConfluenceKinds.CONNECTOR_ID)
                    .setConnectionId(connectionId).setKind("space").setNativeId("100").build();
            if (write) {
                LiveWriteProof proof = new LiveWriteProof(platform, connectionId, space, "run-abcdef", false)
                        .withNonAdmin(nonAdmin);
                Map<String, String> outcomes = proof.run();
                inTrash = proof.inTrash();
                return outcomes;
            }
            LiveActionProof proof = new LiveActionProof(platform, connectionId, space, "run-abcdef")
                    .withNonAdmin(nonAdmin);
            if (abortsActions) {
                return proof.run();
            }
            if (customContentAlone) {
                new TreeActionSteps(proof.withCustomContent("ac:demo:thing")).customContent("200");
                return proof.outcomes;
            }
            // The delete steps alone: the steps before them wait for what this site never serves.
            proof.remember(space.toBuilder().setKind("page").setNativeId("200").build(),
                    ActionProofSteps.del("delete_page", DeletePageRequest.newBuilder().setId("200").build()),
                    ActionProofSteps.del("delete_page",
                            DeletePageRequest.newBuilder().setId("200").setPurge(true).build()));
            proof.deleteSteps();
            inTrash = proof.notes();
            return proof.outcomes;
        }
    }

    /** Runs the attachment scenario; the outcome of its delete step. */
    private String attachmentRun(boolean nonAdmin, FakeConfluenceServer.Stub purge) throws Exception {
        fake.stub("POST", "/wiki/rest/api/content/100/child/attachment", 200, "{\"results\":[{\"id\":\"a9\"}]}");
        fake.intercept(request -> !request.path().equals(V2 + "attachments/a9") ? null
                : !request.method().equals("DELETE")
                        ? FakeConfluenceServer.Stub.json(ConfluenceFixtures.attachmentJson("a9", "100"))
                        : String.valueOf(request.query()).contains("purge=true") ? purge : NO_CONTENT);
        return scenarioRun(nonAdmin, Set.of("setup", "page-lifecycle", "attachments")).get("DeleteAttachment");
    }

    /** Runs the setup and the clean-up of the ACL scenarios. */
    private AclScenarios aclRun(boolean nonAdmin, boolean spaceExists, FakeConfluenceServer.Stub purge)
            throws Exception {
        fake.intercept(request -> {
            String query = String.valueOf(request.query());
            if (request.path().equals(V2 + "spaces") && query.contains("ACLP") && !spaceExists) {
                return FakeConfluenceServer.Stub.json("{\"results\":[]}");
            }
            if (request.path().equals(V2 + "pages/100") && request.method().equals("DELETE")) {
                return query.contains("purge=true") ? purge : NO_CONTENT;
            }
            return request.path().startsWith("/wiki/rest/api/space") ? NOT_FOUND : null;
        });
        ConfluenceConnectorConfig config = config();
        ExchangeTape tape = new RecordingTape(HttpClient.newHttpClient(), recordings, new RecordingScrubber());
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(), config.apiToken(),
                Duration.ZERO, tape);
        return serve(config, client, channel -> {
            AclScenarios scenarios = new AclScenarios(channel, new AclScenarios.Backend("DEMO", "run",
                    List.of("token-123"), tape, "", config, client, nonAdmin));
            for (AclScenarios.Scenario scenario : scenarios.scenarios()) {
                if (Set.of("setup", AclScenarios.CLEANUP).contains(scenario.name())) {
                    tape.scenario(scenario.name());
                    scenario.body().run();
                }
            }
            return scenarios;
        });
    }

    private static List<String> deleteSpace(AclScenarios scenarios) {
        return scenarios.rows().stream().filter(row -> row.rpc().equals("DeleteSpace"))
                .map(AclScenarios.Row::outcome).toList();
    }

    private List<FakeConfluenceServer.RecordedRequest> spaceDeletes() {
        return fake.requests().stream().filter(request -> request.method().equals("DELETE")
                && request.path().startsWith("/wiki/rest/api/space")).toList();
    }

    private ConfluenceConnectorConfig config() {
        return ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl()).email("bot@pipestream.ai")
                .apiToken("token-123").pageSize(25).build();
    }

    /** Runs {@code body} against the service over {@code client}. */
    private static <T> T serve(ConfluenceConnectorConfig config, ConfluenceClient client,
            Function<ManagedChannel, T> body) throws Exception {
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder().defaultConnection(config, client).build())
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        try {
            return body.apply(channel);
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }
}
