package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Calls every read rpc of {@code ConfluenceService} once against the real
 * Confluence workspace (write rpcs are reported SKIPPED; see
 * {@link ConfluenceLiveWriteIT}) and writes a coverage report
 * ({@code build/live-coverage.md}, also printed to stdout).
 *
 * <p>Gated on the same credentials as {@link ConfluenceLiveSmokeIT}
 * ({@code CONFLUENCE_EMAIL} + {@code CONFLUENCE_API_TOKEN}; base URL from
 * {@code CONFLUENCE_BASE_URL}), optionally {@code CONFLUENCE_SPACES} to pick
 * the candidate spaces. Excluded from the default {@code test} task; run with
 * {@code ./gradlew :grpc-confluence-service:liveCoverageTest}.</p>
 *
 * <p>Ids are discovered first (space, page, blog post, attachment, comments,
 * tree nodes, label, task, user, ...); an entity kind the tenant does not
 * have is reported SKIPPED. The test fails only on defects in this
 * codebase: INTERNAL / UNKNOWN that is not an upstream 5xx, a mapping
 * (validation) failure, a download byte mismatch, duplicate Sync entity ids,
 * or a non-gRPC exception. Permission and not-found answers are reported,
 * not failed. Credential values never reach the report or stdout.</p>
 *
 * <p>This class starts the stack and runs the reads in order; the reads live in
 * {@link ContentCoverage}, {@link SpaceCoverage}, {@link SiteCoverage} and
 * {@link PlatformCoverage} over the run state {@link LiveCoverageCalls} shares.</p>
 */
class ConfluenceLiveCoverageIT extends LiveCoverageCalls {

    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    /** Max candidate spaces probed when picking the richest one. */
    private static final int SPACE_CANDIDATES = 5;

    private ContentCoverage content;
    private SpaceCoverage spaces;
    private SiteCoverage site;
    private PlatformCoverage platform;

    @Test
    void everyRpcAgainstTheLiveWorkspace() throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        String baseUrl = System.getenv(ConfluenceConnectorConfig.ENV_BASE_URL);
        if (baseUrl == null || baseUrl.isBlank()) {
            baseUrl = DEFAULT_BASE_URL;
        }
        List<String> spaceKeys = new ArrayList<>();
        String spacesEnv = System.getenv(ConfluenceConnectorConfig.ENV_SPACES);
        if (spacesEnv != null) {
            for (String part : Strings.split(spacesEnv, ',')) {
                if (!part.isBlank()) {
                    spaceKeys.add(part.strip());
                }
            }
        }
        Path out = Path.of(System.getProperty("liveCoverage.report", "build/live-coverage.md"));
        List<String> failures = run(baseUrl, email, token, spaceKeys, out);
        assertThat(failures).as("defects found by the live coverage run (see %s)", out).isEmpty();
    }

    /**
     * The whole run against {@code baseUrl}: exercises every rpc, writes and
     * prints the report, and answers the failure lines (empty when clean).
     */
    List<String> run(String baseUrl, String email, String token, List<String> spaceKeys, Path out)
            throws Exception {
        this.baseUrl = baseUrl;
        this.email = email;
        this.token = token;
        // Small REST pages for the per-rpc probes; the crawl gets the default.
        ConfluenceConnectorConfig probeConfig = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).email(email).apiToken(token).pageSize(PROBE_PAGE_SIZE).build();
        ConfluenceConnectorConfig syncConfig = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).email(email).apiToken(token).build();
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        String probeName = InProcessServerBuilder.generateName();
        String syncName = InProcessServerBuilder.generateName();
        Server probeServer = InProcessServerBuilder.forName(probeName).executor(executor)
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(probeConfig, new ConfluenceClient(probeConfig))
                        .build())
                .build().start();
        Server syncServer = InProcessServerBuilder.forName(syncName).executor(executor)
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(syncConfig, new ConfluenceClient(syncConfig))
                        .build())
                .build().start();
        ManagedChannel probeChannel = InProcessChannelBuilder.forName(probeName).build();
        ManagedChannel syncChannel = InProcessChannelBuilder.forName(syncName).build();
        Instant started = Instant.now();
        try {
            ActionShadow shadow = new ActionShadow();
            stub = ConfluenceServiceGrpc.newBlockingStub(ClientInterceptors.intercept(probeChannel, shadow));
            syncStub = ConfluenceServiceGrpc.newBlockingStub(syncChannel);
            content = new ContentCoverage(this);
            spaces = new SpaceCoverage(this);
            site = new SiteCoverage(this);
            platform = new PlatformCoverage(this);
            exercise(spaceKeys);
            platform.actions(shadow);
        } finally {
            probeChannel.shutdownNow();
            syncChannel.shutdownNow();
            probeServer.shutdownNow();
            syncServer.shutdownNow();
            probeServer.awaitTermination(10, TimeUnit.SECONDS);
            syncServer.awaitTermination(10, TimeUnit.SECONDS);
            executor.shutdownNow();
        }

        // Writes are never sent to a real workspace.
        ConfluenceWriteRoutes.rpcs().forEach(rpc ->
                rows.add(new Row(rpc, rpc, "SKIPPED", "write rpc: the live run is read-only", false)));

        // Every rpc of the service must have been called (or skipped for lack of data).
        Set<String> seen = new LinkedHashSet<>();
        rows.forEach(row -> seen.add(row.rpc()));
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            if (!seen.contains(rpc)) {
                rows.add(new Row(rpc, rpc, "FAIL", "not exercised by this test", true));
            }
        }

        String report = report(URI.create(baseUrl).getHost(), started);
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.writeString(out, report, StandardCharsets.UTF_8);
        System.out.println(report);
        System.out.println(TAG + "report written to " + out.toAbsolutePath());

        List<String> failures = new ArrayList<>();
        rows.stream().filter(Row::failure)
                .forEach(row -> failures.add(scrub(row.label() + ": " + row.outcome() + " " + row.detail())));
        return failures;
    }

    // Exercises every rpc.
    private void exercise(List<String> spaceKeys) {
        // ------------------------------------------------------- spaces --
        int candidates = spaceKeys.isEmpty() ? SPACE_CANDIDATES : spaceKeys.size();
        List<StreamSpacesResponse> spaceRows = stream("StreamSpaces", "StreamSpaces", candidates,
                s -> s.streamSpaces(StreamSpacesRequest.newBuilder().addAllKeys(spaceKeys)
                        .setLimit(candidates).build()),
                list -> "keys " + join(list, r -> r.getSpace().getKey()));
        if (spaceRows == null || spaceRows.isEmpty()) {
            skipAll("no space visible to the credentials");
            return;
        }
        Space space = null;
        Space syncSpace = null;
        int best = -1;
        int smallest = Integer.MAX_VALUE;
        for (StreamSpacesResponse row : spaceRows) {
            Space candidate = row.getSpace();
            int size = content.countContent(candidate.getId());
            if (size > best) {
                best = size;
                space = candidate;
            }
            if (size > 0 && size < smallest) {
                smallest = size;
                syncSpace = candidate;
            }
        }
        if (syncSpace == null) {
            syncSpace = space;
        }
        discovered.put("space (probes)", space.getKey() + " (" + space.getId() + ") \"" + space.getName()
                + "\", " + best + " pages+blog posts counted (capped at 50)");
        discovered.put("space (Sync)", syncSpace.getKey() + " (" + syncSpace.getId() + ")");
        String spaceId = space.getId();

        unary("GetSpace", "GetSpace [id, all includes]",
                s -> s.getSpace(GetSpaceRequest.newBuilder().setId(spaceId)
                        .setInclude(SpaceIncludes.newBuilder().setIcon(true).setOperations(true)
                                .setProperties(true).setPermissions(true).setRoleAssignments(true)
                                .setLabels(true))
                        .build()),
                r -> "key " + r.getSpace().getKey() + ", " + r.getSpace().getPermissionsCount()
                        + " permissions, " + r.getSpace().getSpacePropertiesCount() + " properties");
        String spaceKey = space.getKey();
        unary("GetSpace", "GetSpace [key]",
                s -> s.getSpace(GetSpaceRequest.newBuilder().setKey(spaceKey).build()),
                r -> "id " + r.getSpace().getId());

        // ------------------------------------------- pages and blog posts --
        List<ListPagesResponse> pages = stream("ListPages", "ListPages [space]", LIST_CAP,
                s -> s.listPages(ListPagesRequest.newBuilder().setSpaceId(spaceId).build()),
                list -> join(list, r -> r.getPage().getId()));
        String pageId = !space.getHomepageId().isBlank() ? space.getHomepageId()
                : pages == null || pages.isEmpty() ? null : pages.get(0).getPage().getId();
        Page page = readPage(pageId);
        String blogId = content.blogPosts(spaceId);
        Attachment attachment = content.attachments(pageId);
        String footerId = content.comment(pageId, CommentKind.COMMENT_KIND_FOOTER, "footer");
        String inlineId = content.comment(pageId, CommentKind.COMMENT_KIND_INLINE, "inline");
        content.contentTree(spaceId, pageId, pages);
        content.labels(spaceId, pageId);
        content.pageSubResources(spaceId, pageId, page);
        content.tasks(spaceId);
        String accountId = spaces.users(space, page, pageId);
        spaces.dataPolicyAndApp(spaceId);
        spaces.spaceSubResources(spaceId, spaceKey);
        spaces.contentStates(spaceKey, pageId);
        site.siteAndRoles(spaceId, spaceKey, pageId, accountId);
        content.resolveContentTypes(pageId, blogId, attachment, footerId, inlineId);
        probe();
        platform.sync(syncSpace);
        platform.extract(syncSpace);
    }

    /** Reads the page with every include; null without a page. */
    private Page readPage(String pageId) {
        Page page = pageId == null ? null : unary("GetPage", "GetPage [all includes]",
                s -> s.getPage(GetPageRequest.newBuilder().setId(pageId)
                        .setInclude(ContentIncludes.newBuilder().setLabels(true).setProperties(true)
                                .setOperations(true).setLikes(true).setVersions(true)
                                .setFavoritedByCurrentUser(true).setDirectChildren(true)
                                .setCollaborators(true))
                        .build()),
                r -> "\"" + r.getPage().getTitle() + "\" v" + r.getPage().getVersion().getNumber()).getPage();
        if (pageId == null) {
            skip("GetPage", "no page in the space");
        } else {
            discovered.put("page", pageId + (page == null ? "" : " \"" + page.getTitle() + "\""));
        }
        return page;
    }

    /** Probes the configured connection. */
    private void probe() {
        unary("ProbeConnection", "ProbeConnection [configured credentials]",
                s -> s.probeConnection(ProbeConnectionRequest.newBuilder().setLimit(3).build()),
                r -> "ok=" + r.getOk() + ", " + r.getSpaceKeysCount() + " key(s)"
                        + (r.getOk() ? "" : ", " + r.getErrorMessage()));
    }
}
