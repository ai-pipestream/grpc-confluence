package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.ExtractCompleted;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.server.GrpcTransport;
import io.grpc.ManagedChannel;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Two passes over the live test space through a running stack of containers: this connector, the platform's
 * core and its OKF sink. The bundle the sink wrote is compared with what the site itself returns. Read-only
 * against the site. Run with {@code scripts/live-core.sh}, which starts the stack; the report holds counts
 * and no names.
 */
class ConfluenceLiveThroughCoreIT {

    /** The directory of the stack, made by the core's {@code compose/new-stack.sh}. */
    private static final String ENV_STACK_DIR = "STACK_DIR";
    /** The token the core accepts from an operator. */
    private static final String ENV_OPERATOR_TOKEN = "OPERATOR_TOKEN";
    /** The port of the core on this machine. */
    private static final String ENV_CORE_PORT = "CORE_PORT";

    private static final String SPACE_KEY = "CLAUDEGRPC";
    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    private static final Duration PASS_PATIENCE = Duration.ofMinutes(20);
    private static final Duration DELIVERY_PATIENCE = Duration.ofMinutes(10);
    /** Longer than the sink waits before it writes a bundle, and the core before it looks for due rows. */
    private static final Duration QUIET = Duration.ofSeconds(45);

    private final List<String> report = new ArrayList<>();

    @Test
    void theBundleHoldsWhatTheSiteReturnsAndASecondPassDeliversNothing() throws Exception {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        String stack = System.getenv(ENV_STACK_DIR);
        assumeTrue(email != null && token != null && stack != null,
                "no live Confluence credentials or no running stack in the environment; skipping");
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(setting(ConfluenceConnectorConfig.ENV_BASE_URL, DEFAULT_BASE_URL))
                .apiBaseUrl(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL))
                .email(email).apiToken(token).build();
        ManagedChannel channel = GrpcTransport.from(Map.of(
                GrpcTransport.ENV_TLS_TRUST_FILE, Path.of(stack, "tls/ca.pem").toString(),
                GrpcTransport.ENV_CALL_TOKEN, System.getenv(ENV_OPERATOR_TOKEN)))
                .channel("localhost:" + setting(ENV_CORE_PORT, "9098")).build();
        try (ConfluenceClient site = new ConfluenceClient(config)) {
            CoreOperator core = new CoreOperator(channel);
            core.connect("connector:9095", "sinks:9099", ConnectorSettings.newBuilder().setBaseUrl(config.baseUrl())
                    .setApiBaseUrl(Objects.requireNonNullElse(
                            System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL), ""))
                    .setEmail(email).addSpaceKeys(SPACE_KEY).build(), token, "/bundles");

            firstPass(core);
            Path bundle = Path.of(stack, "bundles/confluence", CoreOperator.CONNECTION);
            compare(site, new ConfluenceMapper(config.baseUrl()), core.rows(), bundle);
            secondPass(core, bundle);
        } finally {
            channel.shutdownNow();
            Files.write(Path.of(System.getProperty("liveCore.report")), report);
        }
    }

    /** Sweeps the space in full and waits until the sink has acknowledged every row. */
    private void firstPass(CoreOperator core) throws Exception {
        List<WatchRunResponse> run = core.extract(false, PASS_PATIENCE);
        PassCompleted pass = completed(core, run);
        report.add("First pass: " + new TreeMap<>(pass.getEntityCountsMap()) + ", entity errors " + pass.getErrors());
        assertThat(pass.getFull()).as("the first pass sweeps the space in full").isTrue();
        assertThat(spaceMarker(run).getCursor()).as("the marker of the space carries its cursor").isNotEmpty();

        long started = System.nanoTime();
        try {
            CoreOperator.eventually(DELIVERY_PATIENCE, () -> assertThat(core.rows()).isNotEmpty()
                    .allMatch(row -> row.getStatus() == AssetStatus.ASSET_STATUS_SYNCED));
        } finally {
            Map<String, Integer> statuses = new TreeMap<>();
            core.rows().forEach(row -> statuses.merge(row.getStatus().name().replace("ASSET_STATUS_", ""), 1,
                    Integer::sum));
            report.add("Rows by status " + Duration.ofNanos(System.nanoTime() - started).toSeconds()
                    + " s after the pass: " + statuses);
            // A row of a space is an item of the test space, whose errors name no person.
            core.rows().stream().filter(row -> row.hasScope() && !row.getErrorMessage().isEmpty())
                    .map(row -> "Not delivered: " + row.getRef().getKind() + ": " + row.getErrorMessage())
                    .distinct().limit(20).forEach(report::add);
        }
    }

    /** Every page and attachment the site lists is in the bundle, with the bytes the site returns for it. */
    private void compare(ConfluenceClient site, ConfluenceMapper mapper, List<Asset> rows, Path bundle)
            throws Exception {
        Space space = mapper.toSpace(site.getPage("/api/v2/spaces", Map.of("keys", SPACE_KEY)).body()
                .path("results").path(0));
        Map<String, byte[]> expected = new TreeMap<>();
        List<Path> concepts = new ArrayList<>();
        List<String> pages = new ArrayList<>();
        List<String> attachments = new ArrayList<>();
        long attachmentBytes = 0;
        for (JsonNode node : all(site, "/api/v2/pages", Map.of("space-id", space.getId(), "limit", "100",
                "body-format", "storage"))) {
            Page page = mapper.toPage(node);
            pages.add(page.getId());
            concepts.add(bundle.resolve("okf/pages/" + page.getId() + ".md"));
            String body = page.getBody().getStorage().getValue();
            if (!body.isBlank()) {
                expected.put(page.getWebUrl(), body.getBytes(StandardCharsets.UTF_8));
            }
            for (JsonNode listed : all(site, "/api/v2/pages/" + page.getId() + "/attachments",
                    Map.of("limit", "100"))) {
                Attachment attachment = mapper.toAttachment(listed);
                attachments.add(attachment.getId());
                concepts.add(bundle.resolve("okf/attachments/" + attachment.getId() + ".md"));
                try (InputStream content = site.openAttachmentStream(attachment.getDownloadUrl()).body()) {
                    byte[] bytes = content.readAllBytes();
                    attachmentBytes += bytes.length;
                    expected.put(attachment.getDownloadUrl(), bytes);
                }
            }
        }
        report.add("The site returns " + pages.size() + " pages and " + attachments.size() + " attachments of "
                + attachmentBytes + " bytes");
        assertThat(pages).as("the test space has pages").isNotEmpty();
        assertThat(attachments).as("the test space has an attachment on a page").isNotEmpty();
        assertThat(ids(rows, "page")).as("page rows").containsAll(pages);
        assertThat(ids(rows, "attachment")).as("attachment rows").containsAll(attachments);

        CoreOperator.eventually(DELIVERY_PATIENCE, () -> {
            assertThat(concepts).as("concept files").allMatch(Files::exists);
            Map<String, byte[]> archived = archived(bundle);
            expected.forEach((uri, bytes) -> assertThat(archived.get(uri))
                    .as("the archived bytes of %s", uri).isEqualTo(bytes));
        });
        report.add("The bundle holds each of them, and its archive the same bytes as the site");
    }

    /** Reads the space from its stored cursor: nothing changed, so no row and no file of the bundle does. */
    private void secondPass(CoreOperator core, Path bundle) throws Exception {
        Map<String, String> rows = CoreOperator.versions(core.rows());
        Map<String, String> files = files(bundle);

        List<WatchRunResponse> run = core.extract(true, PASS_PATIENCE);
        PassCompleted pass = completed(core, run);
        report.add("Second pass: " + new TreeMap<>(pass.getEntityCountsMap()) + ", entity errors " + pass.getErrors());
        assertThat(pass.getFull()).as("the second pass starts from the stored cursor").isFalse();
        assertThat(spaceMarker(run).getEnumeratedKindsList()).as("kinds the second pass listed in full").isEmpty();
        Thread.sleep(QUIET);

        Map<String, String> after = CoreOperator.versions(core.rows());
        long changed = after.entrySet().stream().filter(row -> !row.getValue().equals(rows.get(row.getKey()))).count();
        report.add("Rows the second pass changed or delivered: " + changed + " of " + after.size());
        assertThat(changed).as("rows changed or delivered by the second pass").isZero();
        assertThat(after.keySet()).as("rows after the second pass").isEqualTo(rows.keySet());
        assertThat(files(bundle)).as("the files of the bundle").isEqualTo(files);
        report.add("Files of the bundle, all unchanged by the second pass: " + files.size());
    }

    private PassCompleted completed(CoreOperator core, List<WatchRunResponse> run) {
        ExtractCompleted end = run.getLast().getCompleted();
        if (end.getState() != RunState.RUN_STATE_COMPLETED) {
            report.add("The run ended " + end.getState() + ": " + core.failure(end.getRunId()));
        }
        assertThat(end.getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        return run.stream().filter(entry -> entry.getConnector().hasPassCompleted())
                .map(entry -> entry.getConnector().getPassCompleted()).findFirst().orElseThrow();
    }

    private static ScopeCompleted spaceMarker(List<WatchRunResponse> run) {
        List<ScopeCompleted> markers = run.stream().map(entry -> entry.getConnector().getScopeCompleted())
                .filter(ScopeCompleted::hasScope).toList();
        assertThat(markers).as("the pass covers one space").hasSize(1);
        return markers.getFirst();
    }

    private static List<String> ids(List<Asset> rows, String kind) {
        return rows.stream().filter(row -> row.getRef().getKind().equals(kind))
                .map(row -> row.getRef().getNativeId()).toList();
    }

    /** Every item of a list of the site. */
    private static List<JsonNode> all(ConfluenceClient site, String path, Map<String, String> query)
            throws IOException, InterruptedException {
        List<JsonNode> items = new ArrayList<>();
        ResultPage page = site.getPage(path, query);
        page.body().path("results").forEach(items::add);
        while (page.nextUrl() != null) {
            page = site.getPage(page.nextUrl(), Map.of());
            page.body().path("results").forEach(items::add);
        }
        return items;
    }

    /** The archived resources of a bundle by the URL they came from. */
    private static Map<String, byte[]> archived(Path bundle) throws IOException {
        try (InputStream in = new GZIPInputStream(Files.newInputStream(bundle.resolve("bundle.warc.gz")))) {
            Map<String, byte[]> archived = new TreeMap<>();
            for (WarcParse.Record record : WarcParse.parse(in.readAllBytes())) {
                if ("resource".equals(record.type())) {
                    archived.put(record.targetUri(), record.block());
                }
            }
            return archived;
        }
    }

    /** The SHA-256 and the time of the last change of every file of a bundle, by path. */
    private static Map<String, String> files(Path bundle) throws Exception {
        Map<String, String> files = new TreeMap<>();
        try (Stream<Path> tree = Files.walk(bundle)) {
            for (Path file : tree.filter(Files::isRegularFile).toList()) {
                files.put(bundle.relativize(file).toString(), HexFormat.of().formatHex(MessageDigest
                        .getInstance("SHA-256").digest(Files.readAllBytes(file)))
                        + " " + Files.getLastModifiedTime(file));
            }
        }
        return files;
    }

    private static String setting(String variable, String unset) {
        String value = System.getenv(variable);
        return value == null || value.isBlank() ? unset : value.strip();
    }
}
