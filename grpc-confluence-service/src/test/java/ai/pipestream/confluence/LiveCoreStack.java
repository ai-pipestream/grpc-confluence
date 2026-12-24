package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractCompleted;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.server.GrpcTransport;
import io.grpc.ManagedChannel;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The stack of containers {@code scripts/live-core.sh} started and the live test space it reads, for the live
 * tests of the whole path. A test adds the lines of its report, which hold counts and codes and no names, to
 * the file that the Gradle task names.
 */
final class LiveCoreStack implements AutoCloseable {

    /** The directory of the stack, made by the core's {@code compose/new-stack.sh}. */
    private static final String ENV_STACK_DIR = "STACK_DIR";
    /** The token the core accepts from an operator. */
    private static final String ENV_OPERATOR_TOKEN = "OPERATOR_TOKEN";
    /** The port of the core on this machine. */
    private static final String ENV_CORE_PORT = "CORE_PORT";

    static final String SPACE_KEY = "CLAUDEGRPC";
    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    private static final Duration PASS_PATIENCE = Duration.ofMinutes(20);

    private final ConfluenceConnectorConfig config;
    private final Path directory;
    private final ManagedChannel channel;
    private final CoreOperator core;
    private final ConfluenceClient site;
    private final List<String> report = new ArrayList<>();

    private LiveCoreStack(String email, String token, String directory) {
        config = ConfluenceConnectorConfig.builder()
                .baseUrl(setting(ConfluenceConnectorConfig.ENV_BASE_URL, DEFAULT_BASE_URL))
                .apiBaseUrl(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL))
                .email(email).apiToken(token).build();
        this.directory = Path.of(directory);
        channel = GrpcTransport.from(Map.of(
                GrpcTransport.ENV_TLS_TRUST_FILE, this.directory.resolve("tls/ca.pem").toString(),
                GrpcTransport.ENV_CALL_TOKEN, System.getenv(ENV_OPERATOR_TOKEN)))
                .channel("localhost:" + setting(ENV_CORE_PORT, "9098")).build();
        core = new CoreOperator(channel);
        site = new ConfluenceClient(config);
    }

    /**
     * Opens the stack the environment names.
     *
     * @return the stack; null when the environment names none or holds no live credentials
     */
    static LiveCoreStack open() {
        String email = LiveCredentials.email();
        String token = LiveCredentials.token();
        String directory = System.getenv(ENV_STACK_DIR);
        return email == null || token == null || directory == null ? null
                : new LiveCoreStack(email, token, directory);
    }

    /** Registers the connector and the OKF sink, connects the test space and binds it to a bundle. */
    void connect() {
        connect(0);
    }

    /**
     * Connects as {@link #connect()} does.
     *
     * @param pageSize how many items the connector lists at a time; 0 for its default
     */
    void connect(int pageSize) {
        core.connect("connector:9095", "sinks:9099", ConnectorSettings.newBuilder().setBaseUrl(config.baseUrl())
                .setPageSize(pageSize)
                .setApiBaseUrl(Objects.requireNonNullElse(
                        System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL), ""))
                .setEmail(config.email()).addSpaceKeys(SPACE_KEY).build(), config.apiToken(), "/bundles");
    }

    CoreOperator core() {
        return core;
    }

    ConfluenceClient site() {
        return site;
    }

    ConfluenceMapper mapper() {
        return new ConfluenceMapper(config.baseUrl());
    }

    /** The directory the script made for the stack. */
    Path directory() {
        return directory;
    }

    /** The bundle of the test space under a directory of the OKF sink's store. */
    Path bundle(String store) {
        return directory.resolve(store).resolve("confluence").resolve(CoreOperator.CONNECTION);
    }

    /** The file of an entity's concept in a bundle. */
    Path concept(String store, EntityRef ref) {
        return bundle(store).resolve("okf/" + ref.getKind() + "s/" + ref.getNativeId() + ".md");
    }

    /** Adds a line to the report. */
    void report(String line) {
        report.add(line);
        try {
            Files.write(Path.of(System.getProperty("liveCore.report")), report);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Runs one pass of the space and reports it.
     *
     * @param name what the report calls it
     * @param resume whether it starts from the stored cursors
     * @return its log
     */
    List<WatchRunResponse> pass(String name, boolean resume) {
        return pass(name, resume, PASS_PATIENCE);
    }

    /**
     * Runs one pass of the space and reports it.
     *
     * @param name what the report calls it
     * @param resume whether it starts from the stored cursors
     * @param patience how long it may take
     * @return its log
     */
    List<WatchRunResponse> pass(String name, boolean resume, Duration patience) {
        List<WatchRunResponse> run = core.extract(resume, patience);
        ExtractCompleted end = run.getLast().getCompleted();
        if (end.getState() != RunState.RUN_STATE_COMPLETED) {
            report(name + " ended " + end.getState() + ": " + core.failure(end.getRunId()));
        }
        assertThat(end.getState()).as(name).isEqualTo(RunState.RUN_STATE_COMPLETED);
        PassCompleted pass = completed(run);
        report(name + ": " + new TreeMap<>(pass.getEntityCountsMap()) + ", entity errors " + pass.getErrors()
                + ", rows deleted as gone " + end.getReconciled());
        return run;
    }

    /** The marker that ended the pass of a completed run. */
    static PassCompleted completed(List<WatchRunResponse> run) {
        return run.stream().filter(entry -> entry.getConnector().hasPassCompleted())
                .map(entry -> entry.getConnector().getPassCompleted()).findFirst().orElseThrow();
    }

    /** The test space as the site returns it. */
    Space space() throws IOException, InterruptedException {
        return mapper().toSpace(site.getPage("/api/v2/spaces", Map.of("keys", SPACE_KEY)).body()
                .path("results").path(0));
    }

    /** Every item of a list of the site. */
    List<JsonNode> all(String path, Map<String, String> query) throws IOException, InterruptedException {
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
    static Map<String, byte[]> archived(Path bundle) throws IOException {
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

    @Override
    public void close() {
        channel.shutdownNow();
        site.close();
    }

    private static String setting(String variable, String unset) {
        String value = System.getenv(variable);
        return value == null || value.isBlank() ? unset : value.strip();
    }
}
