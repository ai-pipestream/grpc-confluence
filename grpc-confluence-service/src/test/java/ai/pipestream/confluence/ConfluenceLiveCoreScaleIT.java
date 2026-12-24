package ai.pipestream.confluence;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The scale proof: seeds the live test space with thousands of pages and attachments ({@link ScaleSeed}, left on
 * the site), then runs a full pass, a pass from the cursors, a pass after a few edits and passes after changes
 * of access through a running stack of this connector, the core and its OKF sink, and reports how long each took,
 * how fast rows reached the sink, what the containers used and how large their stores grew. A last full pass
 * shows that the passes from the cursors missed nothing. Run with {@code scripts/live-core.sh --scale}.
 */
class ConfluenceLiveCoreScaleIT {

    /** How many numbered pages the seed holds ({@code SCALE_PAGES}). */
    private static final int PAGES = setting("SCALE_PAGES", 2000);
    private static final int ATTACHMENTS = (PAGES + ScaleSeed.ATTACHMENT_EVERY - 1) / ScaleSeed.ATTACHMENT_EVERY;
    /** The request rate of the seeding client ({@code SCALE_SEED_REQUESTS_PER_SECOND}). */
    private static final int SEED_RATE = setting("SCALE_SEED_REQUESTS_PER_SECOND", 10);
    /** How long one pass and its delivery may take ({@code SCALE_PATIENCE_MINUTES}). */
    private static final Duration PATIENCE = Duration.ofMinutes(setting("SCALE_PATIENCE_MINUTES", 180));
    private static final Duration POLL = Duration.ofSeconds(15);
    /** How long the sink may take to write the bundle once it has every row. */
    private static final Duration BUNDLE_PATIENCE = Duration.ofMinutes(10);
    private static final Duration SAMPLE = Duration.ofSeconds(5);
    /** Longer than the sink waits before it writes a bundle, and the core before it looks for due rows. */
    private static final Duration QUIET = Duration.ofSeconds(45);
    private static final int EDITS = 10;
    /** How often the seed tries what the site refused. */
    private static final int SEED_ROUNDS = 3;
    private static final ObjectMapper JSON = new ObjectMapper();

    private final ComposeStack compose = new ComposeStack();
    private LiveCoreStack stack;

    @Test
    void thousandsOfPagesReachTheSinkAndASecondPassDeliversNothing() throws Exception {
        stack = LiveCoreStack.open();
        assumeTrue(stack != null, "no live Confluence credentials or no running stack in the environment; skipping");
        try (LiveCoreStack open = stack; Sampler sampler = new Sampler()) {
            stack.report("Scale proof with " + PAGES + " numbered pages");
            seed();
            Map<String, Integer> attachments = seededAttachments();
            open.connect();
            sampler.start();
            try {
                long started = firstPass();
                boolean whole = compare(open.bundle("bundles"), attachments, started);
                sizes();
                List<String> changed = unchanged("Second pass", true);
                editPass();
                accessPasses();
                List<String> missed = unchanged("Last full pass", false);
                assertThat(whole).as("the bundle holds every page and seeded attachment").isTrue();
                assertThat(changed).as("rows changed or delivered by the second pass").isEmpty();
                // A pass from the cursor finds no deletes by absence, so an entry taken away keeps its row till then.
                assertThat(missed).as("rows that only the last full pass brought up to date")
                        .allMatch("content_permission (gone)"::equals);
            } finally {
                sampler.report();
                warnings();
            }
        }
    }

    /** Writes what the space does not hold yet of the seed. */
    private void seed() throws Exception {
        String spaceId = stack.space().getId();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(System.getenv().getOrDefault(ConfluenceConnectorConfig.ENV_BASE_URL,
                        "https://pipestreamai.atlassian.net/wiki"))
                .apiBaseUrl(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL))
                .email(LiveCredentials.email()).apiToken(LiveCredentials.token()).build();
        try (ConfluenceClient writer = new ConfluenceClient(config.apiBaseUrl(), config.email(), config.apiToken(),
                new ConfluenceLimits(8, SEED_RATE, 1))) {
            ScaleSeed.Result result = null;
            for (int round = 0; round < SEED_ROUNDS && (result == null || !result.failures().isEmpty()); round++) {
                long started = System.nanoTime();
                Map<String, String> titles = titles(spaceId);
                Duration listing = Duration.ofNanos(System.nanoTime() - started);
                result = new ScaleSeed(writer, spaceId).seed(titles, listing, PAGES);
                stack.report("Listing the " + titles.size() + " pages of the space took " + seconds(listing)
                        + "; the seed found " + result.pagesFound() + " numbered pages");
                stack.report("Seeding created " + result.pagesCreated() + " pages and "
                        + result.attachmentsCreated() + " attachments, " + mib(result.bytesWritten()) + " MiB, in "
                        + seconds(result.writing()) + " at " + SEED_RATE + " requests a second; failures "
                        + result.failures());
            }
            assertThat(result.failures()).as("writes the site refused in the last round of seeding").isEmpty();
        }
    }

    /**
     * Sweeps the space in full, looks at the rows while it runs, and waits until the sink has acknowledged every
     * row.
     *
     * @return when the pass started, in {@link System#nanoTime()}
     */
    private long firstPass() throws Exception {
        CoreOperator core = stack.core();
        long started = System.nanoTime();
        long deadline = started + PATIENCE.toNanos();
        AtomicLong ended = new AtomicLong();
        List<String> progress = new ArrayList<>();
        try (ExecutorService runner = Executors.newSingleThreadExecutor()) {
            Future<List<WatchRunResponse>> pass = runner.submit(() -> {
                List<WatchRunResponse> run = stack.pass("First pass", false, PATIENCE);
                ended.set(System.nanoTime());
                return run;
            });
            while (true) {
                boolean done = pass.isDone();
                long listed = System.nanoTime();
                List<Asset> rows = core.rows();
                Duration listing = Duration.ofNanos(System.nanoTime() - listed);
                long synced = rows.stream().filter(row -> row.getStatus() == AssetStatus.ASSET_STATUS_SYNCED).count();
                progress.add(since(started) + " " + synced + "/" + rows.size() + " in " + listing.toMillis() + " ms");
                if (done) {
                    PassCompleted completed = LiveCoreStack.completed(pass.get());
                    if (synced == rows.size()) {
                        assertThat(completed.getFull()).as("the first pass sweeps the space in full").isTrue();
                        Duration took = Duration.ofNanos(ended.get() - started);
                        Duration all = Duration.ofNanos(System.nanoTime() - started);
                        stack.report("First pass took " + seconds(took) + ": " + rate(completed.getEntityCountsMap()
                                .values().stream().mapToLong(Long::longValue).sum(), took) + " entities a second");
                        stack.report("Every one of " + rows.size() + " rows SYNCED within " + seconds(all)
                                + " of the start of the pass");
                        break;
                    }
                }
                if (System.nanoTime() > deadline) {
                    rows.stream().filter(row -> row.hasScope() && !row.getErrorMessage().isEmpty())
                            .map(row -> "Not delivered: " + row.getRef().getKind() + ": " + row.getErrorMessage())
                            .distinct().limit(20).forEach(stack::report);
                    throw new AssertionError("rows are not SYNCED after " + PATIENCE + ": " + statuses(rows));
                }
                TimeUnit.MILLISECONDS.sleep(POLL.toMillis());
            }
        } finally {
            stack.report("Rows SYNCED/recorded and the time the ledger took to list them: " + thin(progress));
        }
        return started;
    }

    /** The pages that seeded attachments are on, by the URL the site serves each attachment at. */
    private Map<String, Integer> seededAttachments() throws IOException, InterruptedException {
        ConfluenceMapper mapper = stack.mapper();
        Map<String, Integer> seeded = new HashMap<>();
        for (JsonNode node : stack.all("/api/v2/attachments", Map.of("limit", "250"))) {
            var attachment = mapper.toAttachment(node);
            int page = ScaleSeed.attachedTo(attachment.getTitle());
            if (page >= 0 && page < PAGES) {
                seeded.put(attachment.getDownloadUrl(), page);
            }
        }
        assertThat(seeded).as("seeded attachments of the site").hasSize(ATTACHMENTS);
        return seeded;
    }

    /** What the stores of the core and the sink and the bundle hold on disk. */
    private void sizes() throws Exception {
        stack.report("Core store: " + du("core"));
        stack.report("Sink store: " + du("sinks"));
        Path bundle = stack.bundle("bundles");
        long files;
        long bytes;
        try (Stream<Path> tree = Files.walk(bundle)) {
            List<Path> all = tree.filter(Files::isRegularFile).toList();
            files = all.size();
            bytes = 0;
            for (Path file : all) {
                bytes += Files.size(file);
            }
        }
        Path warc = bundle.resolve("bundle.warc.gz");
        stack.report("Bundle: " + files + " files, " + mib(bytes) + " MiB; its archive "
                + (Files.exists(warc) ? mib(Files.size(warc)) + " MiB" : "missing"));
    }

    /**
     * Waits until every page and attachment of the space is in the bundle, seeded attachments and all bodies byte
     * for byte.
     *
     * @return whether the bundle got there in time
     */
    private boolean compare(Path bundle, Map<String, Integer> seeded, long started) throws Exception {
        List<Asset> rows = stack.core().rows();
        ConfluenceMapper mapper = stack.mapper();
        Map<String, byte[]> bodies = new HashMap<>();
        List<String> pages = new ArrayList<>();
        for (JsonNode node : stack.all("/api/v2/pages", Map.of("space-id", stack.space().getId(), "limit", "250",
                "body-format", "storage"))) {
            var page = mapper.toPage(node);
            pages.add(page.getId());
            String body = page.getBody().getStorage().getValue();
            if (!body.isBlank()) {
                bodies.put(page.getWebUrl(), body.getBytes(StandardCharsets.UTF_8));
            }
        }
        Set<String> pageRows = ids(rows, "page");
        Set<String> attachmentRows = ids(rows, "attachment");
        assertThat(pageRows).as("page rows").containsAll(pages);
        assertThat(attachmentRows).as("attachment rows").hasSizeGreaterThanOrEqualTo(ATTACHMENTS);
        List<Path> concepts = Stream.concat(pageRows.stream().map(id -> bundle.resolve("okf/pages/" + id + ".md")),
                attachmentRows.stream().map(id -> bundle.resolve("okf/attachments/" + id + ".md"))).toList();

        long deadline = System.nanoTime() + BUNDLE_PATIENCE.toNanos();
        while (true) {
            long missing = concepts.stream().filter(file -> !Files.exists(file)).count();
            Set<String> right = new HashSet<>();
            Set<Integer> attached = new HashSet<>();
            Path archive = bundle.resolve("bundle.warc.gz");
            long read = System.nanoTime();
            int records = Files.exists(archive) ? WarcStream.resources(archive, (uri, bytes) -> {
                if (Arrays.equals(bodies.get(uri), bytes)) {
                    right.add(uri);
                }
                Integer page = seeded.get(uri);
                if (page != null && Arrays.equals(ScaleSeed.attachment(page).bytes(), bytes)) {
                    attached.add(page);
                }
            }) : 0;
            boolean whole = missing == 0 && right.size() == bodies.size() && attached.size() == ATTACHMENTS;
            if (whole || System.nanoTime() > deadline) {
                stack.report((whole ? "The bundle was whole within " : "The bundle was NOT whole after ")
                        + since(started) + " of the start of the pass: concept files missing " + missing + " of "
                        + concepts.size() + "; its archive (" + records + " resources, read in " + since(read)
                        + ") holds " + right.size() + " of " + bodies.size() + " page bodies as the site returns them"
                        + " and " + attached.size() + " of " + ATTACHMENTS + " seeded attachments byte for byte");
                return whole;
            }
            TimeUnit.MILLISECONDS.sleep(POLL.toMillis());
        }
    }

    /**
     * Reads the space again when nothing changed, so no row should.
     *
     * @param resume whether the pass starts from the stored cursor, or sweeps in full
     * @return the kinds of the rows that did change or were delivered, marked when the pass deleted them
     */
    private List<String> unchanged(String name, boolean resume) throws Exception {
        CoreOperator core = stack.core();
        Map<String, String> before = CoreOperator.versions(core.rows());
        long started = System.nanoTime();
        List<WatchRunResponse> run = stack.pass(name, resume, PATIENCE);
        stack.report(name + " took " + since(started));
        assertThat(LiveCoreStack.completed(run).getFull()).as(name + " sweeps in full").isEqualTo(!resume);
        TimeUnit.MILLISECONDS.sleep(QUIET.toMillis());
        List<Asset> rows = core.rows();
        Map<String, String> after = CoreOperator.versions(rows);
        List<String> changed = rows.stream()
                .filter(row -> !after.get(row.getAssetId()).equals(before.get(row.getAssetId())))
                .map(row -> row.getRef().getKind() + (row.hasDeletedAt() ? " (gone)" : "")).sorted().toList();
        stack.report("Rows that \"" + name + "\" changed or delivered: " + changed.size() + " of " + after.size() + " "
                + changed.stream().distinct().toList());
        return changed;
    }

    /** Edits a few seeded pages and times how long a pass from the cursors takes to bring them to the sink. */
    private void editPass() throws Exception {
        CoreOperator core = stack.core();
        Map<String, String> titles = titles(stack.space().getId());
        Map<String, String> edited = new TreeMap<>();
        int step = Math.max(1, PAGES / EDITS);
        for (int page = step / 2; page < PAGES && edited.size() < EDITS; page += step) {
            String id = titles.get(ScaleSeed.pageTitle(page));
            if (id != null) {
                edited.put(id, edit(id));
            }
        }
        Map<String, String> revisions = rows(core.rows(), edited.keySet());
        long started = System.nanoTime();
        stack.pass("Pass after " + edited.size() + " edits", true, PATIENCE);
        Duration pass = Duration.ofNanos(System.nanoTime() - started);
        CoreOperator.eventually(Duration.ofMinutes(10), () -> {
            List<Asset> rows = core.rows();
            assertThat(rows.stream().filter(row -> edited.containsKey(row.getRef().getNativeId())
                    && row.getRef().getKind().equals("page"))
                    .filter(row -> !row.getRevisionId().equals(revisions.get(row.getRef().getNativeId())))
                    .filter(row -> row.getStatus() == AssetStatus.ASSET_STATUS_SYNCED).count())
                    .as("edited pages with a new revision delivered").isEqualTo(edited.size());
        });
        stack.report("A pass from the cursors after " + edited.size() + " edits took " + seconds(pass)
                + "; the edits were delivered " + seconds(Duration.ofNanos(System.nanoTime() - started))
                + " after it started");
    }

    /**
     * Restricts a section and one page and moves another page, reads the space from its cursor, takes the changes
     * back and reads it again. The pages below the section get no new version, only other access.
     */
    private void accessPasses() throws Exception {
        Map<String, String> titles = titles(stack.space().getId());
        String section = titles.get(ScaleSeed.sectionTitle(0));
        String home = titles.get(ScaleSeed.sectionTitle(1));
        String restricted = titles.get(ScaleSeed.pageTitle(ScaleSeed.PAGES_PER_SECTION + 1));
        String moved = titles.get(ScaleSeed.pageTitle(ScaleSeed.PAGES_PER_SECTION + 2));
        Set<String> pages = new HashSet<>(Set.of(section, restricted, moved));
        for (int page = 0; page < ScaleSeed.PAGES_PER_SECTION; page++) {
            pages.add(titles.get(ScaleSeed.pageTitle(page)));
        }
        String account = stack.site().get("/rest/api/user/current").path("accountId").asString();
        try {
            restrict(section, account, "read", "update");
            restrict(restricted, account, "update");
            move(moved, section);
            accessPass("Pass after changes of access", pages);
        } finally {
            stack.site().delete("/rest/api/content/" + section + "/restriction", Map.of());
            stack.site().delete("/rest/api/content/" + restricted + "/restriction", Map.of());
            move(moved, home);
        }
        accessPass("Pass after they were taken back", pages);
    }

    /** Reads the space from its cursor; the access of each of the pages has to change and reach the sink. */
    private void accessPass(String name, Set<String> pages) throws Exception {
        CoreOperator core = stack.core();
        Map<String, String> before = access(core.rows());
        long started = System.nanoTime();
        stack.pass(name, true, PATIENCE);
        String pass = since(started);
        Map<String, String> after = access(core.rows());
        List<String> kept = pages.stream().map(id -> "page:" + id + "/access")
                .filter(chain -> after.get(chain) == null || after.get(chain).equals(before.get(chain))).toList();
        stack.report(name + " took " + pass + "; the access of " + (pages.size() - kept.size()) + " of "
                + pages.size() + " pages changed");
        assertThat(kept).as("pages whose access stayed as it was in \"" + name + "\"").isEmpty();
        CoreOperator.eventually(Duration.ofMinutes(10), () -> assertThat(statuses(core.rows()))
                .as("rows by status").doesNotContainKeys("PENDING", "FAILED"));
        stack.report("The sink had its rows " + since(started) + " after it started");
    }

    /** The revision of each access chain that is on the site, by its id. */
    private static Map<String, String> access(List<Asset> rows) {
        return rows.stream().filter(row -> row.getRef().getKind().equals("access_chain") && !row.hasDeletedAt())
                .collect(Collectors.toMap(row -> row.getRef().getNativeId(), Asset::getRevisionId));
    }

    /** Leaves the operations on a page to one account. */
    private void restrict(String id, String account, String... operations) throws IOException, InterruptedException {
        ObjectNode body = JSON.createObjectNode();
        ArrayNode results = body.putArray("results");
        for (String operation : operations) {
            results.addObject().put("operation", operation).putObject("restrictions").putArray("user").addObject()
                    .put("type", "known").put("accountId", account);
        }
        stack.site().put("/rest/api/content/" + id + "/restriction", Map.of(), body);
    }

    private void move(String id, String parent) throws IOException, InterruptedException {
        stack.site().put("/rest/api/content/" + id + "/move/append/" + parent, Map.of(), JSON.createObjectNode());
    }

    /** Appends a paragraph to a page's body; returns the new version number. */
    private String edit(String id) throws IOException, InterruptedException {
        JsonNode page = stack.site().get("/api/v2/pages/" + id, Map.of("body-format", "storage"));
        int version = page.path("version").path("number").asInt();
        ObjectNode update = JSON.createObjectNode().put("id", id).put("status", "current")
                .put("title", page.path("title").asString());
        update.putObject("version").put("number", version + 1);
        update.putObject("body").put("representation", "storage").put("value",
                page.path("body").path("storage").path("value").asString() + "<p>edited by the scale proof at "
                        + System.currentTimeMillis() + "</p>");
        stack.site().put("/api/v2/pages/" + id, Map.of(), update);
        return String.valueOf(version + 1);
    }

    private Map<String, String> titles(String spaceId) throws IOException, InterruptedException {
        Map<String, String> titles = new HashMap<>();
        for (JsonNode page : stack.all("/api/v2/pages", Map.of("space-id", spaceId, "limit", "250"))) {
            titles.put(page.path("title").asString(), page.path("id").asString());
        }
        return titles;
    }

    /** The total size of a service's {@code /data} and of each file in it. */
    private String du(String service) {
        try {
            List<String> files = new ArrayList<>();
            long total = 0;
            for (String line : compose.exec(service, "sh", "-c", "du -sb /data/*").lines().toList()) {
                int tab = line.indexOf('\t');
                if (tab > 0) {
                    long bytes = Long.parseLong(line.substring(0, tab).strip());
                    total += bytes;
                    files.add(line.substring(line.lastIndexOf('/') + 1) + " " + mib(bytes) + " MiB");
                }
            }
            return mib(total) + " MiB (" + String.join(", ", files) + ")";
        } catch (IOException | RuntimeException e) {
            return "unknown: " + e.getMessage();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "unknown";
        }
    }

    /**
     * Reports how many lines of each container's log are warnings, what the first ones say, and the requests the
     * connector counted for each sweep.
     */
    private void warnings() throws IOException, InterruptedException {
        for (String service : List.of("core", "sinks", "connector")) {
            List<String> log = compose.logs(service);
            log.stream().filter(line -> line.contains(" requests, ")).forEach(stack::report);
            List<String> lines = log.stream()
                    .filter(line -> line.contains("WARN") || line.contains("SEVERE") || line.contains("Exception"))
                    .toList();
            stack.report("Warnings of " + service + ": " + lines.size());
            lines.stream().distinct().limit(8).forEach(line -> stack.report("  "
                    + line.substring(0, Math.min(300, line.length()))));
        }
    }

    private static Map<String, String> rows(List<Asset> rows, Set<String> pageIds) {
        Map<String, String> revisions = new HashMap<>();
        rows.stream().filter(row -> row.getRef().getKind().equals("page") && pageIds.contains(row.getRef()
                .getNativeId())).forEach(row -> revisions.put(row.getRef().getNativeId(), row.getRevisionId()));
        return revisions;
    }

    private static Map<String, Integer> statuses(List<Asset> rows) {
        Map<String, Integer> statuses = new TreeMap<>();
        rows.forEach(row -> statuses.merge(row.getStatus().name().replace("ASSET_STATUS_", ""), 1, Integer::sum));
        return statuses;
    }

    private static Set<String> ids(List<Asset> rows, String kind) {
        return rows.stream().filter(row -> row.getRef().getKind().equals(kind) && !row.hasDeletedAt())
                .map(row -> row.getRef().getNativeId()).collect(Collectors.toSet());
    }

    /** At most about 20 entries of a long list, evenly spread, with the last one. */
    private static String thin(List<String> entries) {
        int step = Math.max(1, entries.size() / 20);
        List<String> kept = new ArrayList<>();
        for (int i = 0; i < entries.size(); i += step) {
            kept.add(entries.get(i));
        }
        if (!kept.getLast().equals(entries.getLast())) {
            kept.add(entries.getLast());
        }
        return String.join("; ", kept);
    }

    private static String seconds(Duration duration) {
        return String.format("%.1f s", duration.toMillis() / 1000.0);
    }

    private static String since(long started) {
        return seconds(Duration.ofNanos(System.nanoTime() - started));
    }

    private static String rate(long count, Duration duration) {
        return String.format("%.1f", count * 1000.0 / Math.max(1, duration.toMillis()));
    }

    private static String mib(long bytes) {
        return String.format("%.1f", bytes / 1048576.0);
    }

    private static int setting(String variable, int unset) {
        String value = System.getenv(variable);
        return value == null || value.isBlank() ? unset : Integer.parseInt(value.strip());
    }

    /** Samples what each container uses while the proof runs and reports the peaks. */
    private final class Sampler implements AutoCloseable {

        private final Map<String, double[]> peaks = new TreeMap<>();
        private final Map<String, double[]> sums = new TreeMap<>();
        private Thread thread;
        private int samples;

        void start() {
            thread = Thread.ofPlatform().daemon().name("scale-sampler").start(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        sample();
                        TimeUnit.MILLISECONDS.sleep(SAMPLE.toMillis());
                    } catch (InterruptedException e) {
                        return;
                    } catch (IOException | RuntimeException e) {
                        // A sample that fails is left out.
                    }
                }
            });
        }

        private void sample() throws IOException, InterruptedException {
            List<String> lines = compose.stats();
            synchronized (this) {
                samples++;
                for (String line : lines) {
                    String[] fields = line.split("\t");
                    if (fields.length < 3) {
                        continue;
                    }
                    String service = service(fields[0]);
                    double cpu = Double.parseDouble(fields[1].replace("%", "").strip());
                    double memory = bytes(fields[2].split("/")[0].strip());
                    double[] peak = peaks.computeIfAbsent(service, key -> new double[2]);
                    peak[0] = Math.max(peak[0], cpu);
                    peak[1] = Math.max(peak[1], memory);
                    double[] sum = sums.computeIfAbsent(service, key -> new double[2]);
                    sum[0] += cpu;
                    sum[1]++;
                }
            }
        }

        synchronized void report() {
            peaks.forEach((service, peak) -> stack.report(String.format(
                    "Container %s: peak CPU %.0f%%, mean CPU %.0f%%, peak memory %.0f MiB (%d samples)", service,
                    peak[0], sums.get(service)[0] / sums.get(service)[1], peak[1] / 1048576.0,
                    (long) sums.get(service)[1])));
            if (peaks.isEmpty()) {
                stack.report("No container sample was taken (" + samples + " tries)");
            }
        }

        @Override
        public void close() {
            if (thread != null) {
                thread.interrupt();
            }
        }

        /** The service of a container name such as {@code live-core-123-core-1}. */
        private static String service(String container) {
            String project = System.getenv().getOrDefault("COMPOSE_PROJECT_NAME", "");
            String name = container.startsWith(project + "-") ? container.substring(project.length() + 1)
                    : container;
            int last = name.lastIndexOf('-');
            return last > 0 ? name.substring(0, last) : name;
        }

        /** Bytes of a size such as {@code 512.3MiB} or {@code 1.2GiB}. */
        private static double bytes(String size) {
            int unit = 0;
            while (unit < size.length() && (Character.isDigit(size.charAt(unit)) || size.charAt(unit) == '.')) {
                unit++;
            }
            double value = Double.parseDouble(size.substring(0, unit));
            return value * switch (size.substring(unit)) {
                case "KiB", "kB" -> 1024.0;
                case "MiB", "MB" -> 1048576.0;
                case "GiB", "GB" -> 1073741824.0;
                default -> 1.0;
            };
        }
    }
}
