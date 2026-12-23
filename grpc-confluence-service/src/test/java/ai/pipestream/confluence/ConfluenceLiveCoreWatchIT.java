package ai.pipestream.confluence;

import ai.pipestream.integration.sinks.v1.OkfArchives;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.PassRecorded;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A watch run of the live test space through a running stack of containers. The connector is killed in the
 * run's first pass, which then goes on from the space it had finished; a page that is deleted on the site is
 * found by the next full sweep and by no pass before it; and the OKF sink updates a bundle's tree at once while
 * its archives wait for their interval. The test writes one page and removes it for good. Run with
 * {@code scripts/live-core.sh --watch}, which slows the connector down enough to be killed in time.
 */
class ConfluenceLiveCoreWatchIT {

    private static final Duration PATIENCE = Duration.ofMinutes(10);
    private static final Duration POLL = Duration.ofSeconds(15);
    /** Longer than the first pass takes with its break. */
    private static final Duration FULL_PASS = Duration.ofMinutes(4);
    /** Longer than two passes take, with the waits before them. */
    private static final Duration TWO_PASSES = Duration.ofSeconds(120);
    /** Longer than a change takes to reach a bundle's tree. */
    private static final Duration ARCHIVE_INTERVAL = Duration.ofSeconds(100);
    private static final String ZIP = "bundle.zip";
    private static final String WARC = "bundle.warc.gz";
    /** The bindings of the OKF sink, and the directory each writes to. */
    private static final String OKF = "okf-bundle";
    private static final String BUNDLES = "bundles";
    private static final String OKF_INTERVAL = "okf-interval";
    private static final String BUNDLES_INTERVAL = "bundles/interval";
    private static final String OKF_NONE = "okf-none";
    private static final String BUNDLES_NONE = "bundles/none";

    private final ComposeStack compose = new ComposeStack();
    private LiveCoreStack stack;
    private CoreOperator core;
    private LivePages pages;
    private WatchedRun run;
    private EntityRef page;

    @BeforeEach
    void openStack() throws Exception {
        stack = LiveCoreStack.open();
        assumeTrue(stack != null, "no live Confluence credentials or no running stack in the environment; skipping");
        core = stack.core();
        pages = new LivePages(stack);
    }

    /** Removes what the test wrote, however it ended. */
    @AfterEach
    void removeWhatWasWritten() throws Exception {
        if (stack == null) {
            return;
        }
        try {
            if (pages != null) {
                pages.removeAll();
            }
        } finally {
            stack.close();
        }
    }

    @Test
    void aWatchRunGoesOnWhereItBrokeAndArchivesWaitForTheirInterval() throws Exception {
        stack.connect();
        core.bind(CoreOperator.okf(OKF_INTERVAL, "/" + BUNDLES_INTERVAL, OkfArchives.OKF_ARCHIVES_ZIP_AND_WARC,
                ARCHIVE_INTERVAL));
        core.bind(CoreOperator.okf(OKF_NONE, "/" + BUNDLES_NONE, OkfArchives.OKF_ARCHIVES_NONE, ARCHIVE_INTERVAL));
        page = pages.create("watched page", "<p>first</p>");
        run = core.watch(POLL, FULL_PASS);

        aBrokenFullPassGoesOnFromTheSpaceItFinished();
        theTreeIsUpdatedAtOnceAndTheArchivesAfterTheirInterval();
        onlyAFullSweepFindsWhatTheSiteDeleted();
        assertThat(core.cancel(run.runId()).getState()).as("the run").isEqualTo(RunState.RUN_STATE_CANCELLED);
    }

    /**
     * The space's cursor and the time of its full sweep are stored at its marker, before the pass ends. The
     * stream opened after the break reads the space from that cursor, sweeps in full only what belongs to no
     * space, and both count from one time.
     */
    private void aBrokenFullPassGoesOnFromTheSpaceItFinished() throws Exception {
        CoreOperator.eventually(PATIENCE, () -> assertThat(entry(pages.space())).as("the space's entry").isPresent());
        List<ScopeCursor> stored = core.checkpoint();
        compose.restart("connector");
        assertThat(core.run(run.runId()).getPasses()).as("passes recorded when the connector was killed").isZero();
        assertThat(stored).as("the checkpoint before the first pass ended").singleElement().satisfies(entry -> {
            assertThat(entry.getScope()).isEqualTo(pages.space());
            assertThat(entry.getCursor()).isNotEmpty();
            assertThat(entry.hasFullSweepAt()).isTrue();
        });
        Timestamp sweep = stored.getFirst().getFullSweepAt();

        PassRecorded pass = run.pass(1, PATIENCE);
        List<ScopeCompleted> markers = run.markers(1);
        assertThat(markers).as("markers of the first pass, over two streams").hasSize(3);
        ScopeCompleted swept = markers.get(0);
        ScopeCompleted resumed = markers.get(1);
        ScopeCompleted connection = markers.get(2);
        assertThat(swept.getScope()).isEqualTo(pages.space());
        assertThat(swept.getFullSweepAt()).isEqualTo(sweep);
        assertThat(swept.getEnumeratedKindsList()).contains("page");
        assertThat(resumed.getScope()).isEqualTo(pages.space());
        assertThat(resumed.hasFullSweepAt()).as("the space was swept in full again").isFalse();
        assertThat(resumed.getEnumeratedKindsList()).as("kinds listed in full again").isEmpty();
        assertThat(count(resumed, "page")).as("pages read again").isLessThan(count(swept, "page"));
        assertThat(connection.hasScope()).isFalse();
        assertThat(connection.getFullSweepAt()).as("the time of the connection's sweep").isEqualTo(sweep);
        assertThat(pass.getReconciled()).as("rows the pass deleted").isZero();
        assertThat(core.checkpoint()).as("the checkpoint after the first pass").hasSize(2)
                .allSatisfy(entry -> assertThat(entry.getFullSweepAt()).isEqualTo(sweep));
        stack.report("The connector was killed after the space's marker, with no pass recorded and the space's cursor "
                + "and sweep time stored; the stream opened again read the space from its cursor (pages sent: "
                + count(swept, "page") + ", then " + count(resumed, "page") + ") and swept the rest in full; both "
                + "scopes hold the time of the first sweep. The pass was recorded "
                + age(sweep).toSeconds() + " s after that time");
    }

    /** A change is in the tree while the archives stay as they were until their interval ends. */
    private void theTreeIsUpdatedAtOnceAndTheArchivesAfterTheirInterval() throws Exception {
        // An archive write that leaves nothing behind starts the interval the next change falls into.
        String second = pages.retitle(page, "watched page, second version");
        CoreOperator.eventually(PATIENCE, () -> assertThat(zipped(BUNDLES_INTERVAL)).contains(second));
        Path zip = stack.bundle(BUNDLES_INTERVAL).resolve(ZIP);
        Path warc = stack.bundle(BUNDLES_INTERVAL).resolve(WARC);
        Instant written = modified(zip);
        byte[] before = Files.readAllBytes(zip);

        String third = pages.retitle(page, "watched page, third version");
        CoreOperator.eventually(PATIENCE, () -> assertThat(concept(BUNDLES_INTERVAL)).contains(third));
        assertThat(Files.readAllBytes(zip)).as("the zip while its interval lasts").isEqualTo(before);
        Duration tree = Duration.between(written, Instant.now());
        assertThat(tree).as("the time the change took to the tree").isLessThan(ARCHIVE_INTERVAL);
        CoreOperator.eventually(PATIENCE, () -> assertThat(zipped(BUNDLES)).contains(third));
        assertThat(zipped(BUNDLES_INTERVAL)).as("the zip that waits").doesNotContain(third);

        CoreOperator.eventually(PATIENCE, () -> assertThat(zipped(BUNDLES_INTERVAL)).contains(third));
        Duration between = Duration.between(written, modified(zip));
        // The interval counts from the end of a write, which is after the zip is in place.
        assertThat(between).as("the time between two writes of the zip").isGreaterThanOrEqualTo(ARCHIVE_INTERVAL);
        assertThat(warc).exists();

        assertThat(concept(BUNDLES_NONE)).contains(third);
        assertThat(archives(BUNDLES_NONE)).as("archives of a binding that writes none").isEmpty();
        stack.report("With an interval of " + ARCHIVE_INTERVAL.toSeconds() + " s a change was in the tree "
                + tree.toSeconds() + " s after the last archive write while the zip was unchanged, and in the zip "
                + between.toSeconds() + " s after it; a bundle without an interval had it in its zip at once, and "
                + "one with no archives has none");
    }

    /**
     * A page deleted on the site stays through the passes within the interval and is deleted by the full sweep
     * after it. Its delete is the next delivery, with which an archive that was switched off goes too.
     */
    private void onlyAFullSweepFindsWhatTheSiteDeleted() throws Exception {
        Timestamp last = entry(pages.space()).orElseThrow().getFullSweepAt();
        if (age(last).plus(TWO_PASSES).compareTo(FULL_PASS) > 0) {
            CoreOperator.eventually(PATIENCE, () -> assertThat(core.checkpoint()).hasSize(2)
                    .noneMatch(entry -> entry.getFullSweepAt().equals(last)));
        }
        Timestamp sweep = entry(pages.space()).orElseThrow().getFullSweepAt();
        core.bind(CoreOperator.okf(OKF_INTERVAL, "/" + BUNDLES_INTERVAL, OkfArchives.OKF_ARCHIVES_WARC,
                ARCHIVE_INTERVAL));
        pages.remove();
        int recorded = run.passes().size();

        // The first of them may have read the space before the page was deleted.
        for (int number = recorded + 1; number <= recorded + 2; number++) {
            PassRecorded pass = run.pass(number, PATIENCE);
            assertThat(run.markers(number)).as("markers of pass %s", number).hasSize(2)
                    .noneMatch(ScopeCompleted::hasFullSweepAt);
            assertThat(pass.getReconciled()).as("rows pass %s deleted", number).isZero();
        }
        assertThat(core.row(page).orElseThrow().hasDeletedAt()).as("the row of the page is deleted").isFalse();
        assertThat(archives(BUNDLES_INTERVAL)).as("archives before the next delivery").containsExactly(WARC, ZIP);

        CoreOperator.eventually(PATIENCE, () -> assertThat(core.row(page).orElseThrow().getStatus())
                .isEqualTo(AssetStatus.ASSET_STATUS_DELETED));
        int number = recorded + 3;
        while (run.pass(number, PATIENCE).getReconciled() == 0) {
            assertThat(run.markers(number)).as("markers of pass %s", number).noneMatch(ScopeCompleted::hasFullSweepAt);
            number++;
        }
        Timestamp next = run.markers(number).getFirst().getFullSweepAt();
        assertThat(run.markers(number)).as("markers of the full sweep").hasSize(2)
                .allSatisfy(marker -> assertThat(marker.getFullSweepAt()).isEqualTo(next));
        Duration between = Duration.between(ProtoTime.instant(sweep), ProtoTime.instant(next));
        assertThat(between).as("the time between two full sweeps").isGreaterThanOrEqualTo(FULL_PASS);
        stack.report("Passes " + (recorded + 1) + " to " + (number - 1) + " deleted nothing and left the row of the page "
                + "that was gone; pass " + number + " swept in full " + between.toSeconds()
                + " s after the sweep before it and deleted " + run.pass(number, PATIENCE).getReconciled() + " rows");

        CoreOperator.eventually(PATIENCE, () -> {
            for (String bundle : List.of(BUNDLES, BUNDLES_INTERVAL, BUNDLES_NONE)) {
                assertThat(concept(bundle)).as("the page in %s", bundle).contains("status: deprecated");
            }
            assertThat(archives(BUNDLES_INTERVAL)).as("archives once the zip is switched off").containsExactly(WARC);
        });
        assertThat(archives(BUNDLES)).as("archives of the bundle with the defaults").containsExactly(WARC, ZIP);
        assertThat(archives(BUNDLES_NONE)).as("archives of a binding that writes none").isEmpty();
        stack.report("The three bundles mark the page deprecated, and the zip that was switched off is deleted");
    }

    private Optional<ScopeCursor> entry(EntityRef scope) {
        return core.checkpoint().stream().filter(entry -> entry.getScope().equals(scope)).findFirst();
    }

    private static long count(ScopeCompleted marker, String kind) {
        return marker.getEntityCountsOrDefault(kind, 0);
    }

    private static Duration age(Timestamp time) {
        return Duration.between(ProtoTime.instant(time), Instant.now());
    }

    private static Instant modified(Path file) throws IOException {
        return Files.getLastModifiedTime(file).toInstant();
    }

    /** The page's concept in a bundle's tree. */
    private String concept(String bundle) throws IOException {
        return Files.readString(stack.concept(bundle, page));
    }

    /** The page's concept in a bundle's zip; empty when it is not in it. */
    private String zipped(String bundle) throws IOException {
        try (ZipFile zip = new ZipFile(stack.bundle(bundle).resolve(ZIP).toFile())) {
            String name = "pages/" + page.getNativeId() + ".md";
            ZipEntry entry = zip.stream().filter(candidate -> candidate.getName().endsWith(name)).findFirst()
                    .orElse(null);
            return entry == null ? "" : new String(zip.getInputStream(entry).readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /** The names of the archives beside a bundle's tree, in order. */
    private List<String> archives(String bundle) throws IOException {
        String[] files = stack.bundle(bundle).toFile().list((directory, name) -> name.startsWith("bundle."));
        if (files == null) {
            throw new IOException("the bundle " + bundle + " cannot be listed");
        }
        return Arrays.stream(files).sorted().toList();
    }
}
