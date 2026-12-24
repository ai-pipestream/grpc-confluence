package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SpaceSweep;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchRunResponse;

import ai.pipestream.server.SweepCursors;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A full pass over the live test space through a running stack of containers that breaks twice inside the
 * space. First the core is killed, and its run goes on when it is back; then the connector, which fails the
 * run, and a new one goes on. Each time the space is read on from the page of the listing it had reached, and
 * no row of a page read before the breaks is deleted. All the while a hook on every page is frozen, and holds
 * back no cursor, no run and no delivery. Read-only against the site.
 * Run with {@code scripts/live-core.sh --sweep}.
 */
class ConfluenceLiveCoreSweepIT {

    private static final Duration PATIENCE = Duration.ofMinutes(60);
    /** How long the pass that goes on may take: it reads nearly the whole space. */
    private static final Duration PASS_PATIENCE = Duration.ofMinutes(120);
    /** Longer than the test lasts, so that no call of the frozen hook ends by itself. */
    private static final Duration HOOK_TIMEOUT = Duration.ofHours(4);
    /** The sink that is frozen; it serves no hooks, so once it goes on it refuses every call. */
    private static final String FROZEN = "stuck-sink";
    private static final String HOOK = "live-sweep";
    /** How many pages of its listing the space has at least. */
    private static final int LISTED_PAGES = 40;
    private static final int LARGEST_PAGE = 100;
    /** How many pages the connector walks at a time by default. */
    private static final int WALKED_AT_ONCE = ConfluenceLimits.DEFAULTS.crawlWorkers();
    private static final Duration BETWEEN_LOOKS = Duration.ofMillis(200);

    private final ComposeStack compose = new ComposeStack();
    private LiveCoreStack stack;
    private CoreOperator core;

    @Test
    void aPassThatBreaksInsideASpaceGoesOnWhereItWasAndAFrozenHookHoldsNothingBack() throws Exception {
        stack = LiveCoreStack.open();
        assumeTrue(stack != null, "no live Confluence credentials or no running stack in the environment; skipping");
        try (LiveCoreStack open = stack) {
            core = open.core();
            List<String> pages = pages();
            int pageSize = Math.clamp(pages.size() / LISTED_PAGES, 1, LARGEST_PAGE);
            open.connect(pageSize);
            core.registerHook(HOOK, FROZEN + ":9099", HOOK_TIMEOUT, "page");
            compose.pause(FROZEN);
            open.report("The space lists " + pages.size() + " pages, " + pageSize + " at a time");

            Break broken = breaksTwice(pages);
            goesOnToTheEnd(broken, core.rows(), pages, 2 * pageSize + WALKED_AT_ONCE);
            compose.unpause(FROZEN);
            theHookEndsOnEveryPage();
        }
    }

    /**
     * Runs a pass whose core is killed inside the space, and then its connector.
     *
     * @return where the sweep goes on and what the run sent before it failed
     */
    private Break breaksTwice(List<String> pages) throws Exception {
        String runId = core.start(false);
        ScopeCursor first = reaches(runId, "");
        long logged = core.run(runId).getLastSequence();
        compose.restart("core");
        compose.ready("core");
        ScopeCursor second = reaches(runId, sweep(first).getPages().getCursor());
        assertThat(sweep(second).getStartedAt()).as("the sweep began once").isEqualTo(sweep(first).getStartedAt());
        stack.report("The core was killed inside the space; when it was back its run went on to a later page of the"
                + " listing");

        compose.restart("connector");
        CoreOperator.eventually(PATIENCE, () -> assertThat(core.run(runId).getState())
                .isEqualTo(RunState.RUN_STATE_FAILED));
        compose.ready("connector");
        CoreOperator.eventually(PATIENCE, () -> assertThat(core.probe()).as("the core reaches it again").isTrue());
        List<WatchRunResponse> log = core.log(runId, PATIENCE);
        long again = pagesSent(log.stream().filter(entry -> entry.getSequence() > logged).toList()).size();
        assertThat(again).as("pages the run sent after the core was back").isPositive().isLessThan(pages.size());
        ScopeCursor stored = progress().orElseThrow();
        assertThat(sweep(stored).getStartedAt()).isEqualTo(sweep(first).getStartedAt());
        assertThat(stored.getCursor()).as("no pass has finished the space").isEmpty();
        stack.report("The connector was killed inside the space; the run failed (" + core.failure(runId)
                + ") after " + again + " more pages, and where the sweep goes on is stored");
        return new Break(stored, Set.copyOf(pagesSent(log)));
    }

    /** Waits until the sweep of the space goes on from another page of the listing than an earlier one. */
    private ScopeCursor reaches(String runId, String earlier) throws Exception {
        while (true) {
            Optional<ScopeCursor> entry = progress().filter(stored -> !sweep(stored).getPages().getCursor().isEmpty()
                    && !sweep(stored).getPages().getCursor().equals(earlier));
            if (entry.isPresent()) {
                return entry.get();
            }
            assertThat(core.run(runId).getState()).as("the pass still reads the listing: %s", core.failure(runId))
                    .isEqualTo(RunState.RUN_STATE_RUNNING);
            Thread.sleep(BETWEEN_LOOKS);
        }
    }

    /**
     * Runs the pass that goes on.
     *
     * @param again the most pages it may send that were sent before the break
     */
    private void goesOnToTheEnd(Break broken, List<Asset> before, List<String> pages, int again)
            throws Exception {
        List<WatchRunResponse> run = stack.pass("The pass that goes on", true, PASS_PATIENCE);
        int sent = pagesSent(run).size();
        ScopeCompleted marker = run.stream().map(entry -> entry.getConnector().getScopeCompleted())
                .filter(ScopeCompleted::hasScope).findFirst().orElseThrow();
        assertThat(marker.getStartedAt()).as("the sweep counts from when it began")
                .isEqualTo(sweep(broken.stored()).getStartedAt());
        assertThat(marker.getEnumeratedKindsList()).contains("page", "comment", "attachment");
        assertThat(sent).as("pages the last pass sent, after %s of %s were sent", broken.sent().size(), pages.size())
                .isPositive().isLessThanOrEqualTo(pages.size() - broken.sent().size() + again);

        List<Asset> after = core.rows();
        assertThat(after).filteredOn(Asset::hasDeletedAt).as("rows deleted").isEmpty();
        assertThat(after).extracting(row -> row.getRef().getKind() + " " + row.getRef().getNativeId())
                .containsAll(before.stream().map(row -> row.getRef().getKind() + " " + row.getRef().getNativeId())
                        .toList())
                .containsAll(pages.stream().map(id -> "page " + id).toList());
        assertThat(core.checkpoint()).allSatisfy(entry -> assertThat(entry.getSweepCursor()).isEmpty())
                .anySatisfy(entry -> assertThat(entry.getCursor()).isNotEmpty());
        assertThat(after).allSatisfy(row -> assertThat(row.getHookRunsList()).as("the hook is still frozen")
                .isEmpty());
        stack.report("After " + broken.sent().size() + " pages were sent the last pass sent " + sent + " of the "
                + pages.size() + " pages, completed the space and deleted none of the " + after.size()
                + " rows, while the hook answered nothing");

        CoreOperator.eventually(PATIENCE, () -> assertThat(core.rows()).allSatisfy(row ->
                assertThat(CoreOperator.delivered(row, "okf-bundle")).as("delivery of a %s", row.getRef().getKind())
                        .isTrue()));
        assertThat(core.rows()).allSatisfy(row -> assertThat(row.getHookRunsList()).isEmpty());
        stack.report("The sink took every row, with the hook still frozen");
    }

    /** The hook goes on and refuses every call, which is recorded on the row and nowhere else. */
    private void theHookEndsOnEveryPage() throws Exception {
        CoreOperator.eventually(PATIENCE, () -> assertThat(core.rows())
                .filteredOn(row -> row.getRef().getKind().equals("page")).isNotEmpty().allSatisfy(row ->
                        assertThat(row.getHookRunsList()).singleElement().satisfies(run -> {
                            assertThat(run.getHookId()).isEqualTo(HOOK);
                            assertThat(run.getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
                        })));
        assertThat(core.rows()).filteredOn(row -> !row.getRef().getKind().equals("page"))
                .allSatisfy(row -> assertThat(row.getHookRunsList()).isEmpty());
        assertThat(core.rows()).noneMatch(Asset::hasDeletedAt);
        stack.report("The hook went on and refused each page; the failure is on the row of every page");
    }

    /** The checkpoint's entry of the space when its sweep has not ended. */
    private Optional<ScopeCursor> progress() {
        return core.checkpoint().stream().filter(entry -> !entry.getSweepCursor().isEmpty()).findFirst();
    }

    /** Where the sweep of an entry goes on. */
    private static SpaceSweep sweep(ScopeCursor entry) {
        return SpaceCursors.decodeSweep(SweepCursors.own(List.of(entry)).getFirst().getSweepCursor());
    }

    /** The ids of the pages a run sent, in the order it sent them. */
    private static List<String> pagesSent(List<WatchRunResponse> log) {
        return log.stream().map(entry -> entry.getConnector().getChange().getEntity().getRef())
                .filter(ref -> ref.getKind().equals("page")).map(EntityRef::getNativeId).toList();
    }

    private List<String> pages() throws Exception {
        return stack.all("/api/v2/pages", Map.of("space-id", stack.space().getId(), "limit", "250")).stream()
                .map((JsonNode page) -> page.path("id").asString("")).toList();
    }

    /**
     * A run that failed inside the space.
     *
     * @param stored the space's entry of the checkpoint
     * @param sent the ids of the pages the run sent
     */
    private record Break(ScopeCursor stored, Set<String> sent) {
    }
}
