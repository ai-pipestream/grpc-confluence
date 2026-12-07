package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Deletes by absence at the inventory: what two checks in a row no longer
 * list becomes due, what a read confirms or disproves, what waits, the order
 * of reads, and the repair of listed items the inventory does not know.
 */
class ContentInventoryTest {

    private static final ContentInventory.Settings SETTINGS = ContentInventory.Settings.DEFAULTS;

    private static Space space(String id) {
        return Space.newBuilder().setId(id).setKey("K" + id).build();
    }

    /** What one pass of space 1 lists. */
    private static final class Listing {
        final List<String> spaces = new ArrayList<>(List.of("1"));
        final List<String> pages = new ArrayList<>();
        final List<String> tree = new ArrayList<>();
        final Map<String, List<List<String>>> children = new HashMap<>();
        boolean treeMissing;

        Listing pages(String... ids) {
            pages.addAll(List.of(ids));
            return this;
        }

        Listing tree(String... ids) {
            tree.addAll(List.of(ids));
            return this;
        }

        /** The footer comments, inline comments and attachments of a page, all in full. */
        Listing children(String page, List<String> footer, List<String> inline,
                List<String> attachments) {
            children.put(page, List.of(footer, inline, attachments));
            return this;
        }
    }

    private static ContentInventory.Pass pass(ContentInventory inventory, Listing listing) {
        ContentInventory.Pass pass = inventory.begin();
        pass.spaces(listing.spaces.stream().map(ContentInventoryTest::space).toList());
        listing.pages.forEach(id -> pass.listed(id, false, "1", false));
        listing.tree.forEach(id -> pass.treeItem(id, ContentInventory.Kind.WHITEBOARD, "1"));
        listing.children.forEach((page, lists) -> pass.children(page, lists.get(0), lists.get(1),
                lists.get(2), true, true));
        if (listing.treeMissing) {
            pass.treeIncomplete();
        }
        pass.finish();
        return pass;
    }

    /**
     * Runs one pass of {@code listing} where every read confirms the delete
     * (a candidate due only through its container goes with it) and every
     * repair is done; the plan.
     */
    private static ContentInventory.Plan run(ContentInventory inventory, Listing listing) {
        ContentInventory.Plan plan = inventory.plan(pass(inventory, listing));
        List<ContentInventory.Candidate> deleted = new ArrayList<>();
        Set<String> gone = new HashSet<>();
        Set<String> read = new HashSet<>();
        for (ContentInventory.Candidate item : plan.candidates()) {
            if (!item.followsOnly() || gone.contains(item.container())) {
                deleted.add(item);
                gone.add(item.id());
                read.add(item.id());
            }
        }
        Set<String> repaired = new HashSet<>();
        plan.repairs().forEach(repair -> repaired.add(repair.id()));
        inventory.apply(plan, new ContentInventory.Outcome(deleted, Set.of(), List.of(), repaired,
                read));
        return plan;
    }

    private static List<String> due(ContentInventory.Plan plan) {
        return plan.candidates().stream().map(ContentInventory.Candidate::id).toList();
    }

    /**
     * Pages 200 and 201, whiteboard w1; on page 200 footer c1 and c2, inline
     * i1, attachment a1; page 201's comments and attachments listed, none.
     */
    private static Listing full() {
        return new Listing().pages("200", "201").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of("a1"))
                .children("201", List.of(), List.of(), List.of());
    }

    @Test
    void anItemIsDueOnlyWhenTwoChecksInARowDoNotListIt() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        assertThat(due(run(inventory, full()))).isEmpty();
        Listing without = new Listing().pages("200")
                .children("200", List.of("c1"), List.of(), List.of());

        assertThat(due(run(inventory, without))).as("one absence only makes suspects").isEmpty();
        assertThat(inventory.suspects("201")).isTrue();
        assertThat(inventory.suspects("w1")).isTrue();

        ContentInventory.Plan third = run(inventory, without);
        assertThat(due(third)).containsExactlyInAnyOrder("201", "w1", "a1", "c2", "i1");
        assertThat(third.candidates()).filteredOn(c -> c.id().equals("201")).singleElement()
                .satisfies(c -> assertThat(c.identity().getPage().getSpaceId()).isEqualTo("1"));
        assertThat(third.candidates()).filteredOn(c -> c.id().equals("i1")).singleElement()
                .satisfies(c -> assertThat(c.identity().getComment().getKind())
                        .isEqualTo(CommentKind.COMMENT_KIND_INLINE));
        assertThat(inventory.knows("201")).isFalse();
        assertThat(due(run(inventory, without))).isEmpty();
    }

    @Test
    void anItemListedAgainAfterOneMissIsKept() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        run(inventory, new Listing().pages("200").children("200", List.of("c1", "c2"),
                List.of("i1"), List.of("a1")));

        // A transient miss, a page moved between spaces mid-pass, a tree item moved mid-walk.
        assertThat(due(run(inventory, full()))).isEmpty();
        assertThat(inventory.suspects("201")).isFalse();
    }

    @Test
    void dueItemsAreOrderedByTheirLastReadSoNoneWaitsForever() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        Listing both = new Listing().pages("200", "201", "202");
        run(inventory, both);
        Listing without = new Listing().pages("200");
        run(inventory, without);
        ContentInventory.Plan first = inventory.plan(pass(inventory, without));
        assertThat(due(first)).containsExactly("201", "202");

        // 201 is read and its read fails; 202 is not reached.
        inventory.apply(first, new ContentInventory.Outcome(List.of(), Set.of(),
                first.candidates(), Set.of(), Set.of("201")));
        assertThat(inventory.lastHeld()).isEqualTo(2);

        ContentInventory.Plan second = inventory.plan(pass(inventory, without));
        assertThat(due(second)).as("never read first").containsExactly("202", "201");
    }

    @Test
    void aReadThatShowsTheItemExistsClearsItAndAHeldItemStaysASuspect() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        Listing without = new Listing().pages("200").children("200", List.of("c1", "c2"),
                List.of("i1"), List.of("a1"));
        run(inventory, without);
        ContentInventory.Plan plan = inventory.plan(pass(inventory, without));
        assertThat(due(plan)).containsExactly("201", "w1");

        inventory.apply(plan, new ContentInventory.Outcome(List.of(), Set.of("201"),
                List.of(plan.candidates().get(1)), Set.of(), Set.of("201", "w1")));

        assertThat(inventory.knows("201")).isTrue();
        assertThat(inventory.suspects("201")).as("it exists").isFalse();
        assertThat(inventory.suspects("w1")).as("held").isTrue();
        assertThat(inventory.lastHeld()).isEqualTo(1);
        assertThat(due(inventory.plan(pass(inventory, without)))).contains("w1");
    }

    @Test
    void anUpsertOfASuspectClearsIt() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        run(inventory, new Listing().pages("200").tree("w1"));
        assertThat(inventory.suspects("201")).isTrue();

        inventory.sent(upsert(ConfluenceEntity.newBuilder().setEntityId("201")
                .setPage(Page.newBuilder().setId("201").setSpaceId("1"))));

        assertThat(inventory.suspects("201")).isFalse();
        assertThat(due(run(inventory, new Listing().pages("200").tree("w1")))).isEmpty();
    }

    @Test
    void aListedItemTheInventoryDoesNotKnowIsRepairedFromTheSecondPassOn() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        assertThat(run(inventory, full()).repairs()).as("the first pass learns").isEmpty();
        Listing without = new Listing().pages("200").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of("a1"));
        run(inventory, without);
        assertThat(due(run(inventory, without))).containsExactly("201");

        ContentInventory.Plan back = run(inventory, full());

        assertThat(back.repairs()).containsExactly(
                new ContentInventory.Repair("201", ContentInventory.Kind.PAGE));
        assertThat(inventory.knows("201")).isTrue();
        assertThat(run(inventory, full()).repairs()).isEmpty();
    }

    @Test
    void aRepairNotDoneStaysUnknownAndIsPlannedAgain() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, new Listing().pages("200"));
        ContentInventory.Plan plan = inventory.plan(pass(inventory, new Listing().pages("200",
                "300", "301")));
        assertThat(plan.repairs()).extracting(ContentInventory.Repair::id)
                .containsExactly("300", "301");

        // 300 is read and fails; 301 is past the budget.
        inventory.apply(plan, new ContentInventory.Outcome(List.of(), Set.of(), List.of(),
                Set.of(), Set.of("300")));

        assertThat(inventory.knows("300")).isFalse();
        assertThat(inventory.knows("301")).isFalse();
        assertThat(inventory.pendingRepairs()).isEqualTo(2);
        assertThat(inventory.plan(pass(inventory, new Listing().pages("200", "300", "301")))
                .repairs()).as("never read first").extracting(ContentInventory.Repair::id)
                .containsExactly("301", "300");
    }

    @Test
    void anAttachmentMovedToAPageListedBeforeIsRepairedThere() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        // a1 moved from 200 to 201 and was deleted with a read 200 never made.
        inventory.sent(delete(ConfluenceEntity.newBuilder().setEntityId("a1")
                .setAttachment(Attachment.newBuilder().setId("a1"))));

        ContentInventory.Plan listed = run(inventory, new Listing().pages("200", "201").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of())
                .children("201", List.of(), List.of(), List.of("a1")));

        assertThat(listed.repairs()).containsExactly(
                new ContentInventory.Repair("a1", ContentInventory.Kind.ATTACHMENT));
    }

    @Test
    void theFirstListingOfAPageLearnsItsChildrenWithoutReadingThem() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, new Listing().pages("200"));

        ContentInventory.Plan plan = run(inventory, new Listing().pages("200")
                .children("200", List.of("c1"), List.of("i1"), List.of("a1")));

        assertThat(plan.repairs()).isEmpty();
        assertThat(inventory.knows("c1")).isTrue();
    }

    @Test
    void aSentDeleteIsRepairedWithTheKindTheListingShows() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        inventory.sent(delete(ConfluenceEntity.newBuilder().setEntityId("201")
                .setPage(Page.newBuilder().setId("201"))));
        // A delete of a comment that names no kind.
        inventory.sent(delete(ConfluenceEntity.newBuilder().setEntityId("i1")
                .setComment(Comment.newBuilder().setId("i1"))));

        assertThat(run(inventory, full()).repairs()).containsExactly(
                new ContentInventory.Repair("201", ContentInventory.Kind.PAGE),
                new ContentInventory.Repair("i1", ContentInventory.Kind.INLINE_COMMENT));
    }

    @Test
    void aSpaceDueForTwoPassesTakesItsContentWithIt() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        Listing both = full();
        both.spaces.add("2");
        both.pages("300").children("300", List.of("c9"), List.of(), List.of());
        run(inventory, both);
        run(inventory, full());

        ContentInventory.Plan plan = run(inventory, full());

        assertThat(due(plan)).containsExactly("2", "300", "c9");
        assertThat(plan.candidates().get(0).identity().getSpace().getKey()).isEqualTo("K2");
        assertThat(plan.candidates().get(2).followsOnly()).isTrue();
        assertThat(plan.candidates().get(2).container()).isEqualTo("300");
    }

    @Test
    void anEmptySpaceListingMakesSuspectsAndFailsNothing() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        Listing empty = new Listing();
        empty.spaces.clear();

        assertThat(due(run(inventory, empty))).isEmpty();
        assertThat(inventory.suspects("1")).isTrue();
        // The reads, not the listing, decide: the second empty listing makes everything due.
        assertThat(due(inventory.plan(pass(inventory, empty)))).contains("1", "200", "201");
    }

    @Test
    void treeItemsAreKeptWhenATreeReadWasNotServed() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        Listing missing = new Listing().pages("200", "201")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of("a1"));
        missing.treeMissing = true;

        run(inventory, missing);
        assertThat(due(run(inventory, missing))).isEmpty();
        assertThat(inventory.suspects("w1")).isFalse();
        assertThat(inventory.knows("w1")).isTrue();
    }

    @Test
    void childrenAreCheckedOnlyWhereThePassListedThemInFull() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        Listing noChildren = new Listing().pages("200", "201").tree("w1");
        run(inventory, noChildren);
        assertThat(due(run(inventory, noChildren))).isEmpty();

        // A crawl's inline listing does not name every resolution status, so it checks no inline comment.
        ContentInventory.Pass crawl = inventory.begin();
        crawl.spaces(List.of(space("1")));
        crawl.listed("200", false, "1", false);
        crawl.listed("201", false, "1", false);
        crawl.treeItem("w1", ContentInventory.Kind.WHITEBOARD, "1");
        crawl.children("200", List.of("c1", "c2"), List.of(), List.of("a1"), true, false);
        crawl.finish();
        inventory.apply(inventory.plan(crawl), ContentInventory.Outcome.none());
        assertThat(inventory.suspects("i1")).isFalse();
        assertThat(inventory.knows("i1")).isTrue();

        // The window's inline listing of the same page, added to the crawl's, does check it.
        ContentInventory.Pass both = inventory.begin();
        both.spaces(List.of(space("1")));
        both.listed("200", false, "1", false);
        both.listed("201", false, "1", false);
        both.treeItem("w1", ContentInventory.Kind.WHITEBOARD, "1");
        both.children("200", List.of("c1", "c2"), List.of(), List.of("a1"), true, false);
        both.children("200", List.of(), List.of(), List.of(), false, true);
        both.finish();
        inventory.apply(inventory.plan(both), ContentInventory.Outcome.none());
        assertThat(inventory.suspects("i1")).isTrue();
        assertThat(inventory.suspects("c1")).isFalse();
    }

    @Test
    void aChildListedUnderAnotherPageIsTrackedThere() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        Listing moved = new Listing().pages("200", "201").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of())
                .children("201", List.of(), List.of(), List.of("a1"));
        run(inventory, moved);
        assertThat(inventory.knows("a1")).isTrue();

        Listing gone = new Listing().pages("200", "201").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of())
                .children("201", List.of(), List.of(), List.of());
        run(inventory, gone);
        assertThat(inventory.suspects("a1")).isTrue();
        assertThat(due(run(inventory, gone))).containsExactly("a1");
    }

    @Test
    void aLiveDocIsNeverDue() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        inventory.sent(upsert(ConfluenceEntity.newBuilder().setEntityId("500")
                .setPage(Page.newBuilder().setId("500").setSpaceId("1").setSubtype("live"))));
        run(inventory, full());
        run(inventory, full());

        assertThat(due(run(inventory, full()))).isEmpty();
        assertThat(inventory.knows("500")).isTrue();
    }

    @Test
    void aPassThatDidNotFinishPlansNothing() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        run(inventory, full());
        ContentInventory.Pass failed = inventory.begin();

        assertThatThrownBy(() -> inventory.plan(failed)).isInstanceOf(IllegalStateException.class);
        assertThat(inventory.knows("200")).isTrue();
    }

    @Test
    void aChangedSiteAccountOrAllowlistStartsTheInventoryAgain() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        assertThat(inventory.pinScope("https://a/wiki|bot@a|ENG")).isFalse();
        run(inventory, full());
        assertThat(inventory.pinScope("https://a/wiki|bot@a|ENG")).isFalse();

        assertThat(inventory.pinScope("https://a/wiki|bot@a|DOCS,ENG")).isTrue();

        assertThat(inventory.knows("200")).isFalse();
        ContentInventory.Plan first = run(inventory, full());
        assertThat(due(first)).isEmpty();
        assertThat(first.repairs()).as("the first pass after the change learns").isEmpty();
    }

    @Test
    void passingTheIdLimitTurnsDeletesByAbsenceOff() {
        ContentInventory inventory = new ContentInventory(new ContentInventory.Settings(true, 10,
                10, 10, 5, Duration.ofDays(1)));
        assertThat(inventory.active()).isTrue();

        ContentInventory.Plan plan = run(inventory, full());

        assertThat(plan.candidates()).isEmpty();
        assertThat(inventory.active()).isFalse();
        assertThat(inventory.overLimit()).isTrue();
        assertThat(inventory.size()).isZero();
    }

    @Test
    void sentChangesAreLearnedAndSentDeletesForgotten() {
        ContentInventory inventory = new ContentInventory(SETTINGS);
        inventory.sent(upsert(ConfluenceEntity.newBuilder().setEntityId("300")
                .setPage(Page.newBuilder().setId("300"))));
        inventory.sent(upsert(ConfluenceEntity.newBuilder().setEntityId("c5")
                .setComment(Comment.newBuilder().setId("c5").setPageId("300"))));
        inventory.sent(upsert(ConfluenceEntity.newBuilder().setEntityId("c6")
                .setComment(Comment.newBuilder().setId("c6").setPageId("300")
                        .setParentCommentId("c5"))));
        inventory.sent(upsert(ConfluenceEntity.newBuilder().setEntityId("a5")
                .setAttachment(Attachment.newBuilder().setId("a5").setBlogPostId("400"))));

        assertThat(inventory.knows("300")).isTrue();
        assertThat(inventory.knows("c5")).isTrue();
        // Replies are listed by no pass, so they are not tracked.
        assertThat(inventory.knows("c6")).isFalse();
        assertThat(inventory.knows("a5")).isTrue();

        inventory.sent(delete(ConfluenceEntity.newBuilder().setEntityId("300")
                .setPage(Page.newBuilder().setId("300"))));
        assertThat(inventory.knows("300")).isFalse();
        assertThat(inventory.knows("c5")).isFalse();
        assertThat(inventory.knows("a5")).isTrue();
    }

    @Test
    void theWindowTakesTheNextContainersInIdOrderAndWrapsAround() {
        ContentInventory inventory = new ContentInventory(new ContentInventory.Settings(true, 2, 10,
                10, 1_000_000L, Duration.ofDays(1)));
        List<String> pages = List.of("10", "11", "12", "13");
        List<List<ContentInventory.Container>> windows = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ContentInventory.Pass pass = inventory.begin();
            pass.spaces(List.of(space("1")));
            pages.forEach(id -> pass.listed(id, false, "1", false));
            pass.listed("20", true, "1", false);
            windows.add(pass.window(Set.of("11")));
            pass.finish();
            inventory.apply(inventory.plan(pass), ContentInventory.Outcome.none());
        }

        // Page 11 was crawled in full, so the window lists only its inline comments.
        assertThat(windows).containsExactly(
                List.of(new ContentInventory.Container("10", false, false),
                        new ContentInventory.Container("11", false, true)),
                List.of(new ContentInventory.Container("12", false, false),
                        new ContentInventory.Container("13", false, false)),
                List.of(new ContentInventory.Container("20", true, false),
                        new ContentInventory.Container("10", false, false)));
    }

    @Test
    void theSettingsComeFromTheEnvironment() {
        assertThat(ContentInventory.Settings.fromEnvironment(Map.of()))
                .isEqualTo(ContentInventory.Settings.DEFAULTS);
        assertThat(ContentInventory.Settings.fromEnvironment(Map.of(
                ContentInventory.ENV_ENABLED, " OFF ",
                ContentInventory.ENV_RECONCILE_CONTAINERS, " 250 ",
                ContentInventory.ENV_CONFIRM_READS, "20",
                ContentInventory.ENV_REPAIR_READS, "30",
                ContentInventory.ENV_MAX_IDS, "5000000000",
                ContentInventory.ENV_IDLE_MINUTES, "90")))
                .isEqualTo(new ContentInventory.Settings(false, 250, 20, 30, 5_000_000_000L,
                        Duration.ofMinutes(90)));
        assertThat(new ContentInventory(new ContentInventory.Settings(false, 1, 1, 1, 1,
                Duration.ofMinutes(1))).active()).isFalse();
        assertThatThrownBy(() -> ContentInventory.Settings.fromEnvironment(Map.of(
                ContentInventory.ENV_ENABLED, "maybe")))
                .hasMessageContaining(ContentInventory.ENV_ENABLED);
        for (String name : List.of(ContentInventory.ENV_RECONCILE_CONTAINERS,
                ContentInventory.ENV_CONFIRM_READS, ContentInventory.ENV_REPAIR_READS,
                ContentInventory.ENV_IDLE_MINUTES)) {
            assertThatThrownBy(() -> ContentInventory.Settings.fromEnvironment(Map.of(name, "0")))
                    .hasMessageContaining(name);
        }
        assertThatThrownBy(() -> ContentInventory.Settings.fromEnvironment(Map.of(
                ContentInventory.ENV_RECONCILE_CONTAINERS, "many")))
                .hasMessageContaining("whole number");
    }

    private static ConfluenceChange upsert(ConfluenceEntity.Builder entity) {
        return ConfluenceChange.newBuilder().setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setEntity(entity).build();
    }

    private static ConfluenceChange delete(ConfluenceEntity.Builder entity) {
        return ConfluenceChange.newBuilder().setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(entity).build();
    }
}
