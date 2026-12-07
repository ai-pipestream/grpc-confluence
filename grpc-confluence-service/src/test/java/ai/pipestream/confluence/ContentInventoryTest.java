package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Deletes by absence: what two checks in a row no longer list, the guards
 * that stop a pass from deleting, and the repair of a delete that a later
 * listing contradicts.
 */
class ContentInventoryTest {

    /** Guards wide open, for the tests that are not about them. */
    private static final ContentInventory.Settings OPEN =
            new ContentInventory.Settings(10, 100, 0, 1_000_000L);

    private static Space space(String id) {
        return Space.newBuilder().setId(id).setKey("K" + id).build();
    }

    /** What one pass of space 1 lists. */
    private static final class Listing {
        final List<String> spaces = new ArrayList<>(List.of("1"));
        final List<String> pages = new ArrayList<>();
        final List<String> tree = new ArrayList<>();
        final Map<String, List<List<String>>> children = new java.util.HashMap<>();
        boolean treeMissing;

        Listing pages(String... ids) {
            pages.addAll(List.of(ids));
            return this;
        }

        Listing tree(String... ids) {
            tree.addAll(List.of(ids));
            return this;
        }

        /** The footer comments, inline comments and attachments of a page, inline in full. */
        Listing children(String page, List<String> footer, List<String> inline,
                List<String> attachments) {
            children.put(page, List.of(footer, inline, attachments));
            return this;
        }
    }

    /** Runs one pass of {@code listing}: plans, applies, and answers the plan. */
    private static ContentInventory.Plan run(ContentInventory inventory, Listing listing) {
        ContentInventory.Plan plan = inventory.plan(pass(inventory, listing));
        inventory.apply(plan);
        return plan;
    }

    private static ContentInventory.Pass pass(ContentInventory inventory, Listing listing) {
        ContentInventory.Pass pass = inventory.begin();
        pass.spaces(listing.spaces.stream().map(ContentInventoryTest::space).toList());
        listing.pages.forEach(id -> pass.listed(id, false, "1", false));
        listing.tree.forEach(id -> pass.treeItem(id, ContentInventory.Kind.WHITEBOARD, "1"));
        listing.children.forEach((page, lists) -> pass.children(page, lists.get(0), lists.get(1),
                lists.get(2), true));
        if (listing.treeMissing) {
            pass.treeIncomplete();
        }
        pass.finish();
        return pass;
    }

    private static List<String> ids(ContentInventory.Plan plan) {
        return plan.deletes().stream().map(ConfluenceEntity.Builder::getEntityId).toList();
    }

    /** Pages 200 and 201, whiteboard w1, and on page 200 footer c1 and c2, inline i1, attachment a1. */
    private static Listing full() {
        return new Listing().pages("200", "201").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of("a1"));
    }

    @Test
    void anItemIsDeletedOnlyWhenTwoChecksInARowDoNotListIt() {
        ContentInventory inventory = new ContentInventory(OPEN);
        assertThat(ids(run(inventory, full()))).isEmpty();
        Listing without = new Listing().pages("200")
                .children("200", List.of("c1"), List.of(), List.of());

        ContentInventory.Plan second = run(inventory, without);
        assertThat(ids(second)).as("the first absence only makes suspects").isEmpty();
        assertThat(inventory.suspects("201")).isTrue();
        assertThat(inventory.suspects("w1")).isTrue();

        ContentInventory.Plan third = run(inventory, without);
        assertThat(ids(third)).containsExactly("201", "w1", "a1", "c2", "i1");
        assertThat(third.deletes().get(0).getPage().getSpaceId()).isEqualTo("1");
        assertThat(third.deletes().get(1).getWhiteboard().getSpaceId()).isEqualTo("1");
        assertThat(third.deletes().get(4).getComment().getKind())
                .isEqualTo(CommentKind.COMMENT_KIND_INLINE);
        assertThat(inventory.knows("201")).isFalse();
        assertThat(ids(run(inventory, without))).isEmpty();
    }

    @Test
    void anItemListedAgainAfterOneMissIsKept() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        run(inventory, new Listing().pages("200").children("200", List.of("c1", "c2"),
                List.of("i1"), List.of("a1")));

        // A transient miss, a page moved between spaces mid-pass, a tree item moved mid-walk.
        assertThat(ids(run(inventory, full()))).isEmpty();
        assertThat(inventory.suspects("201")).isFalse();
        assertThat(ids(run(inventory, new Listing().pages("200").children("200", List.of("c1",
                "c2"), List.of("i1"), List.of("a1"))))).isEmpty();
    }

    @Test
    void anItemDeletedByAbsenceThatIsListedAgainIsRepaired() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        Listing without = new Listing().pages("200").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of("a1"));
        run(inventory, without);
        assertThat(ids(run(inventory, without))).containsExactly("201");

        ContentInventory.Plan back = run(inventory, full());

        assertThat(back.repairs()).containsExactly(
                new ContentInventory.Repair("201", ContentInventory.Kind.PAGE));
        assertThat(inventory.knows("201")).isTrue();
        assertThat(run(inventory, full()).repairs()).isEmpty();
    }

    @Test
    void anAttachmentMovedToAnUnlistedPageIsRepairedWhenThatPageIsListed() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        // a1 moved from 200 to 201; 201's attachments are not listed in these passes.
        Listing moved = new Listing().pages("200", "201").tree("w1")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of());
        run(inventory, moved);
        assertThat(ids(run(inventory, moved))).containsExactly("a1");

        ContentInventory.Plan listed = run(inventory, moved.children("201", List.of(), List.of(),
                List.of("a1")));

        assertThat(listed.repairs()).containsExactly(
                new ContentInventory.Repair("a1", ContentInventory.Kind.ATTACHMENT));
        assertThat(ids(listed)).isEmpty();
    }

    @Test
    void aDeleteTheStreamSentIsRepairedWhenAListingShowsTheItemAgain() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        inventory.sent(ConfluenceChange.newBuilder()
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(ConfluenceEntity.newBuilder().setEntityId("201")
                        .setPage(Page.newBuilder().setId("201"))).build());

        assertThat(run(inventory, full()).repairs()).containsExactly(
                new ContentInventory.Repair("201", ContentInventory.Kind.PAGE));
    }

    @Test
    void aSpaceDeletedForTwoPassesTakesItsContentWithIt() {
        ContentInventory inventory = new ContentInventory(OPEN);
        Listing both = full();
        both.spaces.add("2");
        both.pages("300").children("300", List.of("c9"), List.of(), List.of());
        run(inventory, both);
        run(inventory, full());

        assertThat(ids(run(inventory, full()))).containsExactly("2", "300", "c9");
    }

    @Test
    void anEmptySpaceListingFailsThePassWhileSpacesAreKnown() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        Listing empty = new Listing();
        empty.spaces.clear();

        assertThatThrownBy(() -> inventory.plan(pass(inventory, empty)))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                    assertThat(e.getStatus().getDescription()).contains("listed no space");
                });
        assertThat(inventory.suspects("200")).isFalse();
        // A stream that knows no space yet takes an empty listing.
        ContentInventory fresh = new ContentInventory(OPEN);
        assertThat(ids(run(fresh, empty))).isEmpty();
    }

    @Test
    void aPassThatWouldDeleteMoreThanTheGuardAllowsFailsAndDeletesNothing() {
        ContentInventory inventory = new ContentInventory(
                new ContentInventory.Settings(10, 10, 2, 1_000_000L));
        Listing all = new Listing();
        for (int i = 0; i < 40; i++) {
            all.pages(String.valueOf(1000 + i));
        }
        run(inventory, all);
        Listing short1 = new Listing().pages(all.pages.subList(0, 30).toArray(String[]::new));
        run(inventory, short1);

        // 41 known (a space and 40 pages): 10% is 5, so 10 deletes are refused.
        assertThatThrownBy(() -> run(inventory, short1))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                    assertThat(e.getStatus().getDescription()).contains("delete 10 of the 41",
                            ContentInventory.ENV_DELETE_GUARD_PERCENT);
                });
        assertThat(inventory.knows("1039")).isTrue();
        // Within the guard the same deletes go through.
        Listing short2 = new Listing().pages(all.pages.subList(0, 38).toArray(String[]::new));
        ContentInventory few = new ContentInventory(
                new ContentInventory.Settings(10, 10, 2, 1_000_000L));
        run(few, all);
        run(few, short2);
        assertThat(ids(run(few, short2))).containsExactly("1038", "1039");
    }

    @Test
    void treeItemsAreKeptWhenATreeReadWasNotServed() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        Listing missing = new Listing().pages("200", "201")
                .children("200", List.of("c1", "c2"), List.of("i1"), List.of("a1"));
        missing.treeMissing = true;

        run(inventory, missing);
        assertThat(ids(run(inventory, missing))).isEmpty();
        assertThat(inventory.suspects("w1")).isFalse();
        assertThat(inventory.knows("w1")).isTrue();
    }

    @Test
    void childrenAreCheckedOnlyWhereThePassListedThemInFull() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        Listing noChildren = new Listing().pages("200", "201").tree("w1");
        run(inventory, noChildren);
        assertThat(ids(run(inventory, noChildren))).isEmpty();

        // A crawl's inline listing does not name every resolution status, so it checks no inline comment.
        ContentInventory.Pass crawl = inventory.begin();
        crawl.spaces(List.of(space("1")));
        crawl.listed("200", false, "1", false);
        crawl.listed("201", false, "1", false);
        crawl.treeItem("w1", ContentInventory.Kind.WHITEBOARD, "1");
        crawl.children("200", List.of("c1", "c2"), List.of(), List.of("a1"), false);
        crawl.finish();
        ContentInventory.Plan plan = inventory.plan(crawl);
        inventory.apply(plan);
        assertThat(inventory.suspects("i1")).isFalse();
        assertThat(inventory.knows("i1")).isTrue();
    }

    @Test
    void aLiveDocIsNeverDeletedByAbsence() {
        ContentInventory inventory = new ContentInventory(OPEN);
        inventory.sent(upsert(ConfluenceEntity.newBuilder().setEntityId("500")
                .setPage(Page.newBuilder().setId("500").setSpaceId("1").setSubtype("live"))));
        run(inventory, full());
        run(inventory, full());

        assertThat(ids(run(inventory, full()))).isEmpty();
        assertThat(inventory.knows("500")).isTrue();
    }

    @Test
    void aPassThatDidNotFinishPlansNothing() {
        ContentInventory inventory = new ContentInventory(OPEN);
        run(inventory, full());
        ContentInventory.Pass failed = inventory.begin();

        assertThatThrownBy(() -> inventory.plan(failed)).isInstanceOf(IllegalStateException.class);
        assertThat(inventory.knows("200")).isTrue();
    }

    @Test
    void aChangedSiteAccountOrAllowlistFailsThePass() {
        ContentInventory inventory = new ContentInventory(OPEN);
        inventory.pinScope("https://a/wiki|bot@a|ENG");
        inventory.pinScope("https://a/wiki|bot@a|ENG");

        assertThatThrownBy(() -> inventory.pinScope("https://a/wiki|bot@a|DOCS,ENG"))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
    }

    @Test
    void moreIdsThanTheLimitFailThePass() {
        ContentInventory inventory = new ContentInventory(
                new ContentInventory.Settings(10, 100, 0, 5));

        assertThatThrownBy(() -> run(inventory, full()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
                    assertThat(e.getStatus().getDescription()).contains(ContentInventory.ENV_MAX_IDS);
                });
    }

    @Test
    void sentChangesAreLearnedAndSentDeletesForgotten() {
        ContentInventory inventory = new ContentInventory(OPEN);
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

        inventory.sent(ConfluenceChange.newBuilder()
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(ConfluenceEntity.newBuilder().setEntityId("300")
                        .setPage(Page.newBuilder().setId("300"))).build());
        assertThat(inventory.knows("300")).isFalse();
        assertThat(inventory.knows("c5")).isFalse();
        assertThat(inventory.knows("a5")).isTrue();
    }

    @Test
    void theWindowTakesTheNextContainersInIdOrderAndWrapsAround() {
        ContentInventory inventory = new ContentInventory(new ContentInventory.Settings(2, 100, 0,
                1_000_000L));
        List<String> pages = List.of("10", "11", "12", "13");
        List<List<String>> windows = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ContentInventory.Pass pass = inventory.begin();
            pass.spaces(List.of(space("1")));
            pages.forEach(id -> pass.listed(id, false, "1", false));
            pass.listed("20", true, "1", false);
            windows.add(pass.window(Set.of("11")).stream().map(ContentInventory.Container::id)
                    .toList());
            pass.finish();
            inventory.apply(inventory.plan(pass));
        }

        // Page 11 was crawled in full, so its children need no window.
        assertThat(windows).containsExactly(List.of("10", "12"), List.of("13", "20"),
                List.of("10", "12"));
    }

    @Test
    void theWindowMarksBlogPosts() {
        ContentInventory inventory = new ContentInventory(OPEN);
        ContentInventory.Pass pass = inventory.begin();
        pass.listed("20", true, "1", false);
        pass.listed("21", false, "1", false);

        assertThat(pass.window(Set.of())).containsExactly(
                new ContentInventory.Container("20", true),
                new ContentInventory.Container("21", false));
    }

    @Test
    void theSettingsComeFromTheEnvironment() {
        assertThat(ContentInventory.Settings.fromEnvironment(Map.of()))
                .isEqualTo(ContentInventory.Settings.DEFAULTS);
        assertThat(ContentInventory.Settings.fromEnvironment(Map.of(
                ContentInventory.ENV_RECONCILE_CONTAINERS, " 250 ",
                ContentInventory.ENV_DELETE_GUARD_PERCENT, "20",
                ContentInventory.ENV_DELETE_GUARD_MIN, "0",
                ContentInventory.ENV_MAX_IDS, "5000000000")))
                .isEqualTo(new ContentInventory.Settings(250, 20, 0, 5_000_000_000L));
        assertThatThrownBy(() -> ContentInventory.Settings.fromEnvironment(Map.of(
                ContentInventory.ENV_RECONCILE_CONTAINERS, "0")))
                .hasMessageContaining(ContentInventory.ENV_RECONCILE_CONTAINERS);
        assertThatThrownBy(() -> ContentInventory.Settings.fromEnvironment(Map.of(
                ContentInventory.ENV_DELETE_GUARD_PERCENT, "101")))
                .hasMessageContaining(ContentInventory.ENV_DELETE_GUARD_PERCENT);
        assertThatThrownBy(() -> ContentInventory.Settings.fromEnvironment(Map.of(
                ContentInventory.ENV_RECONCILE_CONTAINERS, "many")))
                .hasMessageContaining("whole number");
        assertThat(ContentInventory.Settings.DEFAULTS.maxDeletes(1000)).isEqualTo(50);
        assertThat(ContentInventory.Settings.DEFAULTS.maxDeletes(10)).isEqualTo(25);
    }

    private static ConfluenceChange upsert(ConfluenceEntity.Builder entity) {
        return ConfluenceChange.newBuilder().setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setEntity(entity).build();
    }
}
