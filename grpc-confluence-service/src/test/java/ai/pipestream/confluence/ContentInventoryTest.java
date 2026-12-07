package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Deletes by absence: what a finished pass's listings no longer show. */
class ContentInventoryTest {

    private static Space space(String id) {
        return Space.newBuilder().setId(id).setKey("K" + id).build();
    }

    /** A pass over space 1 listing pages {@code pages}, the tree item w1 and page 200's children. */
    private static ContentInventory.Pass pass(ContentInventory inventory, List<String> pages,
            boolean whiteboard, List<String> comments, List<String> attachments) {
        ContentInventory.Pass pass = inventory.begin();
        pass.spaces(List.of(space("1")));
        pages.forEach(id -> pass.listed(id, false, "1"));
        if (whiteboard) {
            pass.treeItem("w1", ContentInventory.Kind.WHITEBOARD, "1");
        }
        if (comments != null) {
            pass.children("200", comments, attachments);
        }
        pass.finish();
        return pass;
    }

    private static List<String> ids(List<ConfluenceEntity.Builder> gone) {
        return gone.stream().map(ConfluenceEntity.Builder::getEntityId).toList();
    }

    @Test
    void theFirstPassOnlyLearnsAndTheNextFindsWhatIsGone() {
        ContentInventory inventory = new ContentInventory(10);
        assertThat(inventory.reconcile(pass(inventory, List.of("200", "201"), true,
                List.of("c1", "c2"), List.of("a1")))).isEmpty();

        List<ConfluenceEntity.Builder> gone = inventory.reconcile(pass(inventory, List.of("200"),
                false, List.of("c1"), List.of()));

        assertThat(ids(gone)).containsExactly("201", "w1", "a1", "c2");
        assertThat(gone.get(0).getPage().getSpaceId()).isEqualTo("1");
        assertThat(gone.get(1).getWhiteboard().getSpaceId()).isEqualTo("1");
        assertThat(gone.get(2).hasAttachment()).isTrue();
        assertThat(gone.get(3).hasComment()).isTrue();
        // What was found gone is forgotten: the next pass finds nothing more.
        assertThat(inventory.reconcile(pass(inventory, List.of("200"), false, List.of("c1"),
                List.of()))).isEmpty();
    }

    @Test
    void aGoneSpaceAndEverythingInItAreDeleted() {
        ContentInventory inventory = new ContentInventory(10);
        inventory.reconcile(pass(inventory, List.of("200"), true, List.of("c1"), List.of("a1")));
        ContentInventory.Pass empty = inventory.begin();
        empty.finish();

        List<ConfluenceEntity.Builder> gone = inventory.reconcile(empty);

        assertThat(ids(gone)).containsExactly("1", "200", "w1", "a1", "c1");
        assertThat(gone.getFirst().getSpace().getKey()).isEqualTo("K1");
    }

    @Test
    void treeItemsAreKeptWhenATreeListingWasNotServed() {
        ContentInventory inventory = new ContentInventory(10);
        inventory.reconcile(pass(inventory, List.of("200"), true, null, null));
        ContentInventory.Pass pass = inventory.begin();
        pass.spaces(List.of(space("1")));
        pass.listed("200", false, "1");
        pass.treeIncomplete();
        pass.finish();

        assertThat(inventory.reconcile(pass)).isEmpty();
        assertThat(inventory.knows("w1")).isTrue();
    }

    @Test
    void childrenAreOnlyReconciledWhereThePassListedThemInFull() {
        ContentInventory inventory = new ContentInventory(10);
        inventory.reconcile(pass(inventory, List.of("200"), false, List.of("c1"), List.of("a1")));

        // Page 200 is still listed, its children were not listed this pass.
        assertThat(inventory.reconcile(pass(inventory, List.of("200"), false, null, null)))
                .isEmpty();
        assertThat(inventory.knows("c1")).isTrue();
    }

    @Test
    void anAttachmentListedUnderAnotherPageMovedThereAndIsKept() {
        ContentInventory inventory = new ContentInventory(10);
        inventory.reconcile(pass(inventory, List.of("200", "201"), false, List.of(), List.of("a1")));
        ContentInventory.Pass pass = inventory.begin();
        pass.spaces(List.of(space("1")));
        pass.listed("200", false, "1");
        pass.listed("201", false, "1");
        pass.children("200", List.of(), List.of());
        pass.children("201", List.of(), List.of("a1"));
        pass.finish();

        assertThat(inventory.reconcile(pass)).isEmpty();
        assertThat(inventory.knows("a1")).isTrue();
    }

    @Test
    void aPassThatDidNotFinishReconcilesNothing() {
        ContentInventory inventory = new ContentInventory(10);
        inventory.reconcile(pass(inventory, List.of("200"), false, null, null));
        ContentInventory.Pass failed = inventory.begin();

        assertThatThrownBy(() -> inventory.reconcile(failed))
                .isInstanceOf(IllegalStateException.class);
        assertThat(inventory.knows("200")).isTrue();
    }

    @Test
    void sentChangesAreLearnedAndSentDeletesForgotten() {
        ContentInventory inventory = new ContentInventory(10);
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
                .setEntity(ConfluenceEntity.newBuilder().setEntityId("300")).build());
        assertThat(inventory.knows("300")).isFalse();
        assertThat(inventory.knows("c5")).isFalse();
        assertThat(inventory.knows("a5")).isTrue();
    }

    @Test
    void theWindowTakesTheNextContainersInIdOrderAndWrapsAround() {
        ContentInventory inventory = new ContentInventory(2);
        List<String> pages = List.of("10", "11", "12", "13");
        List<List<String>> windows = new java.util.ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ContentInventory.Pass pass = inventory.begin();
            pass.spaces(List.of(space("1")));
            pages.forEach(id -> pass.listed(id, false, "1"));
            pass.listed("20", true, "1");
            windows.add(pass.window(Set.of("11")).stream().map(ContentInventory.Container::id)
                    .toList());
            pass.finish();
            inventory.reconcile(pass);
        }

        // Page 11 was crawled in full, so its children need no window.
        assertThat(windows).containsExactly(List.of("10", "12"), List.of("13", "20"),
                List.of("10", "12"));
    }

    @Test
    void theWindowMarksBlogPosts() {
        ContentInventory inventory = new ContentInventory(5);
        ContentInventory.Pass pass = inventory.begin();
        pass.listed("20", true, "1");
        pass.listed("21", false, "1");

        assertThat(pass.window(Set.of())).containsExactly(
                new ContentInventory.Container("20", true),
                new ContentInventory.Container("21", false));
    }

    @Test
    void theWindowSizeComesFromTheEnvironment() {
        assertThat(ContentInventory.windowSizeFrom(Map.of()))
                .isEqualTo(ContentInventory.DEFAULT_RECONCILE_CONTAINERS);
        assertThat(ContentInventory.windowSizeFrom(Map.of(
                ContentInventory.ENV_RECONCILE_CONTAINERS, " 250 "))).isEqualTo(250);
        assertThatThrownBy(() -> ContentInventory.windowSizeFrom(Map.of(
                ContentInventory.ENV_RECONCILE_CONTAINERS, "0")))
                .hasMessageContaining(ContentInventory.ENV_RECONCILE_CONTAINERS);
        assertThatThrownBy(() -> ContentInventory.windowSizeFrom(Map.of(
                ContentInventory.ENV_RECONCILE_CONTAINERS, "many")))
                .hasMessageContaining("whole number");
        assertThatThrownBy(() -> new ContentInventory(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ConfluenceChange upsert(ConfluenceEntity.Builder entity) {
        return ConfluenceChange.newBuilder().setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setEntity(entity).build();
    }
}
