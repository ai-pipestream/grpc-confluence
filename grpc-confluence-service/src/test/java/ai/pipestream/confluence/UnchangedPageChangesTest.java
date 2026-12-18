package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Changes a page's own version does not show: a comment and an attachment on an unchanged page
 * reach a pass from a cursor through its CQL step, in each pass whose window holds them, and a
 * label added or removed reaches the watch through its Forge event.
 */
class UnchangedPageChangesTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SEARCH = "/wiki/rest/api/search";

    private FakeConfluenceServer fake;
    private ConfluenceConnectorConfig config;
    private ConfluenceClient client;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").build();
        client = new ConfluenceClient(config.baseUrl(), config.email(), config.apiToken(), Duration.ZERO);
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        // Page 200 was last edited long ago: no pass crawls it in full.
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", "2024-01-01T00:00:00.000Z")));
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/rest/api/user/current", "{\"type\":\"known\",\"timeZone\":\"UTC\"}");
        fake.stub("/wiki/api/v2/footer-comments/c9", ConfluenceFixtures.footerCommentJson("c9", "200"));
        fake.stub("/wiki/api/v2/attachments/att7", ConfluenceFixtures.attachmentJson("att7", "200"));
    }

    @AfterEach
    void stop() {
        fake.close();
    }

    @Test
    void aCommentAndAnAttachmentOnAnUnchangedPageReachEveryPassWhoseWindowHoldsThem() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        String commentModified = now.minus(Duration.ofMinutes(2)).toString();
        String attachmentFirst = now.minus(Duration.ofMinutes(3)).toString();
        String attachmentAgain = now.minus(Duration.ofMinutes(1)).toString();
        AtomicInteger searches = new AtomicInteger();
        fake.intercept(request -> {
            if (!request.path().equals(SEARCH)) {
                return null;
            }
            // Every pass's query finds the comment with the same lastModified (it lies in
            // the overlap of both cursors); the attachment changes again before pass 2.
            boolean first = searches.incrementAndGet() == 1;
            return FakeConfluenceServer.Stub.json(CqlSearchFixtures.page(null,
                    CqlSearchFixtures.hit("c9", "comment", "200", "page", commentModified, "footer"),
                    CqlSearchFixtures.hit("att7", "attachment", "200", "page",
                            first ? attachmentFirst : attachmentAgain, "")));
        });

        List<ConfluenceChange> changes = twoPasses(now.minus(Duration.ofMinutes(10)).toString());

        assertThat(searches.get()).isEqualTo(2);
        List<ConfluenceChange> cql = changes.stream().filter(ConfluenceChange::hasModifiedAt).toList();
        // Each pass sends what its window holds; the ledger takes a repeat as a replay.
        assertThat(cql).filteredOn(c -> c.getEntity().getEntityId().equals("c9")).hasSize(2)
                .allSatisfy(c -> {
                    assertThat(c.getEntity().getComment().getPageId()).isEqualTo("200");
                    assertThat(c.getModifiedAt()).isEqualTo(ts(commentModified));
                });
        assertThat(cql).filteredOn(c -> c.getEntity().getEntityId().equals("att7"))
                .extracting(ConfluenceChange::getModifiedAt)
                .containsExactly(ts(attachmentFirst), ts(attachmentAgain));
        // The page itself is never emitted in full.
        assertThat(changes).noneMatch(c -> c.getEntity().hasPage());
    }

    @Test
    void aHitDeletedInsideTheOverlapIsSentAsADeleteAfterItsUpsert() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        String modified = now.minus(Duration.ofMinutes(2)).toString();
        // The search index still lists the comment in pass 2 with the same lastModified,
        // but by then it is deleted: its v2 read answers 404 on both comment routes.
        AtomicInteger reads = new AtomicInteger();
        fake.intercept(request -> {
            if (request.path().equals(SEARCH)) {
                return FakeConfluenceServer.Stub.json(CqlSearchFixtures.page(null,
                        CqlSearchFixtures.hit("c9", "comment", "200", "page", modified, "footer")));
            }
            if (request.path().equals("/wiki/api/v2/footer-comments/c9")) {
                return reads.incrementAndGet() == 1
                        ? FakeConfluenceServer.Stub.json(ConfluenceFixtures.footerCommentJson("c9", "200"))
                        : new FakeConfluenceServer.Stub(404, "{\"message\":\"gone\"}", Map.of());
            }
            return null;
        });

        List<ConfluenceChange> changes = twoPasses(now.minus(Duration.ofMinutes(10)).toString());

        assertThat(changes).filteredOn(c -> c.getEntity().getEntityId().equals("c9"))
                .extracting(ConfluenceChange::getOperation)
                .containsExactly(ChangeOperation.CHANGE_OPERATION_UPSERT, ChangeOperation.CHANGE_OPERATION_DELETE);
    }

    @Test
    void aLabelAddedToAnUnchangedPageReachesTheWatchThroughItsEvent() throws Exception {
        fake.stub("/wiki/api/v2/pages/200", ConfluenceFixtures.pageJson("200", "100", "Design",
                "2024-01-01T00:00:00.000Z"));
        stubPageChildren(ConfluenceFixtures.labelJson("55", "design"));
        List<WatchedChanges.Streamed> sent = new ArrayList<>();

        new EventResolution(config, client, sent).resolve(labelEvent("k1", "added", "55", "design"));

        assertThat(sent).filteredOn(m -> m.getChange().getEntity().hasLabel()).singleElement()
                .satisfies(m -> {
                    ConfluenceChange change = m.getChange();
                    assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
                    assertThat(change.getEntity().getEntityId()).isEqualTo("page:200/label/55");
                    assertThat(change.getEvent().getLabelId()).isEqualTo("55");
                    assertThat(change.getEvent().getLabelName()).isEqualTo("design");
                });
    }

    @Test
    void aLabelRemovedFromAnUnchangedPageIsDeletedThroughItsEvent() throws Exception {
        fake.stub("/wiki/api/v2/pages/200", ConfluenceFixtures.pageJson("200", "100", "Design",
                "2024-01-01T00:00:00.000Z"));
        stubPageChildren(ConfluenceFixtures.labelJson("57", "kept"));
        List<WatchedChanges.Streamed> sent = new ArrayList<>();
        EventResolution resolution = new EventResolution(config, client, sent);

        // Two labels removed: each is its own record, so neither is coalesced away.
        resolution.resolve(labelEvent("k1", "removed", "55", "design"));
        resolution.resolve(labelEvent("k2", "removed", "56", "draft"));

        List<ConfluenceEntity> deleted = sent.stream().filter(WatchedChanges.Streamed::hasChange)
                .map(WatchedChanges.Streamed::getChange)
                .filter(c -> c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE)
                .map(ConfluenceChange::getEntity).toList();
        assertThat(deleted).extracting(ConfluenceEntity::getEntityId)
                .containsExactly("page:200/label/55", "page:200/label/56");
        assertThat(deleted).extracting(e -> e.getLabel().getName()).containsExactly("design", "draft");
        // The re-read of the page sends the label it still carries.
        assertThat(sent).filteredOn(m -> m.getChange().getOperation()
                        == ChangeOperation.CHANGE_OPERATION_UPSERT && m.getChange().getEntity().hasLabel())
                .extracting(m -> m.getChange().getEntity().getEntityId())
                .contains("page:200/label/57");
        assertThat(QueuedEvents.coalesceKey(labelEvent("k1", "removed", "55", "design")))
                .isNotEqualTo(QueuedEvents.coalesceKey(labelEvent("k2", "removed", "56", "draft")));
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    /** Two passes with the CQL step, the second from the first's cursor, as a watch runs them. */
    private List<ConfluenceChange> twoPasses(String since) {
        CrawlPass.Result first = CrawlPass.since(config, client, List.of(), since, true);
        CrawlPass.Result second = CrawlPass.since(config, client, List.of(), first.resumeCursor(), true);
        List<ConfluenceChange> changes = new ArrayList<>(first.changes());
        changes.addAll(second.changes());
        return changes;
    }

    /** Stubs the sub-entity routes a re-read of page 200 lists, with these labels. */
    private void stubPageChildren(String... labels) {
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "properties")) {
            fake.stub("/wiki/api/v2/pages/200/" + sub, ConfluenceFixtures.emptyListJson());
        }
        fake.stub("/wiki/api/v2/pages/200/labels", ConfluenceFixtures.listJson(null, "", labels));
    }

    /** A Forge label event on page 200, as the app queues it. */
    private static ai.pipestream.confluence.v1.ConfluenceEvent labelEvent(String key, String action,
            String labelId, String name) {
        return ForgeEventQueue.event("evt:" + key, JSON.readTree("{\"eventType\":\"avi:confluence:" + action
                + ":label\",\"label\":{\"id\":\"" + labelId + "\",\"name\":\"" + name
                + "\",\"prefix\":\"global\"},\"content\":{\"id\":\"200\",\"type\":\"page\"}}"));
    }

    private static Timestamp ts(String instant) {
        Instant at = Instant.parse(instant);
        return Timestamp.newBuilder().setSeconds(at.getEpochSecond()).setNanos(at.getNano()).build();
    }
}
