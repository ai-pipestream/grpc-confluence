package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.SyncResponse;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The Sync rpc end to end against the fake REST server. */
class ConfluenceSyncRpcTest extends ConfluenceRpcTestBase {

    @Test
    void syncFullCrawlStreamsChangesSnapshotAndResumeCursor() {
        stubWorkspace();
        Instant before = Instant.now();

        List<SyncResponse> events = sync(SyncRequest.getDefaultInstance());

        // Every change is a well-formed UPSERT envelope (the programmatic
        // validator holds on the streamed wire).
        List<ConfluenceChange> changes = events.stream()
                .filter(SyncResponse::hasChange).map(SyncResponse::getChange).toList();
        assertThat(changes).isNotEmpty();
        assertThat(changes).allSatisfy(change -> {
            assertThat(change.getChangeId()).isNotBlank();
            assertThat(change.getEntity().getEntityId()).isNotBlank();
            assertThat(VALIDATOR.validate(change).violations()).isEmpty();
        });
        assertThat(changes).extracting(c -> c.getEntity().getEntityCase())
                .contains(ConfluenceEntity.EntityCase.SPACE,
                        ConfluenceEntity.EntityCase.PAGE,
                        ConfluenceEntity.EntityCase.BLOG_POST,
                        ConfluenceEntity.EntityCase.ATTACHMENT,
                        ConfluenceEntity.EntityCase.COMMENT);

        // One snapshot for the ENG sweep.
        List<ConfluenceSnapshot> snapshots = events.stream()
                .filter(SyncResponse::hasSnapshot).map(SyncResponse::getSnapshot).toList();
        assertThat(snapshots).hasSize(1);
        assertThat(snapshots.get(0).getSpaceKey()).isEqualTo("ENG");

        // The terminal message carries the resume cursor: the start of the
        // pass less the overlap, not the newest modification observed (T2).
        assertThat(events.getLast().getEventCase()).isEqualTo(SyncResponse.EventCase.RESUME_CURSOR);
        assertThat(Instant.parse(events.getLast().getResumeCursor()))
                .isBetween(before.minus(ConfluenceCrawler.CURSOR_OVERLAP).minusSeconds(1),
                        before.minus(ConfluenceCrawler.CURSOR_OVERLAP).plusSeconds(60));
        assertThat(snapshots.get(0).getCursor()).isEqualTo(events.getLast().getResumeCursor());
    }

    @Test
    void syncWithoutBodiesStripsContentBodies() {
        stubWorkspace();

        List<SyncResponse> events = sync(SyncRequest.newBuilder().setIncludeBodies(false).build());

        ConfluenceEntity page = events.stream()
                .filter(SyncResponse::hasChange).map(SyncResponse::getChange)
                .map(ConfluenceChange::getEntity)
                .filter(e -> e.getEntityCase() == ConfluenceEntity.EntityCase.PAGE)
                .findFirst().orElseThrow();
        assertThat(page.getPage().hasBody()).isFalse();
        assertThat(page.getPage().getTitle()).isEqualTo("Design Doc");
    }

    @Test
    void syncIncrementalResumesFromTheCursor() {
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/pages",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJson("203", "100", "Newest", T3.toString()),
                        ConfluenceFixtures.pageJson("202", "100", "Middle", T2.toString())));
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub("/wiki/api/v2/pages/203/" + sub, ConfluenceFixtures.emptyListJson());
        }

        Instant before = Instant.now();
        List<SyncResponse> events = sync(SyncRequest.newBuilder()
                .setSinceCursor(T2.toString()).setIncludeBodies(true).build());

        List<ConfluenceChange> changes = events.stream()
                .filter(SyncResponse::hasChange).map(SyncResponse::getChange)
                .filter(c -> c.getEntity().hasPage()).toList();
        assertThat(changes).hasSize(1);
        assertThat(changes.get(0).getEntity().getEntityId()).isEqualTo("203");
        assertThat(changes.get(0).getEntity().getPage().hasBody()).isTrue();
        assertThat(events.getLast().getEventCase()).isEqualTo(SyncResponse.EventCase.RESUME_CURSOR);
        // Not T3, the newest modification seen: the start of the pass less the overlap.
        assertThat(Instant.parse(events.getLast().getResumeCursor()))
                .isBetween(before.minus(ConfluenceCrawler.CURSOR_OVERLAP).minusSeconds(1),
                        before.minus(ConfluenceCrawler.CURSOR_OVERLAP).plusSeconds(60));
    }
}
