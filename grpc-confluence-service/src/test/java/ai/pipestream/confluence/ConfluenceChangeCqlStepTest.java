package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.WatchChangesRequest;
import ai.pipestream.confluence.v1.WatchChangesResponse;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The change feed and changes a page's own version does not show: a comment,
 * an attachment and a label on an unchanged page each reach the stream, and
 * the overlap of consecutive passes neither drops nor repeats a CQL hit.
 */
class ConfluenceChangeCqlStepTest {

    private static final String SEARCH = "/wiki/rest/api/search";
    private static final String QUEUE = "/x/queue";

    private FakeConfluenceServer fake;
    private ConfluenceGrpcService confluence;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        confluence = new ConfluenceGrpcService(config, client,
                ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES);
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
    void aCommentAndAnAttachmentOnAnUnchangedPageReachTheFeedOnceAcrossOverlappingPasses()
            throws Exception {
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
        ConfluenceChangeGrpcService service = new ConfluenceChangeGrpcService(confluence, null,
                Clock.systemUTC());

        List<WatchChangesResponse> stream = watchPasses(service, WatchChangesRequest.newBuilder()
                .setResumeCursor(now.minus(Duration.ofMinutes(10)).toString())
                .setPollInterval(com.google.protobuf.Duration.newBuilder().setNanos(200_000_000))
                .build(), 2);

        assertThat(searches.get()).isEqualTo(2);
        List<ConfluenceChange> cql = stream.stream().filter(WatchChangesResponse::hasChange)
                .map(WatchChangesResponse::getChange).filter(ConfluenceChange::hasModifiedAt).toList();
        assertThat(cql).filteredOn(c -> c.getEntity().getEntityId().equals("c9")).singleElement()
                .satisfies(c -> {
                    assertThat(c.getEntity().getComment().getPageId()).isEqualTo("200");
                    assertThat(c.getModifiedAt()).isEqualTo(ts(commentModified));
                });
        assertThat(cql).filteredOn(c -> c.getEntity().getEntityId().equals("att7"))
                .extracting(ConfluenceChange::getModifiedAt)
                .containsExactly(ts(attachmentFirst), ts(attachmentAgain));
        // The page itself is never emitted in full.
        assertThat(stream).filteredOn(WatchChangesResponse::hasChange)
                .noneMatch(m -> m.getChange().getEntity().hasPage());
        // Each pass counts what it sent: the comment only in the first.
        List<Long> counted = stream.stream().filter(WatchChangesResponse::hasPassCompleted)
                .map(m -> m.getPassCompleted().getChangeCount()).toList();
        long firstPassOther = counted.get(0) - 2;
        assertThat(counted.get(1)).isEqualTo(firstPassOther + 1);
    }

    @Test
    void aHitDeletedInsideTheOverlapIsSentAsADeleteAfterItsUpsert() throws Exception {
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
        ConfluenceChangeGrpcService service = new ConfluenceChangeGrpcService(confluence, null,
                Clock.systemUTC());

        List<WatchChangesResponse> stream = watchPasses(service, WatchChangesRequest.newBuilder()
                .setResumeCursor(now.minus(Duration.ofMinutes(10)).toString())
                .setPollInterval(com.google.protobuf.Duration.newBuilder().setNanos(200_000_000))
                .build(), 2);

        assertThat(stream).filteredOn(m -> m.hasChange()
                        && m.getChange().getEntity().getEntityId().equals("c9"))
                .extracting(m -> m.getChange().getOperation())
                .containsExactly(ChangeOperation.CHANGE_OPERATION_UPSERT,
                        ChangeOperation.CHANGE_OPERATION_DELETE);
    }

    @Test
    void aLabelAddedToAnUnchangedPageReachesTheFeedThroughItsEvent() throws Exception {
        fake.stub(QUEUE, "{\"events\":[" + labelEvent("k1", "added", "55", "design") + "]}");
        fake.stub("/wiki/api/v2/pages/200", ConfluenceFixtures.pageJson("200", "100", "Design",
                "2024-01-01T00:00:00.000Z"));
        stubPageChildren(ConfluenceFixtures.labelJson("55", "design"));
        List<WatchChangesResponse> sent = new ArrayList<>();

        queueService().drain(SyncRequest.getDefaultInstance(), emitter(sent));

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
        // Two labels removed in one batch: each is its own record, so neither is coalesced away.
        fake.stub(QUEUE, "{\"events\":[" + labelEvent("k1", "removed", "55", "design") + ","
                + labelEvent("k2", "removed", "56", "draft") + "]}");
        fake.stub("/wiki/api/v2/pages/200", ConfluenceFixtures.pageJson("200", "100", "Design",
                "2024-01-01T00:00:00.000Z"));
        stubPageChildren(ConfluenceFixtures.labelJson("57", "kept"));
        List<WatchChangesResponse> sent = new ArrayList<>();

        queueService().drain(SyncRequest.getDefaultInstance(), emitter(sent));

        List<ConfluenceEntity> deleted = sent.stream().filter(WatchChangesResponse::hasChange)
                .map(WatchChangesResponse::getChange)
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
    }

    @Test
    void theStreamSendsACqlHitOncePerModification() {
        List<WatchChangesResponse> sent = new ArrayList<>();
        ConfluenceChangeGrpcService.Emitter out = emitter(sent);
        ConfluenceChange hit = ConfluenceChange.newBuilder()
                .setEntity(ConfluenceEntity.newBuilder().setEntityId("c1"))
                .setModifiedAt(ts("2024-03-10T11:58:00Z")).build();
        ConfluenceChange plain = ConfluenceChange.newBuilder()
                .setEntity(ConfluenceEntity.newBuilder().setEntityId("c1")).build();

        assertThat(out.firstSend(hit)).isTrue();
        assertThat(out.firstSend(hit)).isFalse();
        // A change without modified_at (the walk, a queued event) is always sent.
        assertThat(out.firstSend(plain)).isTrue();
        assertThat(out.firstSend(plain)).isTrue();
        ConfluenceChange again = hit.toBuilder().setModifiedAt(ts("2024-03-10T11:59:00Z")).build();
        assertThat(out.firstSend(again)).isTrue();
        // A cursor past the hit forgets it: no later pass searches that far back.
        out.forgetModifiedBefore("2024-03-10T11:59:00.001Z");
        assertThat(out.firstSend(again)).isTrue();
        out.forgetModifiedBefore("2024-03-10T11:59:00Z");
        assertThat(out.firstSend(again)).isFalse();
        // A delete of a sent hit is sent although its modified_at is the same; a repeat of it is not.
        ConfluenceChange delete = again.toBuilder()
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).build();
        assertThat(out.firstSend(delete)).isTrue();
        assertThat(out.firstSend(delete)).isFalse();
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private ConfluenceChangeGrpcService queueService() {
        return new ConfluenceChangeGrpcService(confluence,
                new ForgeEventQueue(fake.baseUrl().replace("/wiki", "") + QUEUE, "secret",
                        HttpClient.newHttpClient()),
                Clock.systemUTC());
    }

    /** Stubs the sub-entity routes a re-read of page 200 lists, with these labels. */
    private void stubPageChildren(String... labels) {
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "properties")) {
            fake.stub("/wiki/api/v2/pages/200/" + sub, ConfluenceFixtures.emptyListJson());
        }
        fake.stub("/wiki/api/v2/pages/200/labels", ConfluenceFixtures.listJson(null, "", labels));
    }

    /** A Forge label event on page 200, as the app queues it. */
    private static String labelEvent(String key, String action, String labelId, String name) {
        return "{\"key\":\"evt:" + key + "\",\"event\":{\"eventType\":\"avi:confluence:" + action
                + ":label\",\"label\":{\"id\":\"" + labelId + "\",\"name\":\"" + name
                + "\",\"prefix\":\"global\"},\"content\":{\"id\":\"200\",\"type\":\"page\"}}}";
    }

    private static ConfluenceChangeGrpcService.Emitter emitter(List<WatchChangesResponse> sent) {
        return new ConfluenceChangeGrpcService.Emitter(new StreamObserver<>() {
            @Override
            public void onNext(WatchChangesResponse value) {
                sent.add(value);
            }

            @Override
            public void onError(Throwable t) {
                throw new AssertionError(t);
            }

            @Override
            public void onCompleted() {
                // Not ended by these tests.
            }
        }, "");
    }

    /** Runs a watch until {@code passes} passes completed, then cancels it; its messages. */
    private static List<WatchChangesResponse> watchPasses(ConfluenceChangeGrpcService service,
            WatchChangesRequest request, int passes) throws Exception {
        BlockingQueue<WatchChangesResponse> messages = new LinkedBlockingQueue<>();
        List<Throwable> failure = new ArrayList<>();
        Context.CancellableContext context = Context.current().withCancellation();
        Thread watch = Thread.ofVirtual().start(() -> context.run(() ->
                service.watchChanges(request, new StreamObserver<>() {
                    @Override
                    public void onNext(WatchChangesResponse value) {
                        messages.add(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        synchronized (failure) {
                            failure.add(t);
                        }
                    }

                    @Override
                    public void onCompleted() {
                        // Ends on cancel.
                    }
                })));
        List<WatchChangesResponse> received = new ArrayList<>();
        int completed = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (completed < passes) {
            WatchChangesResponse next = messages.poll(100, TimeUnit.MILLISECONDS);
            synchronized (failure) {
                if (!failure.isEmpty()) {
                    context.cancel(null);
                    throw new AssertionError("the watch failed", failure.get(0));
                }
            }
            if (next != null) {
                received.add(next);
                if (next.hasPassCompleted()) {
                    completed++;
                }
            } else if (System.nanoTime() > deadline) {
                context.cancel(null);
                throw new AssertionError("only " + completed + " passes completed: " + received);
            }
        }
        context.cancel(null);
        watch.join(TimeUnit.SECONDS.toMillis(10));
        return received;
    }

    private static Timestamp ts(String instant) {
        Instant at = Instant.parse(instant);
        return Timestamp.newBuilder().setSeconds(at.getEpochSecond()).setNanos(at.getNano()).build();
    }
}
