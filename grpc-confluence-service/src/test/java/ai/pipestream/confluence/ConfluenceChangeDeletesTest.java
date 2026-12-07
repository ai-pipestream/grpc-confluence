package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.WatchChangesRequest;
import ai.pipestream.confluence.v1.WatchChangesResponse;
import io.grpc.Context;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deletes found without the Forge app: a page, a whiteboard and a comment
 * that the next pass's listings no longer show reach the change stream as
 * deletes, and a listing that fails never does.
 */
class ConfluenceChangeDeletesTest {

    private static final String SPACES = "/wiki/api/v2/spaces";
    private static final String PAGES = "/wiki/api/v2/pages";
    private static final String OLD = "2024-01-01T00:00:00.000Z";

    private FakeConfluenceServer fake;
    private ConfluenceGrpcService confluence;
    /** The pass the fake answers for: 1, then 2 from the second space listing on. */
    private final AtomicInteger pass = new AtomicInteger();
    /** What the fake answers each route with in the second pass. */
    private final Map<String, FakeConfluenceServer.Stub> second =
            new java.util.concurrent.ConcurrentHashMap<>();

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        confluence = new ConfluenceGrpcService(config, client,
                ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES);
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/rest/api/user/current", "{\"type\":\"known\",\"timeZone\":\"UTC\"}");
        fake.stub("/wiki/rest/api/search", CqlSearchFixtures.page(null));
        // Two pages last edited long ago, so no pass crawls them in full; a
        // whiteboard below page 200; a comment and an attachment on it.
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD),
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD)));
        fake.stub(PAGES + "/200/direct-children", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"w1\",\"type\":\"whiteboard\",\"status\":\"current\"}"));
        fake.stub(PAGES + "/201/direct-children", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/whiteboards/w1", "{\"id\":\"w1\",\"type\":\"whiteboard\","
                + "\"title\":\"Board\",\"spaceId\":\"100\",\"status\":\"current\"}");
        fake.stub(PAGES + "/200/footer-comments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.footerCommentJson("c1", "200")));
        fake.stub(PAGES + "/200/inline-comments", ConfluenceFixtures.emptyListJson());
        fake.stub(PAGES + "/200/attachments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.attachmentJson("a1", "200")));
        for (String sub : List.of("footer-comments", "inline-comments", "attachments")) {
            fake.stub(PAGES + "/201/" + sub, ConfluenceFixtures.emptyListJson());
        }
        fake.intercept(request -> {
            if (request.path().equals(SPACES)) {
                pass.incrementAndGet();
            }
            return pass.get() >= 2 ? second.get(request.path()) : null;
        });
    }

    @AfterEach
    void stop() {
        fake.close();
    }

    @Test
    void whatTheNextPassNoLongerListsIsSentAsADelete() throws Exception {
        // Page 201 was purged, the whiteboard trashed, the comment deleted.
        second.put(PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD))));
        second.put(PAGES + "/200/direct-children",
                FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson()));
        second.put(PAGES + "/200/footer-comments",
                FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson()));
        String cursor = Instant.now().minus(Duration.ofMinutes(10)).toString();

        Watch watch = watch(cursor, 2);

        assertThat(watch.failure()).isNull();
        List<ConfluenceChange> deletes = deletes(watch.messages());
        assertThat(deletes).extracting(c -> c.getEntity().getEntityId())
                .containsExactly("201", "w1", "c1");
        assertThat(deletes.get(0).getEntity().getPage().getId()).isEqualTo("201");
        assertThat(deletes.get(1).getEntity().getWhiteboard().getId()).isEqualTo("w1");
        assertThat(deletes.get(2).getEntity().getComment().getId()).isEqualTo("c1");
        assertThat(deletes).allSatisfy(change -> {
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL);
            assertThat(change.hasModifiedAt()).isFalse();
        });
        // Every delete is sent in the second pass, before it completes.
        int firstCompleted = indexOfPass(watch.messages(), 1);
        assertThat(watch.messages().subList(0, firstCompleted)).noneMatch(m -> m.hasChange()
                && m.getChange().getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        // The window listed the comments and attachments of both pages without bodies.
        assertThat(fake.requestsTo(PAGES + "/201/footer-comments")).isNotEmpty()
                .allSatisfy(r -> assertThat(r.query()).doesNotContain("body-format"));
    }

    @Test
    void aFailedListingFailsThePassAndSendsNoDelete() throws Exception {
        second.put(PAGES, new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of()));
        String cursor = Instant.now().minus(Duration.ofMinutes(10)).toString();

        Watch watch = watch(cursor, 2);

        assertThat(watch.failure()).as("the second pass fails").isNotNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aTreeListingThatAnswers404KeepsTheItemsBelowIt() throws Exception {
        // The tree route of page 200 is not served in the second pass.
        second.put(PAGES + "/200/direct-children",
                new FakeConfluenceServer.Stub(404, "{\"message\":\"gone\"}", Map.of()));
        String cursor = Instant.now().minus(Duration.ofMinutes(10)).toString();

        Watch watch = watch(cursor, 2);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private static List<ConfluenceChange> deletes(List<WatchChangesResponse> messages) {
        return messages.stream().filter(WatchChangesResponse::hasChange)
                .map(WatchChangesResponse::getChange)
                .filter(c -> c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE).toList();
    }

    private static int indexOfPass(List<WatchChangesResponse> messages, long passNumber) {
        for (int i = 0; i < messages.size(); i++) {
            if (messages.get(i).hasPassCompleted()
                    && messages.get(i).getPassCompleted().getPass() == passNumber) {
                return i;
            }
        }
        throw new AssertionError("pass " + passNumber + " did not complete: " + messages);
    }

    /** The messages of a watch and how it failed, if it did. */
    private record Watch(List<WatchChangesResponse> messages, Throwable failure) {
    }

    /** Runs a watch from {@code cursor} until {@code passes} passes completed or it failed. */
    private Watch watch(String cursor, int passes) throws Exception {
        ConfluenceChangeGrpcService service = new ConfluenceChangeGrpcService(confluence, null,
                Clock.systemUTC(), RereadRetry.DEFAULTS, 10);
        WatchChangesRequest request = WatchChangesRequest.newBuilder().setResumeCursor(cursor)
                .setPollInterval(com.google.protobuf.Duration.newBuilder().setNanos(200_000_000))
                .build();
        BlockingQueue<WatchChangesResponse> messages = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Context.CancellableContext context = Context.current().withCancellation();
        Thread thread = Thread.ofVirtual().start(() -> context.run(() ->
                service.watchChanges(request, new StreamObserver<>() {
                    @Override
                    public void onNext(WatchChangesResponse value) {
                        messages.add(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        failure.set(t);
                    }

                    @Override
                    public void onCompleted() {
                        // Ends on cancel.
                    }
                })));
        List<WatchChangesResponse> received = new ArrayList<>();
        int completed = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (completed < passes && failure.get() == null) {
            WatchChangesResponse next = messages.poll(100, TimeUnit.MILLISECONDS);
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
        thread.join(TimeUnit.SECONDS.toMillis(10));
        messages.drainTo(received);
        return new Watch(received, failure.get());
    }
}
