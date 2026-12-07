package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.WatchChangesRequest;
import ai.pipestream.confluence.v1.WatchChangesResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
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
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deletes found without the Forge app, through real {@code WatchChanges}
 * passes against the fake server: what two passes in a row no longer list is
 * sent as a delete, what a later pass lists again is sent as an upsert, and
 * a failed, empty or partial listing never leads to a delete.
 */
class ConfluenceChangeDeletesTest {

    private static final String SPACES = "/wiki/api/v2/spaces";
    private static final String PAGES = "/wiki/api/v2/pages";
    private static final String OLD = "2024-01-01T00:00:00.000Z";
    private static final FakeConfluenceServer.Stub EMPTY =
            FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson());

    private FakeConfluenceServer fake;
    private ConfluenceGrpcService confluence;
    /** The pass the fake answers for: the number of space listings so far. */
    private final AtomicInteger pass = new AtomicInteger();
    /** Answers that replace a route's stub from a pass on, by pass then path. */
    private final Map<Integer, Map<String, FakeConfluenceServer.Stub>> from =
            new ConcurrentHashMap<>();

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
        // Two pages last edited long ago, so no pass crawls them in full. Below
        // page 200: whiteboard w1, and folder f1 holding whiteboard w2. On page
        // 200: footer comment c1 and attachment a1.
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD),
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD)));
        fake.stub(PAGES + "/200/direct-children", ConfluenceFixtures.listJson(null, "",
                child("w1", "whiteboard"), child("f1", "folder")));
        fake.stub(PAGES + "/201/direct-children", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/whiteboards/w1", node("w1", "whiteboard"));
        fake.stub("/wiki/api/v2/whiteboards/w1/direct-children", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/folders/f1", node("f1", "folder"));
        fake.stub("/wiki/api/v2/folders/f1/direct-children", ConfluenceFixtures.listJson(null, "",
                child("w2", "whiteboard")));
        fake.stub("/wiki/api/v2/whiteboards/w2", node("w2", "whiteboard"));
        fake.stub("/wiki/api/v2/whiteboards/w2/direct-children", ConfluenceFixtures.emptyListJson());
        fake.stub(PAGES + "/200/footer-comments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.footerCommentJson("c1", "200")));
        fake.stub(PAGES + "/200/inline-comments", ConfluenceFixtures.emptyListJson());
        fake.stub(PAGES + "/200/attachments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.attachmentJson("a1", "200")));
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub(PAGES + "/201/" + sub, ConfluenceFixtures.emptyListJson());
        }
        fake.stub(PAGES + "/201", ConfluenceFixtures.pageJson("201", "100", "Notes", OLD));
        fake.intercept(request -> {
            if (request.path().equals(SPACES)) {
                pass.incrementAndGet();
            }
            FakeConfluenceServer.Stub answer = null;
            for (Map.Entry<Integer, Map<String, FakeConfluenceServer.Stub>> step
                    : new TreeMap<>(from).entrySet()) {
                if (step.getKey() > pass.get()) {
                    continue;
                }
                String withQuery = request.path() + "?" + request.query();
                if (step.getValue().containsKey(withQuery)) {
                    answer = step.getValue().get(withQuery);
                } else if (step.getValue().containsKey(request.path())) {
                    answer = step.getValue().get(request.path());
                }
            }
            return answer;
        });
    }

    @AfterEach
    void stop() {
        fake.close();
    }

    /** Answers {@code path} with {@code stub} from pass {@code number} on. */
    private void from(int number, String path, FakeConfluenceServer.Stub stub) {
        from.computeIfAbsent(number, n -> new ConcurrentHashMap<>()).put(path, stub);
    }

    private static FakeConfluenceServer.Stub status(int code) {
        return new FakeConfluenceServer.Stub(code, "{\"message\":\"no\"}", Map.of());
    }

    private static FakeConfluenceServer.Stub onlyPage200() {
        return FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD)));
    }

    @Test
    void whatTwoPassesInARowNoLongerListIsSentAsADelete() throws Exception {
        // From pass 2: page 201 purged, w1 and w2 trashed, comment c1 deleted.
        from(2, PAGES, onlyPage200());
        from(2, PAGES + "/200/direct-children", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.listJson(null, "", child("f1", "folder"))));
        from(2, "/wiki/api/v2/folders/f1/direct-children", EMPTY);
        from(2, PAGES + "/200/footer-comments", EMPTY);

        Watch watch = watch(3);

        assertThat(watch.failure()).isNull();
        assertThat(deletesUpTo(watch.messages(), 2)).as("one absence is not a delete").isEmpty();
        List<ConfluenceChange> deletes = deletes(watch.messages());
        assertThat(deletes).extracting(c -> c.getEntity().getEntityId())
                .containsExactly("201", "w1", "w2", "c1");
        assertThat(deletes.get(0).getEntity().getPage().getSpaceId()).isEqualTo("100");
        assertThat(deletes.get(1).getEntity().hasWhiteboard()).isTrue();
        assertThat(deletes.get(3).getEntity().hasComment()).isTrue();
        assertThat(deletes).allSatisfy(change -> {
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL);
            assertThat(change.hasModifiedAt()).isFalse();
        });
        // The window listed comments and attachments without bodies, and every inline status.
        assertThat(fake.requestsTo(PAGES + "/201/footer-comments")).isNotEmpty()
                .allSatisfy(r -> assertThat(r.query()).doesNotContain("body-format"));
        assertThat(fake.requestsTo(PAGES + "/201/inline-comments")).isNotEmpty()
                .allSatisfy(r -> assertThat(r.query())
                        .contains("resolution-status=resolved%2Copen%2Cdangling%2Creopened"));
    }

    @Test
    void anItemDeletedByAbsenceThatIsListedAgainIsSentAsAnUpsert() throws Exception {
        from(2, PAGES, onlyPage200());
        from(4, PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD),
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD))));

        Watch watch = watch(4);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).extracting(c -> c.getEntity().getEntityId())
                .containsExactly("201");
        int third = indexOfPass(watch.messages(), 3);
        assertThat(watch.messages().subList(third, watch.messages().size()))
                .filteredOn(m -> m.hasChange() && m.getChange().getEntity().hasPage())
                .singleElement().satisfies(m -> {
                    assertThat(m.getChange().getOperation())
                            .isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
                    assertThat(m.getChange().getEntity().getEntityId()).isEqualTo("201");
                });
    }

    @Test
    void aPassWhoseWindowListingFailsSendsNoDelete() throws Exception {
        from(2, PAGES, onlyPage200());
        from(3, PAGES + "/200/attachments", status(403));

        Watch watch = watch(3);

        assertThat(watch.failure()).as("the third pass fails").isNotNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aPassWhosePageListingFailsAfterItsFirstPageSendsNoDelete() throws Exception {
        from(2, PAGES, onlyPage200());
        from(3, PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson("more",
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD))));
        from(3, PAGES + "?cursor=more", status(403));

        Watch watch = watch(3);

        assertThat(watch.failure()).as("the third pass fails").isNotNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aPassWhosePrincipalReadFailsSendsNoDelete() throws Exception {
        from(2, PAGES, onlyPage200());
        // A 200 without results is not a list: the group directory read fails the pass.
        from(3, "/wiki/rest/api/group", FakeConfluenceServer.Stub.json("{}"));

        Watch watch = watch(3);

        assertThat(watch.failure()).as("the third pass fails").isNotNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void anEmptySpaceListingFailsThePassAndSendsNoDelete() throws Exception {
        from(2, SPACES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.spaceListJson(null)));

        Watch watch = watch(3);

        assertThat(watch.failure()).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aTreeListingThatAnswers404KeepsTheItemsBelowIt() throws Exception {
        from(2, PAGES + "/200/direct-children", status(404));

        Watch watch = watch(3);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aTreeNodeReadThatAnswers404KeepsTheItemsBelowIt() throws Exception {
        from(2, "/wiki/api/v2/folders/f1", status(404));

        Watch watch = watch(3);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private static String child(String id, String type) {
        return "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"status\":\"current\"}";
    }

    private static String node(String id, String type) {
        return "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"title\":\"" + id
                + "\",\"spaceId\":\"100\",\"status\":\"current\"}";
    }

    private static List<ConfluenceChange> deletes(List<WatchChangesResponse> messages) {
        return messages.stream().filter(WatchChangesResponse::hasChange)
                .map(WatchChangesResponse::getChange)
                .filter(c -> c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE).toList();
    }

    /** The deletes sent before pass {@code number} completed. */
    private static List<ConfluenceChange> deletesUpTo(List<WatchChangesResponse> messages,
            long number) {
        return deletes(messages.subList(0, indexOfPass(messages, number)));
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

    /** Runs a watch from a cursor until {@code passes} passes completed or it failed. */
    private Watch watch(int passes) throws Exception {
        ConfluenceChangeGrpcService service = new ConfluenceChangeGrpcService(confluence, null,
                Clock.systemUTC(), RereadRetry.DEFAULTS,
                new ContentInventory.Settings(10, 100, 0, 1_000_000L));
        WatchChangesRequest request = WatchChangesRequest.newBuilder()
                .setResumeCursor(Instant.now().minus(Duration.ofMinutes(10)).toString())
                .setPollInterval(com.google.protobuf.Duration.newBuilder().setNanos(100_000_000))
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
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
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
