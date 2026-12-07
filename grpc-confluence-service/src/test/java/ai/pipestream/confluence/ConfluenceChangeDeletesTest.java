package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.PassCompleted;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.SyncResponse;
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
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deletes found without the Forge app, through real {@code WatchChanges}
 * passes against the fake server and with the default settings: what two
 * passes in a row no longer list is deleted once a direct read confirms it,
 * a whole space included; what a read shows to exist is kept; a failed read
 * is held and sent later; what a later pass lists again is sent as an upsert;
 * and a failed listing never leads to a delete.
 */
class ConfluenceChangeDeletesTest {

    private static final String SPACES = "/wiki/api/v2/spaces";
    private static final String PAGES = "/wiki/api/v2/pages";
    private static final String OLD = "2024-01-01T00:00:00.000Z";
    private static final FakeConfluenceServer.Stub EMPTY =
            FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson());

    private FakeConfluenceServer fake;
    private ConfluenceConnectorConfig config;
    private ConfluenceGrpcService confluence;
    /** The service of the streams, with the default settings. */
    private ConfluenceChangeGrpcService service;
    /** The pass the fake answers for: the number of space listings so far. */
    private final AtomicInteger pass = new AtomicInteger();
    /** Answers that replace a route's stub from a pass on, by pass then path. */
    private final Map<Integer, Map<String, FakeConfluenceServer.Stub>> from =
            new ConcurrentHashMap<>();
    /** Answers that depend on more than the path; {@code null} = none. */
    private volatile Function<FakeConfluenceServer.RecordedRequest, FakeConfluenceServer.Stub> extra =
            request -> null;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").build();
        confluence = service(config);
        service = new ConfluenceChangeGrpcService(confluence, null, Clock.systemUTC(),
                RereadRetry.DEFAULTS, ContentInventory.Settings.DEFAULTS);
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub(SPACES + "/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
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
        fake.stub(PAGES + "/200", ConfluenceFixtures.pageJson("200", "100", "Design", OLD));
        fake.stub(PAGES + "/201", ConfluenceFixtures.pageJson("201", "100", "Notes", OLD));
        fake.stub(PAGES + "/200/direct-children", ConfluenceFixtures.listJson(null, "",
                child("w1", "whiteboard"), child("f1", "folder")));
        fake.stub(PAGES + "/201/direct-children", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/whiteboards/w1", node("w1", "whiteboard", "current"));
        fake.stub("/wiki/api/v2/whiteboards/w1/direct-children", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/folders/f1", node("f1", "folder", "current"));
        fake.stub("/wiki/api/v2/folders/f1/direct-children", ConfluenceFixtures.listJson(null, "",
                child("w2", "whiteboard")));
        fake.stub("/wiki/api/v2/whiteboards/w2", node("w2", "whiteboard", "current"));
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
        fake.intercept(request -> {
            if (request.path().equals(SPACES)) {
                pass.incrementAndGet();
            }
            FakeConfluenceServer.Stub special = extra.apply(request);
            if (special != null) {
                return special;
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

    private ConfluenceGrpcService service(ConfluenceConnectorConfig settings) {
        ConfluenceClient client = new ConfluenceClient(settings.baseUrl(), settings.email(),
                settings.apiToken(), Duration.ZERO);
        return new ConfluenceGrpcService(settings, client,
                ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES);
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

    /** From pass 2 page 201 is not listed; its read answers {@code read}. */
    private void page201Gone(FakeConfluenceServer.Stub read) {
        from(2, PAGES, onlyPage200());
        from(2, PAGES + "/201", read);
    }

    @Test
    void whatTwoPassesInARowNoLongerListIsDeletedOnceAReadConfirmsIt() throws Exception {
        // From pass 2: page 201 purged, w1 deleted, w2 trashed, comment c1 deleted.
        page201Gone(status(404));
        from(2, PAGES + "/200/direct-children", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.listJson(null, "", child("f1", "folder"))));
        from(2, "/wiki/api/v2/folders/f1/direct-children", EMPTY);
        from(2, "/wiki/api/v2/whiteboards/w1", status(404));
        from(2, "/wiki/api/v2/whiteboards/w2", FakeConfluenceServer.Stub.json(
                node("w2", "whiteboard", "trashed")));
        from(2, PAGES + "/200/footer-comments", EMPTY);

        Watch watch = watch(service, 3);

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
        assertThat(fake.requestsTo(PAGES + "/201")).isNotEmpty();
        // The window listed comments and attachments without bodies, and every inline status.
        assertThat(fake.requestsTo(PAGES + "/201/footer-comments")).isNotEmpty()
                .allSatisfy(r -> assertThat(r.query()).doesNotContain("body-format"));
        assertThat(fake.requestsTo(PAGES + "/201/inline-comments")).isNotEmpty()
                .allSatisfy(r -> assertThat(r.query())
                        .contains("resolution-status=resolved%2Copen%2Cdangling%2Creopened"));
    }

    @Test
    void aPageMissingFromTheListingThatAReadShowsIsKept() throws Exception {
        page201Gone(FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD)));

        Watch watch = watch(service, 4);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
        assertThat(fake.requestsTo(PAGES + "/201")).isNotEmpty();
    }

    @Test
    void aDeletedSpaceOverTheOldCapIsDeletedWithEverythingInItAndTheStreamGoesOn()
            throws Exception {
        assertSpaceDeleted(404);
    }

    @Test
    void aSpaceTheServiceUserCanNoLongerViewIsDeletedWithEverythingInIt() throws Exception {
        assertSpaceDeleted(403);
    }

    /** Space OPS (300) with 40 pages; from pass 2 it is not listed and its read answers {@code read}. */
    private void assertSpaceDeleted(int read) throws Exception {
        List<String> pages = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            pages.add(ConfluenceFixtures.pageJson(String.valueOf(3000 + i), "300", "P" + i, OLD));
        }
        fake.stub(SPACES, ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"),
                ConfluenceFixtures.spaceJson("300", "OPS", "Operations")));
        fake.stub("/wiki/api/v2/spaces/300/properties", ConfluenceFixtures.emptyListJson());
        extra = request -> request.path().equals(PAGES) && request.query().contains("space-id=300")
                && pass.get() == 1 ? FakeConfluenceServer.Stub.json(
                        ConfluenceFixtures.pageListJson(null, pages.toArray(String[]::new))) : null;
        from(2, SPACES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"))));
        from(2, SPACES + "/300", status(read));

        Watch watch = watch(service, 4);

        assertThat(watch.failure()).isNull();
        List<ConfluenceChange> deletes = deletes(watch.messages());
        assertThat(deletes).hasSize(41);
        assertThat(deletes.getFirst().getEntity().getSpace().getKey()).isEqualTo("OPS");
        assertThat(deletes.subList(1, 41)).allSatisfy(change ->
                assertThat(change.getEntity().getPage().getSpaceId()).isEqualTo("300"));
        // One read confirmed the space; its pages went with it.
        assertThat(fake.requestsTo(SPACES + "/300")).hasSize(1);
        assertThat(fake.requestsTo(PAGES + "/3000")).isEmpty();
        assertThat(passes(watch.messages())).hasSizeGreaterThanOrEqualTo(4)
                .allSatisfy(done -> assertThat(done.getHeldDeletes()).isZero());
    }

    @Test
    void anEmptySpaceListingDeletesNothingWhileTheReadsShowTheContent() throws Exception {
        from(2, SPACES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.spaceListJson(null)));
        from(4, SPACES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"))));

        Watch watch = watch(service, 5);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
        assertThat(fake.requestsTo(SPACES + "/100")).isNotEmpty();
    }

    @Test
    void aDeleteWhoseReadFailsIsHeldAndSentByALaterPass() throws Exception {
        page201Gone(status(401));
        from(4, PAGES + "/201", status(404));

        Watch watch = watch(service, 4);

        assertThat(watch.failure()).isNull();
        List<PassCompleted> passes = passes(watch.messages());
        assertThat(passes.get(2).getHeldDeletes()).isEqualTo(1);
        assertThat(deletesUpTo(watch.messages(), 3)).isEmpty();
        assertThat(deletes(watch.messages())).extracting(c -> c.getEntity().getEntityId())
                .containsExactly("201");
        assertThat(passes.get(3).getHeldDeletes()).isZero();
    }

    @Test
    void aStreamOpenedAgainGoesOnFromWhatTheLastOneKnew() throws Exception {
        page201Gone(status(404));

        // A long wait after pass 2, so the stream is closed before a third pass.
        Watch first = watch(service, 2, com.google.protobuf.Duration.newBuilder().setSeconds(30)
                .build());
        assertThat(deletes(first.messages())).isEmpty();
        Watch second = watch(service, 1);

        assertThat(second.failure()).isNull();
        assertThat(deletes(second.messages())).extracting(c -> c.getEntity().getEntityId())
                .containsExactly("201");
    }

    @Test
    void anItemDeletedByAbsenceThatIsListedAgainIsSentAsAnUpsert() throws Exception {
        page201Gone(status(404));
        from(4, PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD),
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD))));
        from(4, PAGES + "/201", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD)));

        Watch watch = watch(service, 4);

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
    void aLiveDocMissingFromTheListingIsNeitherReadNorDeleted() throws Exception {
        String live = ConfluenceFixtures.pageJson("202", "100", "Live", OLD)
                .replace("\"subtype\": \"page\"", "\"subtype\": \"live\"");
        assertThat(live).contains("\"subtype\": \"live\"");
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD),
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD), live));
        for (String sub : List.of("direct-children", "footer-comments", "inline-comments",
                "attachments")) {
            fake.stub(PAGES + "/202/" + sub, ConfluenceFixtures.emptyListJson());
        }
        from(2, PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD),
                ConfluenceFixtures.pageJson("201", "100", "Notes", OLD))));
        from(2, PAGES + "/202", status(404));

        Watch watch = watch(service, 4);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
        assertThat(fake.requestsTo(PAGES + "/202")).isEmpty();
    }

    @Test
    void passingTheIdLimitTurnsDeletesByAbsenceOffAndTheStreamGoesOn() throws Exception {
        page201Gone(status(404));
        ConfluenceChangeGrpcService limited = new ConfluenceChangeGrpcService(confluence, null,
                Clock.systemUTC(), RereadRetry.DEFAULTS,
                new ContentInventory.Settings(true, 100, 200, 5));

        Watch watch = watch(limited, 4);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
        assertThat(passes(watch.messages())).hasSizeGreaterThanOrEqualTo(4)
                .allSatisfy(done -> assertThat(done.getAbsenceDeletesOff()).isTrue());
    }

    @Test
    void deletesByAbsenceTurnedOffListNoWindowAndDeleteNothing() throws Exception {
        page201Gone(status(404));
        ConfluenceChangeGrpcService off = new ConfluenceChangeGrpcService(confluence, null,
                Clock.systemUTC(), RereadRetry.DEFAULTS,
                new ContentInventory.Settings(false, 100, 200, 2_000_000L));

        Watch watch = watch(off, 3);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
        assertThat(fake.requestsTo(PAGES + "/201/footer-comments")).isEmpty();
        assertThat(passes(watch.messages()))
                .allSatisfy(done -> assertThat(done.getAbsenceDeletesOff()).isTrue());
    }

    @Test
    void aSyncOfAnotherAccountStartsTheInventoryAgainWithoutADelete() throws Exception {
        page201Gone(status(404));
        ContentInventory inventory = new ContentInventory(ContentInventory.Settings.DEFAULTS);
        sync(confluence, inventory);
        sync(confluence, inventory);
        assertThat(inventory.suspects("201")).isTrue();
        ConfluenceGrpcService otherAccount = service(ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl()).email("other@pipestream.ai").apiToken("token-9").build());

        List<SyncResponse> third = sync(otherAccount, inventory);

        assertThat(third).filteredOn(SyncResponse::hasChange).noneMatch(m ->
                m.getChange().getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        assertThat(inventory.knows("201")).isFalse();
        assertThat(inventory.knows("200")).isTrue();
    }

    @Test
    void aPassWhoseWindowListingFailsSendsNoDelete() throws Exception {
        page201Gone(status(404));
        from(3, PAGES + "/200/attachments", status(403));

        Watch watch = watch(service, 3);

        assertThat(watch.failure()).as("the third pass fails").isNotNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aPassWhosePageListingFailsAfterItsFirstPageSendsNoDelete() throws Exception {
        page201Gone(status(404));
        from(3, PAGES, FakeConfluenceServer.Stub.json(ConfluenceFixtures.pageListJson("more",
                ConfluenceFixtures.pageJson("200", "100", "Design", OLD))));
        from(3, PAGES + "?cursor=more", status(403));

        Watch watch = watch(service, 3);

        assertThat(watch.failure()).as("the third pass fails").isNotNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aPassWhosePrincipalReadFailsSendsNoDelete() throws Exception {
        page201Gone(status(404));
        // A 200 without results is not a list: the group directory read fails the pass.
        from(3, "/wiki/rest/api/group", FakeConfluenceServer.Stub.json("{}"));

        Watch watch = watch(service, 3);

        assertThat(watch.failure()).as("the third pass fails").isNotNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aTreeListingThatAnswers404KeepsTheItemsBelowIt() throws Exception {
        from(2, PAGES + "/200/direct-children", status(404));
        from(2, "/wiki/api/v2/whiteboards/w1", status(404));
        from(2, "/wiki/api/v2/whiteboards/w2", status(404));
        from(2, "/wiki/api/v2/folders/f1", status(404));

        Watch watch = watch(service, 3);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    @Test
    void aTreeNodeReadThatAnswers404KeepsTheItemsBelowIt() throws Exception {
        from(2, "/wiki/api/v2/folders/f1", status(404));
        from(2, "/wiki/api/v2/whiteboards/w2", status(404));

        Watch watch = watch(service, 3);

        assertThat(watch.failure()).isNull();
        assertThat(deletes(watch.messages())).isEmpty();
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private static String child(String id, String type) {
        return "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"status\":\"current\"}";
    }

    private static String node(String id, String type, String status) {
        return "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"title\":\"" + id
                + "\",\"spaceId\":\"100\",\"status\":\"" + status + "\"}";
    }

    private static List<ConfluenceChange> deletes(List<WatchChangesResponse> messages) {
        return messages.stream().filter(WatchChangesResponse::hasChange)
                .map(WatchChangesResponse::getChange)
                .filter(c -> c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE).toList();
    }

    private static List<PassCompleted> passes(List<WatchChangesResponse> messages) {
        return messages.stream().filter(WatchChangesResponse::hasPassCompleted)
                .map(WatchChangesResponse::getPassCompleted).toList();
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

    /** One incremental Sync with {@code inventory}, as a WatchChanges pass runs it. */
    private List<SyncResponse> sync(ConfluenceGrpcService with, ContentInventory inventory)
            throws Exception {
        List<SyncResponse> out = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        with.sync(SyncRequest.newBuilder()
                .setSinceCursor(Instant.now().minus(Duration.ofMinutes(10)).toString())
                .setCqlChangeStep(true).build(), new StreamObserver<>() {
                    @Override
                    public void onNext(SyncResponse value) {
                        out.add(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        failure.set(t);
                    }

                    @Override
                    public void onCompleted() {
                        // The responses are in out.
                    }
                }, inventory);
        if (failure.get() != null) {
            throw new AssertionError("the Sync failed", failure.get());
        }
        return out;
    }

    /** The messages of a watch and how it failed, if it did. */
    private record Watch(List<WatchChangesResponse> messages, Throwable failure) {
    }

    /** Runs a watch from a cursor until {@code passes} passes completed or it failed. */
    private static Watch watch(ConfluenceChangeGrpcService on, int passes) throws Exception {
        return watch(on, passes, com.google.protobuf.Duration.newBuilder().setNanos(100_000_000)
                .build());
    }

    /** {@link #watch(ConfluenceChangeGrpcService, int)} with another wait between passes. */
    private static Watch watch(ConfluenceChangeGrpcService on, int passes,
            com.google.protobuf.Duration poll) throws Exception {
        WatchChangesRequest request = WatchChangesRequest.newBuilder()
                .setResumeCursor(Instant.now().minus(Duration.ofMinutes(10)).toString())
                .setPollInterval(poll).build();
        BlockingQueue<WatchChangesResponse> messages = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Context.CancellableContext context = Context.current().withCancellation();
        Thread thread = Thread.ofVirtual().start(() -> context.run(() ->
                on.watchChanges(request, new StreamObserver<>() {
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
