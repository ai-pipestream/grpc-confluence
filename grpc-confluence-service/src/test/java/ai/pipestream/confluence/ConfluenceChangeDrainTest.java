package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.UnresolvedReason;
import ai.pipestream.confluence.v1.WatchChangesResponse;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/** What one drain of the Forge queue does with an event whose re-read fails. */
class ConfluenceChangeDrainTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String QUEUE = "/x/queue";
    private static final String BY_ID = "/wiki/rest/api/group/by-id";

    private FakeConfluenceServer fake;
    private ConfluenceChangeGrpcService service;
    private final List<WatchChangesResponse> sent = new ArrayList<>();
    private ConfluenceChangeGrpcService.Emitter out;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").pageSize(2).build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        service = new ConfluenceChangeGrpcService(new ConfluenceGrpcService(config, client,
                ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES),
                new ForgeEventQueue(fake.baseUrl().replace("/wiki", "") + QUEUE, "secret",
                        HttpClient.newHttpClient()),
                Clock.systemUTC());
        out = emitter(message -> false, null);
        fake.stub(QUEUE, "{\"events\":[" + queued("k1", "g1") + "," + queued("k2", "g2") + ","
                + queued("k3", "g3") + "]}");
        for (String id : List.of("g1", "g2", "g3")) {
            fake.stub(BY_ID + "?id=" + id,
                    "{\"id\":\"" + id + "\",\"name\":\"" + id + "\",\"type\":\"group\"}");
            fake.stub("/wiki/rest/api/group/" + id + "/membersByGroupId",
                    "{\"results\":[],\"start\":0,\"limit\":2,\"size\":0}");
        }
    }

    @AfterEach
    void stop() {
        fake.close();
    }

    /** A stream that records what it is sent and throws {@code failure} for a message {@code refused} matches. */
    private ConfluenceChangeGrpcService.Emitter emitter(Predicate<WatchChangesResponse> refused,
            RuntimeException failure) {
        return new ConfluenceChangeGrpcService.Emitter(new StreamObserver<>() {
            @Override
            public void onNext(WatchChangesResponse value) {
                if (refused.test(value)) {
                    throw failure;
                }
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

    private static String queued(String key, String groupId) {
        return "{\"key\":\"evt:" + key + "\",\"event\":{\"eventType\":\"avi:confluence:created:group\","
                + "\"group\":{\"id\":\"" + groupId + "\",\"name\":\"" + groupId + "\"}}}";
    }

    /** The keys of the one acknowledge request the drain sent; empty when it sent none. */
    private List<String> acknowledged() throws IOException {
        List<String> keys = new ArrayList<>();
        for (FakeConfluenceServer.RecordedRequest request : fake.requestsTo(QUEUE)) {
            JsonNode body = JSON.readTree(request.body());
            if (body.path("action").asText().equals("ack")) {
                body.path("keys").forEach(key -> keys.add(key.asText()));
            }
        }
        return keys;
    }

    @Test
    void aReadRejectedForGoodIsSentUnresolvedAndTheQueueMovesOn() throws Exception {
        fake.stub(BY_ID + "?id=g2", new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of()));

        service.drain(SyncRequest.getDefaultInstance(), out);

        assertThat(sent).hasSize(3);
        assertThat(sent.get(0).getChange().getEntity().getGroup().getId()).isEqualTo("g1");
        assertThat(sent.get(1).getUnresolvedEvent().getContentId()).isEqualTo("g2");
        assertThat(sent.get(1).getUnresolvedReason())
                .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_READ_REJECTED);
        assertThat(sent.get(2).getChange().getEntity().getGroup().getId()).isEqualTo("g3");
        assertThat(sent.get(0).getUnresolvedReason())
                .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_UNSPECIFIED);
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void aReadThatMayPassLaterLeavesTheEventAndTheOnesBehindIt() throws Exception {
        fake.stub(BY_ID + "?id=g2", new FakeConfluenceServer.Stub(500, "{}", Map.of()));

        service.drain(SyncRequest.getDefaultInstance(), out);

        assertThat(sent).singleElement().satisfies(message ->
                assertThat(message.getChange().getEntity().getGroup().getId()).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
    }

    @Test
    void anAnswerThatFailsValidationIsSentUnresolvedAndTheQueueMovesOn() throws Exception {
        fake.stub(BY_ID + "?id=g2", "{\"name\":\"g2\",\"type\":\"group\"}");

        service.drain(SyncRequest.getDefaultInstance(), out);

        assertThat(sent).hasSize(3);
        assertThat(sent.get(0).getChange().getEntity().getGroup().getId()).isEqualTo("g1");
        assertThat(sent.get(1).getUnresolvedEvent().getContentId()).isEqualTo("g2");
        assertThat(sent.get(1).getUnresolvedReason())
                .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_READ_UNMAPPABLE);
        assertThat(sent.get(2).getChange().getEntity().getGroup().getId()).isEqualTo("g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void anAnswerWhoseIdCannotBeReadOnIsSentUnresolvedAndTheQueueMovesOn() throws Exception {
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"..\",\"name\":\"g2\",\"type\":\"group\"}");

        service.drain(SyncRequest.getDefaultInstance(), out);

        assertThat(sent).hasSize(3);
        assertThat(sent.get(0).getChange().getEntity().getGroup().getId()).isEqualTo("g1");
        assertThat(sent.get(1).getUnresolvedEvent().getContentId()).isEqualTo("g2");
        assertThat(sent.get(1).getUnresolvedReason())
                .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_READ_UNMAPPABLE);
        assertThat(sent.get(2).getChange().getEntity().getGroup().getId()).isEqualTo("g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void aStreamThatRefusesAChangeLeavesTheEventAndTheOnesBehindIt() throws Exception {
        for (RuntimeException failure : List.of(
                Status.CANCELLED.withDescription("the client cancelled the call").asRuntimeException(),
                new IllegalStateException("call already closed"))) {
            sent.clear();
            fake.clearRequests();
            ConfluenceChangeGrpcService.Emitter refusing = emitter(message ->
                    message.getChange().getEntity().getGroup().getId().equals("g2"), failure);

            service.drain(SyncRequest.getDefaultInstance(), refusing);

            assertThat(sent).as("%s", failure).singleElement().satisfies(message ->
                    assertThat(message.getChange().getEntity().getGroup().getId()).isEqualTo("g1"));
            assertThat(acknowledged()).as("%s", failure).containsExactly("evt:k1");
        }
    }

    @Test
    void aStreamThatRefusesAnUnresolvedEventLeavesItAndTheOnesBehindIt() throws Exception {
        fake.stub(BY_ID + "?id=g2", new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of()));
        ConfluenceChangeGrpcService.Emitter refusing = emitter(WatchChangesResponse::hasUnresolvedEvent,
                Status.CANCELLED.withDescription("the client cancelled the call").asRuntimeException());

        service.drain(SyncRequest.getDefaultInstance(), refusing);

        assertThat(sent).singleElement().satisfies(message ->
                assertThat(message.getChange().getEntity().getGroup().getId()).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
    }

    /** A clock the test moves. */
    private static final class TestClock extends Clock {
        private Instant now = Instant.parse("2026-12-01T00:00:00Z");

        @Override
        public java.time.ZoneId getZone() {
            return java.time.ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }

        void advance(Duration step) {
            now = now.plus(step);
        }
    }

    /** A service on the same queue with {@code retry} and {@code clock}. */
    private ConfluenceChangeGrpcService retrying(RereadRetry retry, Clock clock) {
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").pageSize(2).build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        return new ConfluenceChangeGrpcService(new ConfluenceGrpcService(config, client,
                ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES),
                new ForgeEventQueue(fake.baseUrl().replace("/wiki", "") + QUEUE, "secret",
                        HttpClient.newHttpClient()),
                clock, retry);
    }

    private int readsOf(String groupId) {
        return (int) fake.requestsTo(BY_ID).stream()
                .filter(request -> ("id=" + groupId).equals(request.query())).count();
    }

    @Test
    void aReadThatKeepsFailingWaitsLongerEachTimeAndIsSentUnresolvedAfterTheLastAttempt()
            throws Exception {
        TestClock clock = new TestClock();
        ConfluenceChangeGrpcService service = retrying(
                new RereadRetry(Duration.ofSeconds(15), Duration.ofSeconds(20), 3), clock);
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",");

        service.drain(SyncRequest.getDefaultInstance(), out);
        assertThat(sent).singleElement().satisfies(message ->
                assertThat(message.getChange().getEntity().getGroup().getId()).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
        assertThat(readsOf("g2")).isEqualTo(1);
        fake.stub(QUEUE, "{\"events\":[" + queued("k2", "g2") + "," + queued("k3", "g3") + "]}");

        // Before the first wait (15 s) has passed the event is not read again, and nothing behind it is.
        clock.advance(Duration.ofSeconds(14));
        service.drain(SyncRequest.getDefaultInstance(), out);
        assertThat(readsOf("g2")).isEqualTo(1);
        assertThat(sent).hasSize(1);

        // Second attempt; the next wait doubles to 30 s but is held to the 20 s maximum.
        clock.advance(Duration.ofSeconds(1));
        service.drain(SyncRequest.getDefaultInstance(), out);
        assertThat(readsOf("g2")).isEqualTo(2);
        clock.advance(Duration.ofSeconds(19));
        service.drain(SyncRequest.getDefaultInstance(), out);
        assertThat(readsOf("g2")).isEqualTo(2);
        assertThat(sent).hasSize(1);

        // The third attempt is the last: the event is sent unresolved and the one behind it delivered.
        clock.advance(Duration.ofSeconds(1));
        service.drain(SyncRequest.getDefaultInstance(), out);
        assertThat(readsOf("g2")).isEqualTo(3);
        assertThat(sent).hasSize(3);
        assertThat(sent.get(1).getUnresolvedEvent().getContentId()).isEqualTo("g2");
        assertThat(sent.get(1).getUnresolvedReason())
                .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_RETRIES_EXHAUSTED);
        assertThat(sent.get(2).getChange().getEntity().getGroup().getId()).isEqualTo("g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void aReadThatPassesOnALaterAttemptIsDeliveredAndNeverSentUnresolved() throws Exception {
        TestClock clock = new TestClock();
        ConfluenceChangeGrpcService service = retrying(
                new RereadRetry(Duration.ofSeconds(15), Duration.ofSeconds(60), 2), clock);
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",");

        service.drain(SyncRequest.getDefaultInstance(), out);
        fake.stub(QUEUE, "{\"events\":[" + queued("k2", "g2") + "," + queued("k3", "g3") + "]}");
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",\"name\":\"g2\",\"type\":\"group\"}");
        clock.advance(Duration.ofSeconds(15));
        service.drain(SyncRequest.getDefaultInstance(), out);

        assertThat(sent).extracting(message -> message.getChange().getEntity().getGroup().getId())
                .containsExactly("g1", "g2", "g3");
        assertThat(sent).allSatisfy(message -> assertThat(message.hasUnresolvedEvent()).isFalse());
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void withNoAttemptLimitAReadIsTriedAgainAtTheMaximumWait() throws Exception {
        TestClock clock = new TestClock();
        ConfluenceChangeGrpcService service = retrying(
                new RereadRetry(Duration.ofSeconds(1), Duration.ofSeconds(4), 0), clock);
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",");
        fake.stub(QUEUE, "{\"events\":[" + queued("k2", "g2") + "]}");

        for (int attempt = 1; attempt <= 12; attempt++) {
            service.drain(SyncRequest.getDefaultInstance(), out);
            clock.advance(Duration.ofSeconds(4));
        }

        assertThat(readsOf("g2")).isEqualTo(12);
        assertThat(sent).isEmpty();
        assertThat(acknowledged()).isEmpty();
    }

    @Test
    void onlyAFailureOfTheReadCountsAsAnAttempt() {
        assertThat(ConfluenceChangeGrpcService.countsAsAttempt(new IOException("reset"))).isTrue();
        assertThat(ConfluenceChangeGrpcService.countsAsAttempt(
                new ConfluenceChangeGrpcService.OutsideReadException(
                        Status.UNAVAILABLE.asRuntimeException()))).isFalse();
        assertThat(ConfluenceChangeGrpcService.countsAsAttempt(
                new IOException(new InterruptedException()))).isFalse();
    }

    @Test
    void aConnectionThatCannotBeOpenedLeavesEveryEvent() throws Exception {
        service.drain(SyncRequest.newBuilder().setConnectionId("not-in-the-catalog").build(), out);

        assertThat(sent).isEmpty();
        assertThat(acknowledged()).isEmpty();
    }

    @Test
    void aFailureOnAnInterruptedThreadIsNeverSentUnresolved() throws Exception {
        fake.stub(QUEUE, "{\"events\":[" + queued("k1", "g1") + ",{\"key\":\"evt:k2\",\"event\":"
                + "{\"eventType\":\"avi:confluence:updated:page\",\"content\":{\"id\":\"..\","
                + "\"type\":\"page\"}}}," + queued("k3", "g3") + "]}");
        ConfluenceChangeGrpcService.Emitter interrupting = new ConfluenceChangeGrpcService.Emitter(
                new StreamObserver<>() {
                    @Override
                    public void onNext(WatchChangesResponse value) {
                        sent.add(value);
                        Thread.currentThread().interrupt();
                    }

                    @Override
                    public void onError(Throwable t) {
                        throw new AssertionError(t);
                    }

                    @Override
                    public void onCompleted() {
                        // Not ended by this test.
                    }
                }, "");

        boolean interrupted;
        try {
            service.drain(SyncRequest.getDefaultInstance(), interrupting);
            interrupted = Thread.currentThread().isInterrupted();
        } catch (InterruptedException e) {
            interrupted = true;
        } finally {
            Thread.interrupted();
        }

        assertThat(interrupted).isTrue();
        assertThat(sent).singleElement().satisfies(message ->
                assertThat(message.getChange().getEntity().getGroup().getId()).isEqualTo("g1"));
        assertThat(acknowledged()).doesNotContain("evt:k2", "evt:k3");
    }

    @Test
    void anInterruptedReadEndsTheDrainAndLeavesTheEventAndTheOnesBehindIt() throws Exception {
        // The client waits out the Retry-After, which is where the interrupt lands.
        fake.stub(BY_ID + "?id=g2",
                new FakeConfluenceServer.Stub(429, "{}", Map.of("Retry-After", "60")));
        AtomicReference<Throwable> ended = new AtomicReference<>();
        Thread drain = Thread.ofVirtual().start(() -> {
            try {
                service.drain(SyncRequest.getDefaultInstance(), out);
            } catch (Throwable t) {
                ended.set(t);
            }
        });
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (fake.requests().stream().noneMatch(r -> r.query().equals("id=g2"))) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(10);
        }

        drain.interrupt();
        drain.join(Duration.ofSeconds(30));

        assertThat(drain.isAlive()).isFalse();
        assertThat(ended.get()).isInstanceOf(InterruptedException.class);
        assertThat(sent).singleElement().satisfies(message ->
                assertThat(message.getChange().getEntity().getGroup().getId()).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
    }

    @Test
    void anEventNoReadCoversSaysSo() throws Exception {
        fake.stub(QUEUE, """
                {"events":[{"key":"evt:k1","event":{"eventType":"avi:confluence:created:user",
                "user":{"accountId":"a1"}}}]}""");

        service.drain(SyncRequest.getDefaultInstance(), out);

        assertThat(sent).singleElement().satisfies(message -> {
            assertThat(message.hasUnresolvedEvent()).isTrue();
            assertThat(message.getUnresolvedReason())
                    .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
        });
        assertThat(acknowledged()).containsExactly("evt:k1");
    }

    @Test
    void onlyAnswersARetryCannotChangeArePermanent() {
        for (int status : List.of(400, 403, 404, 409, 410, 422)) {
            assertThat(ConfluenceChangeGrpcService.permanent(
                    new ConfluenceClient.ConfluenceApiException(status, "{}"))).as("HTTP %s", status)
                    .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_READ_REJECTED);
        }
        for (int status : List.of(401, 408, 429, 500, 502, 503)) {
            assertThat(ConfluenceChangeGrpcService.permanent(
                    new ConfluenceClient.ConfluenceApiException(status, "{}"))).as("HTTP %s", status)
                    .isNull();
        }
        assertThat(ConfluenceChangeGrpcService.permanent(
                ConfluenceClient.MalformedResponseException.missing("/rest/api/group", "id",
                        JSON.createObjectNode())))
                .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_READ_UNMAPPABLE);
        assertThat(ConfluenceChangeGrpcService.permanent(new IOException("connection reset")))
                .isNull();
    }

    @Test
    void anUncheckedFailureOfTheReadIsUnmappable() {
        for (RuntimeException failure : List.of(
                new NullPointerException("node"),
                new IllegalArgumentException("no owner route for CONTENT_TYPE_UNSPECIFIED"),
                new IllegalStateException("unexpected enum value"),
                new ConfluenceClient.UnsafePathException("an id in the route is a dot segment"),
                Status.FAILED_PRECONDITION.withDescription("confluence validation failed")
                        .asRuntimeException(),
                new IllegalStateException(ConfluenceClient.MalformedResponseException.missing(
                        "/rest/api/group", "id", JSON.createObjectNode())))) {
            assertThat(ConfluenceChangeGrpcService.permanent(failure)).as("%s", failure)
                    .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_READ_UNMAPPABLE);
        }
        assertThat(ConfluenceChangeGrpcService.permanent(new UncheckedIOException(
                new ConfluenceClient.ConfluenceApiException(403, "{}"))))
                .isEqualTo(UnresolvedReason.UNRESOLVED_REASON_READ_REJECTED);
    }

    @Test
    void aFailureARetryMayNotMeetIsNotPermanent() {
        List<Exception> failures = new ArrayList<>(List.of(
                new HttpTimeoutException("request timed out"),
                new UncheckedIOException(new IOException("connection reset")),
                new UncheckedIOException(new ConfluenceClient.ConfluenceApiException(500, "{}")),
                new CompletionException(new HttpTimeoutException("request timed out")),
                new InterruptedException("interrupted"),
                new IllegalStateException(new InterruptedException("interrupted")),
                new ConfluenceChangeGrpcService.OutsideReadException(new NullPointerException("node")),
                new ConfluenceChangeGrpcService.OutsideReadException(Status.FAILED_PRECONDITION
                        .withDescription("ConnectionService is not configured").asRuntimeException()),
                new ForgeEventQueue.Busy("the Forge event queue answered HTTP 503"),
                new Exception("checked")));
        for (Status.Code code : List.of(Status.Code.CANCELLED, Status.Code.DEADLINE_EXCEEDED,
                Status.Code.UNAVAILABLE, Status.Code.RESOURCE_EXHAUSTED, Status.Code.ABORTED,
                Status.Code.UNAUTHENTICATED)) {
            failures.add(code.toStatus().asRuntimeException());
        }
        for (Exception failure : failures) {
            assertThat(ConfluenceChangeGrpcService.permanent(failure)).as("%s", failure).isNull();
        }
    }
}
