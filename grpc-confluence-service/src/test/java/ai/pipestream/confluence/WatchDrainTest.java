package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.server.WatchSource;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What one read of a watch's Forge queue does with an event whose re-read fails. */
class WatchDrainTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String QUEUE = "/x/queue";
    private static final String BY_ID = "/wiki/rest/api/group/by-id";

    private FakeConfluenceServer fake;
    private ConfluenceWatch.Site site;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").pageSize(2).build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        site = new ConfluenceWatch.Site(config, client, new ForgeEventQueue(
                fake.baseUrl().replace("/wiki", "") + QUEUE, "secret", HttpClient.newHttpClient()));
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

    /** The frames one watch sent: refuses a frame {@code refused} matches with {@code failure}. */
    private static final class Frames implements WatchSource.Sink {
        final List<ExtractEvent> sent = new ArrayList<>();
        private final Predicate<ExtractEvent> refused;
        private final RuntimeException failure;
        private final boolean interrupt;

        Frames(Predicate<ExtractEvent> refused, RuntimeException failure, boolean interrupt) {
            this.refused = refused;
            this.failure = failure;
            this.interrupt = interrupt;
        }

        Frames() {
            this(frame -> false, null, false);
        }

        @Override
        public void send(ExtractEvent event) {
            if (refused.test(event)) {
                throw failure;
            }
            sent.add(event);
            if (interrupt) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public long sequence() {
            return sent.size();
        }
    }

    private WatchSource.Events events(RereadRetry retry, InstantSource clock) {
        WatchOpen open = WatchOpen.newBuilder().setConnection(ConnectionContext.newBuilder()
                .setConnectionId("c1")).setIncludeSecurity(true).build();
        return new ConfluenceWatch(open, site, clock, retry, ConfluenceLimits.DEFAULT_CRAWL_WORKERS,
                ConfluenceWatch.QueueListener.NONE).events();
    }

    private WatchSource.Events events() {
        return events(RereadRetry.DEFAULTS, InstantSource.system());
    }

    /** One read of the queue, then the acknowledgement of every frame it sent. */
    private static void drainAndAcknowledge(WatchSource.Events events, Frames frames) throws Exception {
        events.drain(frames);
        events.acknowledge(frames.sequence());
    }

    private static String queued(String key, String groupId) {
        return "{\"key\":\"evt:" + key + "\",\"event\":{\"eventType\":\"avi:confluence:created:group\","
                + "\"group\":{\"id\":\"" + groupId + "\",\"name\":\"" + groupId + "\"}}}";
    }

    /** The keys of every acknowledge request sent. */
    private List<String> acknowledged() throws IOException {
        List<String> keys = new ArrayList<>();
        for (FakeConfluenceServer.RecordedRequest request : fake.requestsTo(QUEUE)) {
            JsonNode body = JSON.readTree(request.body());
            if (body.path("action").asString().equals("ack")) {
                body.path("keys").forEach(key -> keys.add(key.asString()));
            }
        }
        return keys;
    }

    private static String group(ExtractEvent frame) {
        assertThat(frame.hasChange()).as("a change: %s", frame).isTrue();
        return frame.getChange().getEntity().getRef().getNativeId();
    }

    private static ConfluenceEvent unresolved(ExtractEvent frame) {
        assertThat(frame.hasSourceEvent()).as("an unresolved event: %s", frame).isTrue();
        try {
            return frame.getSourceEvent().getEvent().unpack(ConfluenceEvent.class);
        } catch (InvalidProtocolBufferException e) {
            throw new AssertionError(e);
        }
    }

    private static Status.Code code(ExtractEvent frame) {
        return Status.fromCodeValue(frame.getSourceEvent().getUnresolved().getCode()).getCode();
    }

    /** The changes of group records only: a group's members ride along as records of their own. */
    private static List<ExtractEvent> groups(List<ExtractEvent> frames) {
        return frames.stream().filter(frame -> !frame.hasChange()
                || frame.getChange().getEntity().getRef().getKind().equals("group")).toList();
    }

    @Test
    void aReadRejectedForGoodIsSentUnresolvedAndTheQueueMovesOn() throws Exception {
        fake.stub(BY_ID + "?id=g2", new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of()));
        Frames frames = new Frames();

        drainAndAcknowledge(events(), frames);

        List<ExtractEvent> sent = groups(frames.sent);
        assertThat(sent).hasSize(3);
        assertThat(group(sent.get(0))).isEqualTo("g1");
        assertThat(unresolved(sent.get(1)).getContentId()).isEqualTo("g2");
        assertThat(code(sent.get(1))).isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(group(sent.get(2))).isEqualTo("g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void aReadThatMayPassLaterLeavesTheEventAndTheOnesBehindIt() throws Exception {
        fake.stub(BY_ID + "?id=g2", new FakeConfluenceServer.Stub(500, "{}", Map.of()));
        Frames frames = new Frames();

        drainAndAcknowledge(events(), frames);

        assertThat(groups(frames.sent)).singleElement().satisfies(frame -> assertThat(group(frame)).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
    }

    @Test
    void anAnswerThatFailsValidationIsSentUnresolvedAndTheQueueMovesOn() throws Exception {
        fake.stub(BY_ID + "?id=g2", "{\"name\":\"g2\",\"type\":\"group\"}");
        Frames frames = new Frames();

        drainAndAcknowledge(events(), frames);

        List<ExtractEvent> sent = groups(frames.sent);
        assertThat(sent).hasSize(3);
        assertThat(unresolved(sent.get(1)).getContentId()).isEqualTo("g2");
        assertThat(sent.get(1).getSourceEvent().hasUnresolved()).isTrue();
        assertThat(group(sent.get(2))).isEqualTo("g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void anAnswerWhoseIdCannotBeReadOnIsSentUnresolvedAndTheQueueMovesOn() throws Exception {
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"..\",\"name\":\"g2\",\"type\":\"group\"}");
        Frames frames = new Frames();

        drainAndAcknowledge(events(), frames);

        List<ExtractEvent> sent = groups(frames.sent);
        assertThat(sent).hasSize(3);
        assertThat(unresolved(sent.get(1)).getContentId()).isEqualTo("g2");
        assertThat(sent.get(1).getSourceEvent().hasUnresolved()).isTrue();
        assertThat(group(sent.get(2))).isEqualTo("g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void aStreamThatRefusesAFrameEndsTheReadAndLeavesTheEventAndTheOnesBehindIt() throws Exception {
        for (RuntimeException failure : List.of(
                Status.CANCELLED.withDescription("the client cancelled the call").asRuntimeException(),
                new IllegalStateException("call already closed"))) {
            fake.clearRequests();
            WatchSource.Events events = events();
            Frames frames = new Frames(frame -> frame.hasChange()
                    && frame.getChange().getEntity().getRef().getNativeId().equals("g2"), failure, false);

            assertThatThrownBy(() -> events.drain(frames)).as("%s", failure)
                    .isInstanceOf(QueuedEvents.OutsideReadException.class);
            events.acknowledge(frames.sequence());

            assertThat(groups(frames.sent)).as("%s", failure).singleElement()
                    .satisfies(frame -> assertThat(group(frame)).isEqualTo("g1"));
            assertThat(acknowledged()).as("%s", failure).containsExactly("evt:k1");
        }
    }

    @Test
    void aStreamThatRefusesAnUnresolvedEventLeavesItAndTheOnesBehindIt() throws Exception {
        fake.stub(BY_ID + "?id=g2", new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of()));
        WatchSource.Events events = events();
        Frames frames = new Frames(ExtractEvent::hasSourceEvent,
                Status.CANCELLED.withDescription("the client cancelled the call").asRuntimeException(), false);

        assertThatThrownBy(() -> events.drain(frames)).isInstanceOf(io.grpc.StatusRuntimeException.class);
        events.acknowledge(frames.sequence());

        assertThat(groups(frames.sent)).singleElement().satisfies(frame -> assertThat(group(frame)).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
    }

    /** A clock the test moves. */
    private static final class TestClock implements InstantSource {
        private Instant now = Instant.parse("2026-12-01T00:00:00Z");

        @Override
        public Instant instant() {
            return now;
        }

        void advance(Duration step) {
            now = now.plus(step);
        }
    }

    private int readsOf(String groupId) {
        return (int) fake.requestsTo(BY_ID).stream()
                .filter(request -> ("id=" + groupId).equals(request.query())).count();
    }

    @Test
    void aReadThatKeepsFailingWaitsLongerEachTimeAndIsSentUnresolvedAfterTheLastAttempt() throws Exception {
        TestClock clock = new TestClock();
        WatchSource.Events events = events(new RereadRetry(Duration.ofSeconds(15), Duration.ofSeconds(20), 3),
                clock);
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",");
        Frames frames = new Frames();

        drainAndAcknowledge(events, frames);
        assertThat(groups(frames.sent)).singleElement().satisfies(frame -> assertThat(group(frame)).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
        assertThat(readsOf("g2")).isEqualTo(1);
        fake.stub(QUEUE, "{\"events\":[" + queued("k2", "g2") + "," + queued("k3", "g3") + "]}");

        // Before the first wait (15 s) has passed the event is not read again, and nothing behind it is.
        clock.advance(Duration.ofSeconds(14));
        drainAndAcknowledge(events, frames);
        assertThat(readsOf("g2")).isEqualTo(1);
        assertThat(groups(frames.sent)).hasSize(1);

        // Second attempt; the next wait doubles to 30 s but is held to the 20 s maximum.
        clock.advance(Duration.ofSeconds(1));
        drainAndAcknowledge(events, frames);
        assertThat(readsOf("g2")).isEqualTo(2);
        clock.advance(Duration.ofSeconds(19));
        drainAndAcknowledge(events, frames);
        assertThat(readsOf("g2")).isEqualTo(2);
        assertThat(groups(frames.sent)).hasSize(1);

        // The third attempt is the last: the event is sent unresolved and the one behind it delivered.
        clock.advance(Duration.ofSeconds(1));
        drainAndAcknowledge(events, frames);
        assertThat(readsOf("g2")).isEqualTo(3);
        List<ExtractEvent> sent = groups(frames.sent);
        assertThat(sent).hasSize(3);
        assertThat(unresolved(sent.get(1)).getContentId()).isEqualTo("g2");
        assertThat(sent.get(1).getSourceEvent().hasUnresolved()).isTrue();
        assertThat(group(sent.get(2))).isEqualTo("g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void aReadThatPassesOnALaterAttemptIsDeliveredAndNeverSentUnresolved() throws Exception {
        TestClock clock = new TestClock();
        WatchSource.Events events = events(new RereadRetry(Duration.ofSeconds(15), Duration.ofSeconds(60), 2),
                clock);
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",");
        Frames frames = new Frames();

        drainAndAcknowledge(events, frames);
        fake.stub(QUEUE, "{\"events\":[" + queued("k2", "g2") + "," + queued("k3", "g3") + "]}");
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",\"name\":\"g2\",\"type\":\"group\"}");
        clock.advance(Duration.ofSeconds(15));
        drainAndAcknowledge(events, frames);

        assertThat(groups(frames.sent)).extracting(WatchDrainTest::group).containsExactly("g1", "g2", "g3");
        assertThat(acknowledged()).containsExactly("evt:k1", "evt:k2", "evt:k3");
    }

    @Test
    void withNoAttemptLimitAReadIsTriedAgainAtTheMaximumWait() throws Exception {
        TestClock clock = new TestClock();
        WatchSource.Events events = events(new RereadRetry(Duration.ofSeconds(1), Duration.ofSeconds(4), 0), clock);
        fake.stub(BY_ID + "?id=g2", "{\"id\":\"g2\",");
        fake.stub(QUEUE, "{\"events\":[" + queued("k2", "g2") + "]}");
        Frames frames = new Frames();

        for (int attempt = 1; attempt <= 12; attempt++) {
            drainAndAcknowledge(events, frames);
            clock.advance(Duration.ofSeconds(4));
        }

        assertThat(readsOf("g2")).isEqualTo(12);
        assertThat(frames.sent).isEmpty();
        assertThat(acknowledged()).isEmpty();
    }

    @Test
    void aFailureOnAnInterruptedThreadIsNeverSentUnresolved() throws Exception {
        fake.stub(QUEUE, "{\"events\":[" + queued("k1", "g1") + ",{\"key\":\"evt:k2\",\"event\":"
                + "{\"eventType\":\"avi:confluence:updated:page\",\"content\":{\"id\":\"..\","
                + "\"type\":\"page\"}}}," + queued("k3", "g3") + "]}");
        WatchSource.Events events = events();
        Frames frames = new Frames(frame -> false, null, true);

        boolean interrupted;
        try {
            events.drain(frames);
            interrupted = Thread.currentThread().isInterrupted();
        } catch (Exception e) {
            // The failed read ends the drain: on an interrupted thread it is never sent unresolved.
            interrupted = e instanceof InterruptedException || Thread.currentThread().isInterrupted();
        } finally {
            Thread.interrupted();
        }
        events.acknowledge(frames.sequence());

        assertThat(interrupted).isTrue();
        assertThat(frames.sent).noneMatch(ExtractEvent::hasSourceEvent);
        assertThat(groups(frames.sent)).extracting(WatchDrainTest::group).containsExactly("g1");
        assertThat(acknowledged()).doesNotContain("evt:k2", "evt:k3");
    }

    @Test
    void anInterruptedReadEndsTheDrainAndLeavesTheEventAndTheOnesBehindIt() throws Exception {
        // The client waits out the Retry-After, which is where the interrupt lands.
        fake.stub(BY_ID + "?id=g2", new FakeConfluenceServer.Stub(429, "{}", Map.of("Retry-After", "60")));
        WatchSource.Events events = events();
        Frames frames = new Frames();
        AtomicReference<Throwable> ended = new AtomicReference<>();
        Thread drain = Thread.ofVirtual().start(() -> {
            try {
                events.drain(frames);
            } catch (Throwable t) {
                ended.set(t);
            }
        });
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (fake.requests().stream().noneMatch(r -> "id=g2".equals(r.query()))) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(10);
        }

        drain.interrupt();
        drain.join(Duration.ofSeconds(30));
        events.acknowledge(frames.sequence());

        assertThat(drain.isAlive()).isFalse();
        assertThat(ended.get()).isInstanceOf(InterruptedException.class);
        assertThat(groups(frames.sent)).singleElement().satisfies(frame -> assertThat(group(frame)).isEqualTo("g1"));
        assertThat(acknowledged()).containsExactly("evt:k1");
    }

    @Test
    void anEventNoReadCoversIsPassedOnWithoutAFailure() throws Exception {
        fake.stub(QUEUE, """
                {"events":[{"key":"evt:k1","event":{"eventType":"avi:confluence:created:user",
                "user":{"accountId":"a1"}}}]}""");
        Frames frames = new Frames();

        drainAndAcknowledge(events(), frames);

        assertThat(frames.sent).singleElement().satisfies(frame -> {
            assertThat(frame.hasSourceEvent()).isTrue();
            assertThat(frame.getSourceEvent().hasUnresolved()).isFalse();
        });
        assertThat(acknowledged()).containsExactly("evt:k1");
    }
}
