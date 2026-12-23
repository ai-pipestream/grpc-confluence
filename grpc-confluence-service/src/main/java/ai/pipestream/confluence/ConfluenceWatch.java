package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.ExtractOptions;
import ai.pipestream.confluence.v1.PassTrigger;
import ai.pipestream.confluence.v1.WatchOptions;
import ai.pipestream.confluence.v1.WatchPassDetail;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SourceEvent;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.server.WatchSource;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.protobuf.StatusProto;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.time.DateTimeException;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;

/**
 * What one WatchChanges call of the connector platform watches: a pass over
 * the crawler, and between passes the events of the connection's Forge
 * queue, each resolved by reading again what it names. An event leaves the
 * queue once the caller has acknowledged the frames it produced. The stream
 * itself is grpc-integration's {@code WatchStream}.
 */
final class ConfluenceWatch implements WatchSource {

    /** Wait between passes when the caller names none. */
    static final Duration DEFAULT_POLL_INTERVAL = Duration.ofMinutes(15);
    /** Wait between reads of the event queue when the options name none. */
    static final Duration DEFAULT_EVENT_INTERVAL = Duration.ofSeconds(15);
    /** How long an acknowledgement waits when the event queue is busy. */
    private static final Duration IDLE_CHECK = Duration.ofSeconds(1);

    private static final System.Logger LOG = System.getLogger(ConfluenceWatch.class.getName());

    /**
     * The site of one connection.
     *
     * @param config the connection's site, credentials and defaults
     * @param client the connection's REST client
     * @param queue the connection's Forge event queue; null when it has none
     */
    record Site(ConfluenceConnectorConfig config, ConfluenceClient client, ForgeEventQueue queue) {
    }

    /** Told of the queue work of a watch. */
    interface QueueListener {

        /** No listener. */
        QueueListener NONE = new QueueListener() {
        };

        /**
         * One read of the queue ended.
         *
         * @param connectionId the watch's connection
         * @param taken the events the read took, oldest first
         * @param lastSequence the sequence of the last frame sent when it ended
         * @param waiting the keys of the events now waiting for the caller's acknowledgement
         */
        default void drained(String connectionId, List<ForgeEventQueue.Queued> taken, long lastSequence,
                Set<String> waiting) {
        }

        /**
         * Events were removed from the queue.
         *
         * @param connectionId the watch's connection
         * @param keys their keys
         */
        default void acknowledged(String connectionId, List<String> keys) {
        }
    }

    /** The failed reads of one queued event, and the earliest time of the next. */
    private record Attempts(int failures, Instant next) {
    }

    private final Site site;
    private final InstantSource clock;
    private final RereadRetry retry;
    private final ConfluenceLimits limits;
    private final ExtractOptions passOptions;
    private final ExtractRequest pass;
    private final ConfluenceExtract extract;
    private final Duration eventInterval;
    private final QueueEvents events;
    private final QueueListener listener;
    /** Events whose frames were sent, by queue key, with the sequence the caller must acknowledge. */
    private final Map<String, Long> pending = new LinkedHashMap<>();
    private final Map<String, Attempts> attempts = new HashMap<>();

    /**
     * Checks an open and prepares its watch.
     *
     * @param open the open frame of the call
     * @param site the site of the open's connection
     * @param clock the time source
     * @param retry when a failed read of a queued event is tried again, and how often
     * @param limits the most pages and blog posts a pass walks at a time, and when an item
     *        Confluence refused is read again
     * @param listener told of each read and acknowledgement of the queue
     */
    ConfluenceWatch(WatchOpen open, Site site, InstantSource clock, RereadRetry retry, ConfluenceLimits limits,
            QueueListener listener) {
        this.site = site;
        this.listener = listener;
        this.clock = clock;
        this.retry = retry;
        this.limits = limits;
        WatchOptions options = options(open);
        this.eventInterval = options.hasEventInterval() ? Duration.ofSeconds(options.getEventInterval().getSeconds(),
                options.getEventInterval().getNanos()) : DEFAULT_EVENT_INTERVAL;
        if (!eventInterval.isPositive()) {
            throw invalid("options.event_interval must be positive");
        }
        this.passOptions = ExtractOptions.newBuilder().addAllSpaceKeys(options.getSpaceKeysList())
                .setBodyFormat(options.getBodyFormat()).setCqlChangeStep(true).build();
        String bodyFormat = ConfluenceExtract.bodyFormat(options.getBodyFormat(), site.config().bodyFormat());
        this.pass = passRequest(open, passOptions);
        this.extract = new ConfluenceExtract(site.config(), site.client(), clock, limits);
        extract.check(pass.toBuilder().addAllSince(open.getSinceList()).build(), passOptions);
        this.events = site.queue() == null ? null : new QueueEvents(open, bodyFormat);
    }

    @Override
    public WatchSource.Events events() {
        return events;
    }

    /** Runs one pass and returns its completion with the trigger and the events still waiting. */
    @Override
    public PassCompleted pass(List<ScopeCursor> since, Trigger trigger, Consumer<ExtractEvent> send,
            BooleanSupplier ended) throws IOException, InterruptedException {
        PassCompleted[] completed = new PassCompleted[1];
        extract.run(pass.toBuilder().addAllSince(since).build(), passOptions, event -> {
            if (!event.hasPassCompleted()) {
                send.accept(event);
                return;
            }
            int waiting;
            synchronized (attempts) {
                waiting = attempts.size();
            }
            completed[0] = event.getPassCompleted().toBuilder()
                    .setDetail(Any.pack(WatchPassDetail.newBuilder().setTrigger(trigger(trigger))
                            .setEventsWaiting(waiting).build()))
                    .build();
        }, ended, events == null ? null : events::updateCoverage);
        return completed[0];
    }

    private static PassTrigger trigger(Trigger trigger) {
        return switch (trigger) {
            case START -> PassTrigger.PASS_TRIGGER_START;
            case TIMER -> PassTrigger.PASS_TRIGGER_TIMER;
            case FULL_INTERVAL -> PassTrigger.PASS_TRIGGER_FULL_INTERVAL;
            case REQUESTED -> throw new IllegalStateException("this watch never requests a pass");
        };
    }

    /** Unpacks the open's options, or the defaults when it carries none. */
    private static WatchOptions options(WatchOpen open) {
        if (!open.hasOptions()) {
            return WatchOptions.getDefaultInstance();
        }
        if (!open.getOptions().is(WatchOptions.class)) {
            throw invalid("options must be a WatchOptions of this connector, not " + open.getOptions().getTypeUrl());
        }
        try {
            return open.getOptions().unpack(WatchOptions.class);
        } catch (InvalidProtocolBufferException e) {
            throw invalid("options does not parse as WatchOptions");
        }
    }

    /** The extract request each pass of the watch runs, without cursors. */
    private static ExtractRequest passRequest(WatchOpen open, ExtractOptions passOptions) {
        return ExtractRequest.newBuilder()
                .setConnection(open.getConnection())
                .addAllScope(open.getScopeList())
                .addAllKinds(open.getKindsList())
                .setMetadataOnly(open.getMetadataOnly())
                .setRunId(open.getRunId())
                .setIncludeSecurity(open.getIncludeSecurity())
                .setOnExpiredCursor(open.getOnExpiredCursor())
                .setOptions(Any.pack(passOptions))
                .build();
    }

    // ======================================================================
    // EVENTS
    // ======================================================================

    /** The event queue of the watched connection. */
    private final class QueueEvents implements WatchSource.Events {

        private final String connectionId;
        private final Set<String> kinds;
        private final boolean security;
        private final boolean metadataOnly;
        private final boolean otherFormat;
        private final ConfluenceConnectorConfig config;
        /** The keys of the spaces the watch covers, as the last pass found them; null until first needed. */
        private Set<String> covered;

        QueueEvents(WatchOpen open, String bodyFormat) {
            this.connectionId = open.getConnection().getConnectionId();
            this.kinds = new LinkedHashSet<>(open.getKindsList());
            this.security = open.getIncludeSecurity();
            this.metadataOnly = open.getMetadataOnly();
            this.otherFormat = !bodyFormat.equals(site.config().bodyFormat());
            this.config = new ConfluenceConnectorConfig(site.config().baseUrl(), site.config().email(),
                    site.config().apiToken(), site.config().spaces(), site.config().pageSize(), bodyFormat,
                    site.config().maxAttachmentBytes(), site.config().apiBaseUrl());
        }

        @Override
        public Duration interval() {
            return eventInterval;
        }

        /** Reuses the scope resolved by the pass instead of doing a second REST lookup. */
        private void updateCoverage(Set<String> keys) {
            this.covered = keys;
        }

        @Override
        public boolean acknowledgeable(long through) {
            return pending.values().stream().anyMatch(last -> last <= through);
        }

        /** Removes from the queue the events whose frames the caller has acknowledged. */
        @Override
        public void acknowledge(long through) throws IOException, InterruptedException {
            List<String> keys = new ArrayList<>();
            pending.forEach((key, last) -> {
                if (last <= through) {
                    keys.add(key);
                }
            });
            if (keys.isEmpty()) {
                return;
            }
            try {
                site.queue().ack(keys);
                keys.forEach(pending::remove);
                listener.acknowledged(connectionId, keys);
            } catch (ForgeEventQueue.Busy e) {
                LOG.log(System.Logger.Level.WARNING, "event queue busy, {0} acknowledged events are removed later: {1}",
                        keys.size(), e.getMessage());
                Thread.sleep(IDLE_CHECK.toMillis());
            }
        }

        /**
         * Takes the oldest queued events and resolves those not sent yet, in
         * order. An event followed in the batch by one of the same type about
         * the same object is not read on its own. A read that fails in a way
         * that may pass leaves the event and every later one in the queue;
         * it is read again after the wait of {@link RereadRetry}, and after
         * its last attempt it is sent on unresolved.
         */
        @Override
        public void drain(WatchSource.Sink sink) throws Exception {
            List<ForgeEventQueue.Queued> batch;
            try {
                batch = site.queue().take(ForgeEventQueue.DEFAULT_TAKE);
            } catch (ForgeEventQueue.Busy e) {
                LOG.log(System.Logger.Level.WARNING, "event queue busy, read again later: {0}", e.getMessage());
                listener.drained(connectionId, List.of(), sink.sequence(), Set.copyOf(pending.keySet()));
                return;
            }
            try {
                resolveBatch(batch, sink);
            } finally {
                listener.drained(connectionId, batch, sink.sequence(), Set.copyOf(pending.keySet()));
            }
        }

        /** Resolves the events of one read of the queue that are not sent yet, in order. */
        private void resolveBatch(List<ForgeEventQueue.Queued> batch, WatchSource.Sink sink) throws Exception {
            Map<String, Integer> last = new HashMap<>();
            Set<String> taken = new HashSet<>();
            for (int i = 0; i < batch.size(); i++) {
                taken.add(batch.get(i).key());
                String key = QueuedEvents.coalesceKey(batch.get(i).event());
                if (key != null && !pending.containsKey(batch.get(i).key())) {
                    last.put(key, i);
                }
            }
            synchronized (attempts) {
                attempts.keySet().retainAll(taken);
            }
            // An event the queue no longer holds was dropped there: nothing is left to acknowledge.
            pending.keySet().retainAll(taken);
            for (int i = 0; i < batch.size(); i++) {
                ForgeEventQueue.Queued queued = batch.get(i);
                if (pending.containsKey(queued.key())) {
                    continue;
                }
                String key = QueuedEvents.coalesceKey(queued.event());
                if (key == null || last.get(key) == i) {
                    Attempts before;
                    synchronized (attempts) {
                        before = attempts.get(queued.key());
                    }
                    Instant now = clock.instant();
                    if (before != null && now.isBefore(before.next())) {
                        return;
                    }
                    try {
                        resolve(queued.event(), sink);
                    } catch (Exception e) {
                        boolean interrupted = Thread.currentThread().isInterrupted();
                        if (interrupted || !QueuedEvents.permanent(e)) {
                            if (interrupted || !QueuedEvents.countsAsAttempt(e)) {
                                throw e;
                            }
                            int failures = before == null ? 1 : before.failures() + 1;
                            if (!retry.exhausted(failures)) {
                                Duration wait = retry.delay(failures);
                                synchronized (attempts) {
                                    attempts.put(queued.key(), new Attempts(failures, plus(now, wait)));
                                }
                                LOG.log(System.Logger.Level.WARNING,
                                        "event {0} not resolved (attempt {1}), read again in {2}: {3}",
                                        queued.event().getEventType(), failures, wait, e.toString());
                                return;
                            }
                        }
                        LOG.log(System.Logger.Level.WARNING, "event {0} sent unresolved: {1}",
                                queued.event().getEventType(), e.toString());
                        sink.send(ExtractEvent.newBuilder().setSourceEvent(SourceEvent.newBuilder()
                                .setEvent(Any.pack(queued.event()))
                                .setUnresolved(StatusProto.fromThrowable(ConnectorErrors.of(e)))).build());
                    }
                }
                synchronized (attempts) {
                    attempts.remove(queued.key());
                }
                pending.put(queued.key(), sink.sequence());
            }
        }

        /** Reads again what one event names and sends it; an event of a space the watch does not cover sends nothing. */
        private void resolve(ConfluenceEvent event, WatchSource.Sink sink) throws Exception {
            if (covered == null) {
                covered = extract.coveredKeys(pass, passOptions);
            }
            if (!covered.isEmpty() && !event.getSpaceKey().isBlank() && !covered.contains(event.getSpaceKey())) {
                return;
            }
            EventSink output = new EventSink(event, sink);
            ConfluenceCrawler crawler = new ConfluenceCrawler(config, site.client(), output, clock,
                    limits.crawlWorkers());
            if (!security) {
                crawler.withoutSecurity();
            }
            EventResolver.resolve(event, crawler, output);
        }

        /** Sends what one event resolves to, each change with the event as its cause. */
        private final class EventSink implements EventResolver.Output {

            private final ConfluenceEvent event;
            private final Any cause;
            private final WatchSource.Sink sink;

            EventSink(ConfluenceEvent event, WatchSource.Sink sink) {
                this.event = event;
                this.cause = Any.pack(event);
                this.sink = sink;
            }

            @Override
            public void emit(ConfluenceChange change) {
                emit(change, Origin.NONE);
            }

            @Override
            public void emit(ConfluenceChange change, Origin origin) {
                Change.Builder sent = ConfluenceExtract.change(connectionId, change, origin, kinds, security,
                        metadataOnly, otherFormat);
                if (sent != null) {
                    deliver(ExtractEvent.newBuilder().setChange(sent.setSource(ChangeSource.CHANGE_SOURCE_EVENT)
                            .setCursor(event.getEventId()).setCause(cause)).build());
                }
            }

            @Override
            public void snapshot(ConfluenceSnapshot snapshot) {
                // A read of one item sweeps no space.
            }

            @Override
            public void unresolved() {
                deliver(ExtractEvent.newBuilder().setSourceEvent(SourceEvent.newBuilder().setEvent(cause)).build());
            }

            /** Sends one frame; a stream that does not take it is not a failed read. */
            private void deliver(ExtractEvent frame) {
                try {
                    sink.send(frame);
                } catch (RuntimeException e) {
                    throw new QueuedEvents.OutsideReadException(e);
                }
            }
        }
    }

    private static Instant plus(Instant instant, Duration wait) {
        try {
            return instant.plus(wait);
        } catch (DateTimeException | ArithmeticException e) {
            return Instant.MAX;
        }
    }
}
