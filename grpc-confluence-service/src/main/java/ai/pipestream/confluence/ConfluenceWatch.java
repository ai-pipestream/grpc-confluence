package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.ExtractOptions;
import ai.pipestream.confluence.v1.PassTrigger;
import ai.pipestream.confluence.v1.UnresolvedReason;
import ai.pipestream.confluence.v1.WatchOptions;
import ai.pipestream.confluence.v1.WatchPassDetail;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExpiredCursorPolicy;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SourceEvent;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.time.DateTimeException;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;

/**
 * One WatchChanges call of the connector platform: a pass at start and each
 * poll interval, and between passes the events of the connection's Forge
 * queue, each resolved by reading again what it names. An event leaves the
 * queue once the caller has acknowledged the frames it produced.
 */
final class ConfluenceWatch implements StreamObserver<WatchChangesRequest> {

    /** Wait between passes when the caller names none. */
    static final Duration DEFAULT_POLL_INTERVAL = Duration.ofMinutes(15);
    /** Wait between reads of the event queue when the options name none. */
    static final Duration DEFAULT_EVENT_INTERVAL = Duration.ofSeconds(15);
    /** The longest the stream sleeps before it looks at its acks and its caller again. */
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

    /** The failed reads of one queued event, and the earliest time of the next. */
    private record Attempts(int failures, Instant next) {
    }

    private final StreamObserver<WatchChangesResponse> observer;
    private final Function<ConnectionContext, Site> sites;
    private final InstantSource clock;
    private final RereadRetry retry;
    private final int crawlWorkers;
    private final Object wake = new Object();
    private final Object sendLock = new Object();
    private final AtomicLong sequence = new AtomicLong();
    private final AtomicLong acked = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    /** Events whose frames were sent, by queue key, with the sequence the caller must acknowledge. */
    private final Map<String, Long> pending = new LinkedHashMap<>();
    private final Map<String, Attempts> attempts = new HashMap<>();
    /** The cursors the next pass starts from, by scope. */
    private final Map<EntityRef, ScopeCursor> cursors = new LinkedHashMap<>();
    private volatile boolean ended;
    private volatile Thread worker;
    private boolean opened;

    /**
     * Creates the handler of one call.
     *
     * @param observer takes the frames of the call
     * @param sites the site of a connection context; fails with the status of a context it cannot read
     * @param clock the time source
     * @param retry when a failed read of a queued event is tried again, and how often
     * @param crawlWorkers the most pages and blog posts a pass walks at a time
     */
    ConfluenceWatch(StreamObserver<WatchChangesResponse> observer, Function<ConnectionContext, Site> sites,
            InstantSource clock, RereadRetry retry, int crawlWorkers) {
        this.observer = observer;
        this.sites = sites;
        this.clock = clock;
        this.retry = retry;
        this.crawlWorkers = crawlWorkers;
    }

    @Override
    public synchronized void onNext(WatchChangesRequest frame) {
        switch (frame.getFrameCase()) {
            case OPEN -> {
                if (opened) {
                    fail(invalid("open is the first frame and is sent once"));
                    return;
                }
                opened = true;
                worker = Thread.ofVirtual().name("confluence-watch").start(() -> run(frame.getOpen()));
            }
            case ACK -> {
                long through = frame.getAck().getThroughSequence();
                if (!opened || through < 0 || through > sequence.get()) {
                    fail(invalid("an ack follows open and names a sequence this stream has sent"));
                    return;
                }
                acked.accumulateAndGet(through, Math::max);
                wakeUp();
            }
            default -> fail(invalid("a frame is an open or an ack"));
        }
    }

    @Override
    public void onError(Throwable failure) {
        ended = true;
        closed.set(true);
        Thread running = worker;
        if (running != null) {
            running.interrupt();
        }
    }

    @Override
    public void onCompleted() {
        ended = true;
        if (worker == null) {
            complete();
        }
        wakeUp();
    }

    /** Ends the call with a failure, once. */
    private void fail(Throwable failure) {
        ended = true;
        synchronized (sendLock) {
            if (closed.compareAndSet(false, true)) {
                observer.onError(ConnectorErrors.of(failure));
            }
        }
        Thread running = worker;
        if (running != null && running != Thread.currentThread()) {
            running.interrupt();
        }
    }

    private void complete() {
        synchronized (sendLock) {
            if (closed.compareAndSet(false, true)) {
                observer.onCompleted();
            }
        }
    }

    private void wakeUp() {
        synchronized (wake) {
            wake.notifyAll();
        }
    }

    // ======================================================================
    // THE STREAM
    // ======================================================================

    private void run(WatchOpen open) {
        try {
            watch(open);
            complete();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (ended) {
                complete();
            } else {
                fail(Status.CANCELLED.withDescription("the watch was interrupted").asRuntimeException());
            }
        } catch (Throwable t) {
            if (ended) {
                complete();
            } else {
                fail(t);
            }
        }
    }

    private void watch(WatchOpen open) throws Exception {
        WatchOptions options = options(open);
        if (open.getOnExpiredCursor() == ExpiredCursorPolicy.UNRECOGNIZED) {
            throw invalid("on_expired_cursor is a value this connector does not know");
        }
        Duration poll = open.hasPollInterval() ? duration(open.getPollInterval()) : DEFAULT_POLL_INTERVAL;
        Duration eventInterval = options.hasEventInterval() ? duration(options.getEventInterval())
                : DEFAULT_EVENT_INTERVAL;
        Duration fullInterval = open.hasFullPassInterval() ? duration(open.getFullPassInterval()) : null;
        if (!poll.isPositive() || !eventInterval.isPositive() || fullInterval != null && !fullInterval.isPositive()) {
            throw invalid("poll_interval, full_pass_interval and options.event_interval must be positive");
        }
        Site site = sites.apply(open.getConnection());
        ExtractOptions passOptions = ExtractOptions.newBuilder().addAllSpaceKeys(options.getSpaceKeysList())
                .setBodyFormat(options.getBodyFormat()).setCqlChangeStep(true).build();
        String bodyFormat = ConfluenceExtract.bodyFormat(options.getBodyFormat(), site.config().bodyFormat());
        ExtractRequest pass = passRequest(open, passOptions);
        for (ScopeCursor cursor : open.getSinceList()) {
            cursors.put(cursor.getScope(), cursor);
        }
        ConfluenceExtract extract = new ConfluenceExtract(site.config(), site.client(), clock, crawlWorkers);
        extract.check(pass.toBuilder().addAllSince(open.getSinceList()).build(), passOptions);
        Events events = site.queue() == null ? null : new Events(site, open, bodyFormat,
                extract.coveredKeys(pass, passOptions));
        Instant lastFull = open.hasLastFullPassAt() ? Instant.ofEpochSecond(open.getLastFullPassAt().getSeconds(),
                open.getLastFullPassAt().getNanos()) : null;
        Instant nextPass = open.getSkipInitialPass() ? clock.instant().plus(poll) : clock.instant();
        Instant nextDrain = clock.instant();
        boolean atStart = !open.getSkipInitialPass();
        long passes = 0;
        while (!ended) {
            if (events != null) {
                events.acknowledge();
            }
            Instant now = clock.instant();
            if (!now.isBefore(nextPass)) {
                boolean fullDue = fullInterval != null
                        && (lastFull == null || !now.isBefore(lastFull.plus(fullInterval)));
                boolean full = cursors.isEmpty() || fullDue;
                PassTrigger trigger = atStart ? PassTrigger.PASS_TRIGGER_START
                        : fullDue ? PassTrigger.PASS_TRIGGER_FULL_INTERVAL : PassTrigger.PASS_TRIGGER_TIMER;
                atStart = false;
                PassCompleted completed = pass(extract, pass.toBuilder().addAllSince(full ? List.of()
                        : cursors.values()).build(), passOptions, ++passes, trigger);
                if (completed.getFull()) {
                    lastFull = Instant.ofEpochSecond(completed.getCompletedAt().getSeconds(),
                            completed.getCompletedAt().getNanos());
                }
                if (events != null) {
                    events.covered(extract.coveredKeys(pass, passOptions));
                }
                nextPass = clock.instant().plus(poll);
                continue;
            }
            if (events != null && !now.isBefore(nextDrain)) {
                events.drain();
                nextDrain = clock.instant().plus(eventInterval);
                continue;
            }
            Instant next = events == null || nextPass.isBefore(nextDrain) ? nextPass : nextDrain;
            long millis = Math.max(1, Math.min(IDLE_CHECK.toMillis(), Duration.between(now, next).toMillis()));
            synchronized (wake) {
                if (!ended && (events == null || !events.acknowledgeable())) {
                    wake.wait(millis);
                }
            }
        }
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

    /** Runs one pass, sends its frames and keeps its cursors for the next. */
    private PassCompleted pass(ConfluenceExtract extract, ExtractRequest request, ExtractOptions options, long number,
            PassTrigger trigger) throws IOException, InterruptedException {
        PassCompleted[] completed = new PassCompleted[1];
        extract.run(request, options, event -> {
            if (!event.hasPassCompleted()) {
                send(event);
                return;
            }
            int waiting;
            synchronized (attempts) {
                waiting = attempts.size();
            }
            completed[0] = event.getPassCompleted().toBuilder().setPass(number)
                    .setDetail(Any.pack(WatchPassDetail.newBuilder().setTrigger(trigger).setEventsWaiting(waiting)
                            .build()))
                    .build();
            for (ScopeCursor cursor : completed[0].getCursorsList()) {
                cursors.put(cursor.getScope(), cursor);
            }
            send(ExtractEvent.newBuilder().setPassCompleted(completed[0]).build());
        }, () -> ended);
        return completed[0];
    }

    /** Sends one frame under the next sequence. */
    private void send(ExtractEvent event) {
        synchronized (sendLock) {
            if (ended || closed.get()) {
                throw Status.CANCELLED.withDescription("the watch has ended").asRuntimeException();
            }
            observer.onNext(WatchChangesResponse.newBuilder().setEvent(event)
                    .setSequence(sequence.incrementAndGet()).build());
        }
    }

    // ======================================================================
    // EVENTS
    // ======================================================================

    /** The event queue of the watched connection. */
    private final class Events {

        private final Site site;
        private final String connectionId;
        private final Set<String> kinds;
        private final boolean security;
        private final boolean metadataOnly;
        private final boolean otherFormat;
        private final ConfluenceConnectorConfig config;
        private Set<String> covered;

        Events(Site site, WatchOpen open, String bodyFormat, Set<String> covered) {
            this.site = site;
            this.connectionId = open.getConnection().getConnectionId();
            this.kinds = new LinkedHashSet<>(open.getKindsList());
            this.security = open.getIncludeSecurity();
            this.metadataOnly = open.getMetadataOnly();
            this.otherFormat = !bodyFormat.equals(site.config().bodyFormat());
            this.config = new ConfluenceConnectorConfig(site.config().baseUrl(), site.config().email(),
                    site.config().apiToken(), site.config().spaces(), site.config().pageSize(), bodyFormat,
                    site.config().maxAttachmentBytes());
            this.covered = covered;
        }

        /** The keys of the spaces the watch covers, as the last pass found them. */
        void covered(Set<String> keys) {
            this.covered = keys;
        }

        /** Whether an event waits only for an acknowledgement the caller has sent. */
        boolean acknowledgeable() {
            long through = acked.get();
            return pending.values().stream().anyMatch(last -> last <= through);
        }

        /** Removes from the queue the events whose frames the caller has acknowledged. */
        void acknowledge() throws IOException, InterruptedException {
            long through = acked.get();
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
            } catch (ForgeEventQueue.Busy e) {
                LOG.log(System.Logger.Level.WARNING, "event queue busy, {0} acknowledged events are removed later: {1}",
                        keys.size(), e.getMessage());
                synchronized (wake) {
                    wake.wait(IDLE_CHECK.toMillis());
                }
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
        void drain() throws Exception {
            List<ForgeEventQueue.Queued> batch;
            try {
                batch = site.queue().take(ForgeEventQueue.DEFAULT_TAKE);
            } catch (ForgeEventQueue.Busy e) {
                LOG.log(System.Logger.Level.WARNING, "event queue busy, read again later: {0}", e.getMessage());
                return;
            }
            Map<String, Integer> last = new HashMap<>();
            Set<String> taken = new HashSet<>();
            for (int i = 0; i < batch.size(); i++) {
                taken.add(batch.get(i).key());
                String key = ConfluenceChangeGrpcService.coalesceKey(batch.get(i).event());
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
                String key = ConfluenceChangeGrpcService.coalesceKey(queued.event());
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
                        resolve(queued.event());
                    } catch (Exception e) {
                        boolean interrupted = Thread.currentThread().isInterrupted();
                        UnresolvedReason reason = interrupted ? null : ConfluenceChangeGrpcService.permanent(e);
                        if (reason == null) {
                            if (interrupted || !ConfluenceChangeGrpcService.countsAsAttempt(e)) {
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
                        send(ExtractEvent.newBuilder().setSourceEvent(SourceEvent.newBuilder()
                                .setEvent(Any.pack(queued.event()))
                                .setUnresolved(StatusProto.fromThrowable(ConnectorErrors.of(e)))).build());
                    }
                }
                synchronized (attempts) {
                    attempts.remove(queued.key());
                }
                pending.put(queued.key(), sequence.get());
            }
        }

        /** Reads again what one event names and sends it; an event of a space the watch does not cover sends nothing. */
        private void resolve(ConfluenceEvent event) throws Exception {
            if (!covered.isEmpty() && !event.getSpaceKey().isBlank() && !covered.contains(event.getSpaceKey())) {
                return;
            }
            EventSink sink = new EventSink(event);
            ConfluenceCrawler crawler = new ConfluenceCrawler(config, site.client(), sink, clock, crawlWorkers);
            if (!security) {
                crawler.withoutSecurity();
            }
            EventResolver.resolve(event, crawler, sink, true);
        }

        /** Sends what one event resolves to, each change with the event as its cause. */
        private final class EventSink implements EventResolver.Output {

            private final ConfluenceEvent event;
            private final Any cause;

            EventSink(ConfluenceEvent event) {
                this.event = event;
                this.cause = Any.pack(event);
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
            public void unresolved(UnresolvedReason reason) {
                deliver(ExtractEvent.newBuilder().setSourceEvent(SourceEvent.newBuilder().setEvent(cause)).build());
            }

            /** Sends one frame; a stream that does not take it is not a failed read. */
            private void deliver(ExtractEvent frame) {
                try {
                    send(frame);
                } catch (RuntimeException e) {
                    throw new ConfluenceChangeGrpcService.OutsideReadException(e);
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

    private static Duration duration(com.google.protobuf.Duration value) {
        return Duration.ofSeconds(value.getSeconds(), value.getNanos());
    }
}
