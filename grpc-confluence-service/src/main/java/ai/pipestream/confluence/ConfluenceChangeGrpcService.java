package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceChangeServiceGrpc;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceEventAction;
import ai.pipestream.confluence.v1.ConfluenceEventObject;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.PassCompleted;
import ai.pipestream.confluence.v1.PassTrigger;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.Group;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.SyncResponse;
import ai.pipestream.confluence.v1.UnresolvedReason;
import ai.pipestream.confluence.v1.WatchChangesRequest;
import ai.pipestream.confluence.v1.WatchChangesResponse;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The continuous Confluence change feed: Sync passes on a timer, and between
 * them the companion Forge app's queued events, each resolved by re-reading
 * the object it names.
 */
public final class ConfluenceChangeGrpcService
        implements ConfluenceChangeServiceGrpc.AsyncService, io.grpc.BindableService {

    /** Wait between Sync passes when a request leaves it unset. */
    static final Duration DEFAULT_POLL_INTERVAL = Duration.ofMinutes(15);
    /** Wait between queue drains when a request leaves it unset. */
    static final Duration DEFAULT_EVENT_INTERVAL = Duration.ofSeconds(15);
    /** How often a waiting stream checks whether its client has gone. */
    private static final Duration CANCEL_CHECK = Duration.ofSeconds(1);
    /** The gRPC codes of a failure that another attempt may not meet. */
    private static final Set<Status.Code> MAY_PASS = EnumSet.of(Status.Code.CANCELLED,
            Status.Code.DEADLINE_EXCEEDED, Status.Code.UNAVAILABLE, Status.Code.RESOURCE_EXHAUSTED,
            Status.Code.ABORTED, Status.Code.UNAUTHENTICATED);

    private static final System.Logger LOG =
            System.getLogger(ConfluenceChangeGrpcService.class.getName());

    private final ConfluenceGrpcService confluence;
    private final ForgeEventQueue queue;
    private final Clock clock;
    private final RereadRetry retry;
    /** Whether streams find deletes by absence, and how their {@link ContentInventory} works. */
    private final ContentInventory.Settings inventorySettings;
    /**
     * What each connection and space scope's streams know to exist, kept
     * after a stream ends so that the next one goes on from it, and dropped
     * after {@link ContentInventory.Settings#idle} with no stream on it.
     */
    private final java.util.Map<String, Kept> inventories = new java.util.HashMap<>();

    /**
     * One scope's inventory.
     *
     * @param inventory what the scope's streams know to exist
     * @param leased whether an open stream uses it
     * @param since when the last stream on it ended; {@code null} while leased
     */
    private record Kept(ContentInventory inventory, boolean leased, Instant since) {
    }
    /** The failed re-reads of each queued event still waiting, by queue key. */
    private final java.util.Map<String, Attempts> attempts =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final AtomicLong drainRequests = new AtomicLong();
    private volatile java.util.function.Consumer<Drain> drainListener = drain -> { };

    /**
     * Creates the service.
     *
     * @param confluence the read service whose Sync each pass runs
     * @param queue the Forge event queue; {@code null} = timer passes only
     * @param clock time source
     */
    ConfluenceChangeGrpcService(ConfluenceGrpcService confluence, ForgeEventQueue queue,
            Clock clock) {
        this(confluence, queue, clock, RereadRetry.DEFAULTS);
    }

    /**
     * Creates the service with an explicit retry policy for failed re-reads.
     *
     * @param confluence the read service whose Sync each pass runs
     * @param queue the Forge event queue; {@code null} = timer passes only
     * @param clock time source
     * @param retry when a failed re-read is tried again, and how often
     */
    ConfluenceChangeGrpcService(ConfluenceGrpcService confluence, ForgeEventQueue queue,
            Clock clock, RereadRetry retry) {
        this(confluence, queue, clock, retry, ContentInventory.Settings.DEFAULTS);
    }

    /**
     * Creates the service with an explicit retry policy and delete window.
     *
     * @param confluence the read service whose Sync each pass runs
     * @param queue the Forge event queue; {@code null} = timer passes only
     * @param clock time source
     * @param retry when a failed re-read is tried again, and how often
     * @param inventorySettings whether streams find deletes by absence, and
     *        the window, read budget and id limit of their {@link ContentInventory}
     */
    ConfluenceChangeGrpcService(ConfluenceGrpcService confluence, ForgeEventQueue queue,
            Clock clock, RereadRetry retry, ContentInventory.Settings inventorySettings) {
        this.confluence = confluence;
        this.queue = queue;
        this.clock = clock;
        this.retry = java.util.Objects.requireNonNull(retry, "retry");
        this.inventorySettings = java.util.Objects.requireNonNull(inventorySettings,
                "inventorySettings");
    }

    /** The failed attempts of one queued event, and the earliest time of the next. */
    private record Attempts(int failures, Instant next) {
    }

    /**
     * Binds the service behind {@link FlowControlInterceptor}.
     *
     * @return the intercepted service definition
     */
    @Override
    public io.grpc.ServerServiceDefinition bindService() {
        return io.grpc.ServerInterceptors.intercept(ConfluenceChangeServiceGrpc.bindService(this),
                new FlowControlInterceptor());
    }

    @Override
    public void watchChanges(WatchChangesRequest request,
            StreamObserver<WatchChangesResponse> observer) {
        Duration poll = request.hasPollInterval() ? duration(request.getPollInterval())
                : DEFAULT_POLL_INTERVAL;
        Duration drain = request.hasEventInterval() ? duration(request.getEventInterval())
                : DEFAULT_EVENT_INTERVAL;
        if (!poll.isPositive() || !drain.isPositive()) {
            observer.onError(Status.INVALID_ARGUMENT
                    .withDescription("poll_interval and event_interval must be positive")
                    .asRuntimeException());
            return;
        }
        Context context = Context.current();
        String scope = inventoryScope(request.getSync());
        ContentInventory inventory = lease(scope);
        boolean ownsLease = inventory != null;
        if (!ownsLease) {
            LOG.log(System.Logger.Level.WARNING, "another WatchChanges stream of connection and "
                    + "spaces {0} is open; this one finds deletes by absence from its own memory, "
                    + "which ends with it", scope);
            inventory = new ContentInventory(inventorySettings);
        }
        Emitter out = new Emitter(observer, request.getResumeCursor().isBlank()
                ? request.getSync().getSinceCursor() : request.getResumeCursor(), inventory);
        try {
            Instant nextPass = request.getSkipInitialPass() ? clock.instant().plus(poll)
                    : clock.instant();
            PassTrigger trigger = PassTrigger.PASS_TRIGGER_START;
            long pass = 0;
            Instant nextDrain = clock.instant();
            long drained = drainRequests.get();
            while (!context.isCancelled()) {
                Instant now = clock.instant();
                if (!now.isBefore(nextPass)) {
                    runPass(request.getSync(), ++pass, trigger, out);
                    trigger = PassTrigger.PASS_TRIGGER_TIMER;
                    nextPass = clock.instant().plus(poll);
                    continue;
                }
                long wanted = drainRequests.get();
                if (queue != null && (!now.isBefore(nextDrain) || wanted != drained)) {
                    drained = wanted;
                    drain(request.getSync(), out);
                    nextDrain = clock.instant().plus(drain);
                    continue;
                }
                Instant wake = queue == null || nextPass.isBefore(nextDrain) ? nextPass : nextDrain;
                long millis = Math.max(1, Math.min(CANCEL_CHECK.toMillis(),
                        Duration.between(now, wake).toMillis()));
                Thread.sleep(millis);
            }
            observer.onCompleted();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            observer.onError(Status.CANCELLED.withDescription("watch interrupted").asRuntimeException());
        } catch (Throwable t) {
            if (!context.isCancelled()) {
                observer.onError(ConfluenceGrpcService.Failure.of(t).toException());
            }
        } finally {
            if (ownsLease) {
                release(scope);
            }
        }
    }

    /**
     * The kept inventory of {@code scope}, now leased to the calling stream;
     * a new one when none is kept; {@code null} when another open stream has
     * the lease. Drops first every inventory no stream has used for longer
     * than {@link ContentInventory.Settings#idle}.
     */
    synchronized ContentInventory lease(String scope) {
        Instant now = clock.instant();
        inventories.values().removeIf(kept -> !kept.leased()
                && Duration.between(kept.since(), now).compareTo(inventorySettings.idle()) > 0);
        Kept kept = inventories.get(scope);
        if (kept != null && kept.leased()) {
            return null;
        }
        ContentInventory inventory = kept == null ? new ContentInventory(inventorySettings)
                : kept.inventory();
        inventories.put(scope, new Kept(inventory, true, null));
        return inventory;
    }

    /** Ends the calling stream's lease on {@code scope}'s inventory. */
    synchronized void release(String scope) {
        Kept kept = inventories.get(scope);
        if (kept != null) {
            inventories.put(scope, new Kept(kept.inventory(), false, clock.instant()));
        }
    }

    /** How many scopes have an inventory kept. */
    synchronized int keptInventories() {
        return inventories.size();
    }

    /** The connection and space scope a stream's inventory belongs to. */
    static String inventoryScope(SyncRequest sync) {
        return sync.getConnectionId() + "|"
                + String.join(",", new java.util.TreeSet<>(sync.getSpaceKeysList()));
    }

    /**
     * One drain of one stream, as told to {@link #onDrain} when it ends.
     *
     * @param taken the events the drain took
     * @param lastSequence the {@code sequence} of the last message the stream
     *        had sent when the drain ended, 0 when it had sent none. The
     *        listener is told from the stream's own thread, ahead of the
     *        messages still on their way to the client: a caller that reads
     *        the stream after a drain waits for this message first.
     */
    record Drain(List<ForgeEventQueue.Queued> taken, long lastSequence) {
    }

    /** Sets what is told each drain, after it ends. */
    void onDrain(java.util.function.Consumer<Drain> listener) {
        this.drainListener = listener;
    }

    /** Makes every open stream drain the event queue once, now. */
    void drainNow() {
        drainRequests.incrementAndGet();
    }

    /** Runs one Sync pass and forwards its events. */
    private void runPass(SyncRequest scope, long pass, PassTrigger trigger, Emitter out)
            throws Throwable {
        Instant started = clock.instant();
        AtomicLong changes = new AtomicLong();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<String> next = new AtomicReference<>();
        String resume = out.cursor();
        confluence.sync(scope.toBuilder().setSinceCursor(resume).setCqlChangeStep(true).build(),
                new StreamObserver<SyncResponse>() {
            @Override
            public void onNext(SyncResponse value) {
                switch (value.getEventCase()) {
                    case CHANGE -> {
                        if (out.firstSend(value.getChange())) {
                            out.change(value.getChange());
                            changes.incrementAndGet();
                        }
                    }
                    case SNAPSHOT -> out.snapshot(value.getSnapshot());
                    case RESUME_CURSOR -> next.set(value.getResumeCursor());
                    default -> {
                        // Nothing else is streamed.
                    }
                }
            }

            @Override
            public void onError(Throwable t) {
                failure.set(t);
            }

            @Override
            public void onCompleted() {
                // The resume cursor arrived in onNext.
            }
        }, out.inventory());
        if (failure.get() != null) {
            throw failure.get();
        }
        if (next.get() != null && !next.get().isBlank()) {
            out.cursor(next.get());
            out.forgetModifiedBefore(next.get());
        }
        ContentInventory inventory = out.inventory();
        out.passCompleted(PassCompleted.newBuilder().setPass(pass).setTrigger(trigger)
                .setChangeCount(changes.get()).setStartedAt(timestamp(started))
                .setCompletedAt(timestamp(clock.instant()))
                .setHeldDeleteCount(inventory.lastHeld())
                .setHeldRepairCount(inventory.pendingRepairs())
                .setAbsenceDeletesOff(!inventory.active()).build());
    }

    /**
     * Takes queued events, resolves them, and acknowledges those handled. An
     * event followed in the same batch by one of the same type about the same
     * object is acknowledged without its own re-read, since the later re-read
     * answers the same state. A re-read that fails the same way on every
     * attempt (see {@link #permanent}) sends the event unresolved and
     * acknowledges it. A re-read that a retry may pass leaves the event and
     * every later one in the queue; the event is tried again after the wait
     * {@link RereadRetry#delay} gives, and after
     * {@link RereadRetry#maxAttempts} failed attempts it is sent unresolved
     * ({@code UNRESOLVED_REASON_RETRIES_EXHAUSTED}) and acknowledged. Until
     * its wait has passed, a drain stops at the event. The attempts are
     * counted in memory, so a restart counts again. A failure outside the
     * re-read (the connection cannot be opened, the stream does not take a
     * message) and an interrupted thread leave the event without counting an
     * attempt.
     *
     * @throws InterruptedException if the thread is interrupted during a
     *         re-read; the events handled before it are acknowledged first
     */
    void drain(SyncRequest scope, Emitter out) throws Exception {
        List<ForgeEventQueue.Queued> batch;
        try {
            batch = queue.take(ForgeEventQueue.DEFAULT_TAKE);
        } catch (ForgeEventQueue.Busy e) {
            LOG.log(System.Logger.Level.WARNING, "event queue busy, retried next drain: {0}",
                    e.getMessage());
            return;
        }
        java.util.Map<String, Integer> last = new java.util.HashMap<>();
        Set<String> taken = new java.util.HashSet<>();
        for (int i = 0; i < batch.size(); i++) {
            taken.add(batch.get(i).key());
            String key = coalesceKey(batch.get(i).event());
            if (key != null) {
                last.put(key, i);
            }
        }
        // An event no longer at the head of the queue was acknowledged or dropped.
        attempts.keySet().retainAll(taken);
        List<String> handled = new ArrayList<>();
        try {
            for (int i = 0; i < batch.size(); i++) {
                ForgeEventQueue.Queued queued = batch.get(i);
                String key = coalesceKey(queued.event());
                if (key == null || last.get(key) == i) {
                    Attempts before = attempts.get(queued.key());
                    Instant now = clock.instant();
                    if (before != null && now.isBefore(before.next())) {
                        break;
                    }
                    try {
                        resolve(scope, queued.event(), out);
                    } catch (Exception e) {
                        UnresolvedReason reason = Thread.currentThread().isInterrupted() ? null
                                : permanent(e);
                        if (reason == null) {
                            if (Thread.currentThread().isInterrupted() || !countsAsAttempt(e)) {
                                throw e;
                            }
                            int failures = before == null ? 1 : before.failures() + 1;
                            if (!retry.exhausted(failures)) {
                                Duration wait = retry.delay(failures);
                                attempts.put(queued.key(), new Attempts(failures, plus(now, wait)));
                                LOG.log(System.Logger.Level.WARNING,
                                        "event {0} about {1} not resolved (attempt {2}), tried "
                                                + "again in {3}: {4}",
                                        queued.event().getEventType(), objectId(queued.event()),
                                        failures, wait, e.toString());
                                return;
                            }
                            reason = UnresolvedReason.UNRESOLVED_REASON_RETRIES_EXHAUSTED;
                        }
                        LOG.log(System.Logger.Level.WARNING,
                                "event {0} about {1} sent unresolved ({2}) and removed from the "
                                        + "queue: {3}",
                                queued.event().getEventType(), objectId(queued.event()), reason,
                                e.toString());
                        out.unresolved(queued.event(), reason);
                    }
                }
                attempts.remove(queued.key());
                handled.add(queued.key());
            }
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            LOG.log(System.Logger.Level.WARNING, "event {0} not resolved, retried next drain: {1}",
                    batch.get(handled.size()).event().getEventType(), e.toString());
        } finally {
            try {
                queue.ack(handled);
            } catch (ForgeEventQueue.Busy e) {
                LOG.log(System.Logger.Level.WARNING,
                        "event queue busy, {0} handled events are taken again next drain: {1}",
                        handled.size(), e.getMessage());
            }
            drainListener.accept(new Drain(List.copyOf(batch), out.sequence()));
        }
    }

    /**
     * Why a failed re-read can never succeed, or {@code null} when a retry may.
     * The failure and its causes are checked from the outside in, and the
     * first one recognised decides. A retry may succeed after an
     * {@link OutsideReadException}, an interruption, a gRPC status in
     * {@link #MAY_PASS}, or an {@link IOException} other than these two: a
     * {@link ConfluenceClient.MalformedResponseException} is unmappable, and a
     * {@link ConfluenceClient.ConfluenceApiException} is rejected when its
     * status is a 4xx other than 401, 408 and 429. When none is recognised, an
     * unchecked failure (a mapped record that fails validation, an id no route
     * takes, a mapper error) is unmappable.
     */
    static UnresolvedReason permanent(Exception failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof OutsideReadException || t instanceof InterruptedException) {
                return null;
            }
            if (t instanceof ConfluenceClient.MalformedResponseException) {
                return UnresolvedReason.UNRESOLVED_REASON_READ_UNMAPPABLE;
            }
            if (t instanceof ConfluenceClient.ConfluenceApiException api) {
                int status = api.status();
                return status >= 400 && status < 500 && status != 401 && status != 408
                        && status != 429 ? UnresolvedReason.UNRESOLVED_REASON_READ_REJECTED : null;
            }
            if (t instanceof IOException || t instanceof StatusRuntimeException grpc
                    && MAY_PASS.contains(grpc.getStatus().getCode())) {
                return null;
            }
        }
        return failure instanceof RuntimeException
                ? UnresolvedReason.UNRESOLVED_REASON_READ_UNMAPPABLE : null;
    }

    /**
     * Whether {@code failure} counts as a failed attempt to re-read an event:
     * not when it, or a cause of it, is an {@link OutsideReadException} or an
     * {@link InterruptedException}.
     */
    static boolean countsAsAttempt(Exception failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof OutsideReadException || t instanceof InterruptedException) {
                return false;
            }
        }
        return true;
    }

    /** {@code instant + wait}, or {@link Instant#MAX} when that is past it. */
    private static Instant plus(Instant instant, Duration wait) {
        try {
            return instant.plus(wait);
        } catch (java.time.DateTimeException | ArithmeticException e) {
            return Instant.MAX;
        }
    }

    /**
     * A failure met while resolving an event that is not a failure of reading
     * or mapping the event's object: the connection could not be opened, or
     * the stream did not take a message.
     */
    static final class OutsideReadException extends RuntimeException {
        @java.io.Serial
        private static final long serialVersionUID = 1L;

        OutsideReadException(RuntimeException cause) {
            super(cause);
        }
    }

    /** Runs {@code call}; an unchecked failure of it is an {@link OutsideReadException}. */
    private static <T> T outsideRead(java.util.function.Supplier<T> call) {
        try {
            return call.get();
        } catch (RuntimeException e) {
            throw new OutsideReadException(e);
        }
    }

    /** The id of the object an event is about: the space of a space event, else the content. */
    private static String objectId(ConfluenceEvent event) {
        return event.getObject()
                == ai.pipestream.confluence.v1.ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_SPACE
                && !event.getSpaceId().isBlank() ? event.getSpaceId() : event.getContentId();
    }

    /** The key under which events of one type about one object coalesce; {@code null} = never. */
    static String coalesceKey(ConfluenceEvent event) {
        String target = objectId(event);
        if (target.isBlank() || event.getEventType().isBlank()) {
            return null;
        }
        // Each label of an item has its own record, so label events coalesce per label.
        String label = event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_LABEL
                ? "|" + event.getLabelId() + "|" + event.getLabelName() : "";
        return event.getEventType() + "|" + target + label;
    }

    /** Sends what one event resolves to; a failure to send is an {@link OutsideReadException}. */
    private static final class EventOutput implements ChangeSink {
        private final SyncRequest scope;
        private final ConfluenceEvent event;
        private final Emitter out;

        EventOutput(SyncRequest scope, ConfluenceEvent event, Emitter out) {
            this.scope = scope;
            this.event = event;
            this.out = out;
        }

        /** Sends {@code change} stamped with the event, without bodies unless the scope asks for them. */
        @Override
        public void emit(ConfluenceChange change) {
            ConfluenceChange stamped = change.toBuilder().setEvent(event).build();
            ConfluenceChange message = scope.getIncludeBodies() ? stamped
                    : ConfluenceGrpcService.stripBodies(stamped);
            send(() -> out.change(message));
        }

        @Override
        public void snapshot(ConfluenceSnapshot snapshot) {
            send(() -> out.snapshot(snapshot));
        }

        /** Sends the event unresolved. */
        void unresolved(UnresolvedReason reason) {
            send(() -> out.unresolved(event, reason));
        }

        private static void send(Runnable message) {
            outsideRead(() -> {
                message.run();
                return null;
            });
        }
    }

    /**
     * Re-reads what one event names and emits it, stamped with the event; skips other spaces.
     * A connection that cannot be opened and a message the stream does not take fail with an
     * {@link OutsideReadException}.
     */
    void resolve(SyncRequest scope, ConfluenceEvent event, Emitter out) throws Exception {
        EventOutput sink = new EventOutput(scope, event, out);
        List<String> spaces = outsideRead(() -> confluence.spaceScope(scope));
        if (!spaces.isEmpty() && !event.getSpaceKey().isBlank()
                && !spaces.contains(event.getSpaceKey())) {
            return;
        }
        String id = event.getContentId();
        boolean gone = event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED
                || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED;
        ConfluenceCrawler crawler = outsideRead(
                () -> confluence.crawler(scope.getConnectionId(), sink));
        String cursor = event.getEventId();
        ChangeSource source = ChangeSource.CHANGE_SOURCE_WEBHOOK;
        switch (event.getObject()) {
            case CONFLUENCE_EVENT_OBJECT_PAGE, CONFLUENCE_EVENT_OBJECT_BLOG_POST -> {
                boolean blog = event.getObject()
                        == ai.pipestream.confluence.v1.ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST;
                if (gone) {
                    sink.emit(delete(blog ? ConfluenceEntity.newBuilder().setEntityId(id)
                            .setBlogPost(BlogPost.newBuilder().setId(id))
                            : ConfluenceEntity.newBuilder().setEntityId(id)
                                    .setPage(Page.newBuilder().setId(id)), cursor));
                } else {
                    rereadOrDelete(() -> crawler.reread(blog, id, source, cursor), sink,
                            blog ? ConfluenceEntity.newBuilder().setEntityId(id)
                                    .setBlogPost(BlogPost.newBuilder().setId(id))
                                    : ConfluenceEntity.newBuilder().setEntityId(id)
                                            .setPage(Page.newBuilder().setId(id)), cursor);
                }
            }
            case CONFLUENCE_EVENT_OBJECT_ATTACHMENT, CONFLUENCE_EVENT_OBJECT_COMMENT,
                    CONFLUENCE_EVENT_OBJECT_LABEL -> {
                boolean attachment = event.getObject()
                        == ai.pipestream.confluence.v1.ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT;
                boolean comment = event.getObject()
                        == ai.pipestream.confluence.v1.ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT;
                String owner = labelOwner(event);
                if (owner != null) {
                    sink.emit(delete(ConfluenceEntity.newBuilder()
                            .setEntityId(owner + "/label/" + event.getLabelId())
                            .setLabel(Label.newBuilder()
                                    .setId(event.getLabelId()).setName(event.getLabelName())),
                            cursor));
                }
                if (gone && attachment) {
                    sink.emit(delete(ConfluenceEntity.newBuilder().setEntityId(id)
                            .setAttachment(Attachment.newBuilder().setId(id)), cursor));
                } else if (gone && comment) {
                    sink.emit(delete(ConfluenceEntity.newBuilder().setEntityId(id)
                            .setComment(Comment.newBuilder().setId(id)), cursor));
                }
                String container = container(event);
                if (container.isBlank()) {
                    sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
                } else {
                    boolean blog = event.getContentType().equals("blogpost")
                            || containerType(event).equals("blogpost");
                    rereadOrDelete(() -> crawler.reread(blog, container, source, cursor), sink,
                            null, cursor);
                }
            }
            case CONFLUENCE_EVENT_OBJECT_SPACE -> {
                String spaceId = event.getSpaceId().isBlank() ? id : event.getSpaceId();
                if (gone) {
                    sink.emit(delete(ConfluenceEntity.newBuilder().setEntityId(spaceId)
                            .setSpace(Space.newBuilder().setId(spaceId)), cursor));
                } else {
                    rereadOrDelete(() -> crawler.rereadSpace(spaceId, source, cursor), sink,
                            ConfluenceEntity.newBuilder().setEntityId(spaceId)
                                    .setSpace(Space.newBuilder().setId(spaceId)), cursor);
                }
            }
            case CONFLUENCE_EVENT_OBJECT_TASK -> {
                String container = container(event);
                if (container.isBlank()) {
                    sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
                } else {
                    boolean blog = containerType(event).equals("blogpost");
                    rereadOrDelete(() -> crawler.reread(blog, container, source, cursor), sink,
                            null, cursor);
                }
            }
            case CONFLUENCE_EVENT_OBJECT_WHITEBOARD, CONFLUENCE_EVENT_OBJECT_DATABASE,
                    CONFLUENCE_EVENT_OBJECT_FOLDER, CONFLUENCE_EVENT_OBJECT_EMBED -> {
                String type = switch (event.getObject()) {
                    case CONFLUENCE_EVENT_OBJECT_WHITEBOARD -> "whiteboard";
                    case CONFLUENCE_EVENT_OBJECT_DATABASE -> "database";
                    case CONFLUENCE_EVENT_OBJECT_FOLDER -> "folder";
                    default -> "embed";
                };
                ConfluenceEntity.Builder item = treeItem(type, id);
                if (id.isBlank()) {
                    sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
                } else if (gone) {
                    sink.emit(delete(item, cursor));
                } else {
                    rereadOrDelete(() -> crawler.rereadTreeItem(type, id, source, cursor), sink,
                            item, cursor);
                }
            }
            case CONFLUENCE_EVENT_OBJECT_GROUP -> {
                ConfluenceEntity.Builder group = ConfluenceEntity.newBuilder().setEntityId(id)
                        .setGroup(Group.newBuilder().setId(id).setName(event.getTitle()));
                if (id.isBlank()) {
                    sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
                } else if (gone) {
                    sink.emit(delete(group, cursor));
                } else {
                    try {
                        crawler.rereadGroup(id, source, cursor);
                    } catch (ConfluenceClient.ConfluenceApiException e) {
                        if (e.status() != 400 && e.status() != 404) {
                            throw e;
                        }
                        sink.emit(delete(group, cursor));
                    }
                }
            }
            default -> sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
        }
    }

    /** An entity naming one whiteboard, database, folder or Smart Link by id. */
    private static ConfluenceEntity.Builder treeItem(String type, String id) {
        ConfluenceEntity.Builder entity = ConfluenceEntity.newBuilder().setEntityId(id);
        return switch (type) {
            case "whiteboard" -> entity.setWhiteboard(
                    ai.pipestream.confluence.v1.Whiteboard.newBuilder().setId(id));
            case "database" -> entity.setDatabase(
                    ai.pipestream.confluence.v1.Database.newBuilder().setId(id));
            case "folder" -> entity.setFolder(ai.pipestream.confluence.v1.Folder.newBuilder().setId(id));
            default -> entity.setSmartLink(ai.pipestream.confluence.v1.SmartLink.newBuilder().setId(id));
        };
    }

    /**
     * The owner prefix ({@code page:<id>} or {@code blogpost:<id>}) of the
     * label record a {@code removed:label} event takes away, as the crawl keys
     * it; {@code null} for any other event, and for a label removed from
     * anything else (the crawl emits labels of pages and blog posts only).
     */
    private static String labelOwner(ConfluenceEvent event) {
        if (event.getObject() != ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_LABEL
                || event.getAction() != ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_REMOVED
                || event.getLabelId().isBlank()) {
            return null;
        }
        String type = containerType(event);
        String id = container(event);
        return id.isBlank() || !(type.equals("page") || type.equals("blogpost")) ? null
                : type + ":" + id;
    }

    /** The page or blog post an attachment, comment or label event belongs to. */
    private static String container(ConfluenceEvent event) {
        if (!event.getContainerId().isBlank()) {
            return event.getContainerId();
        }
        String type = event.getContentType();
        return type.equals("page") || type.equals("blogpost") ? event.getContentId() : "";
    }

    private static String containerType(ConfluenceEvent event) {
        return event.getContainerId().isBlank() ? event.getContentType() : event.getContainerType();
    }

    @FunctionalInterface
    private interface Read {
        void run() throws Exception;
    }

    /** Runs a re-read; a 404 means the object is gone, so emits a delete instead. */
    private static void rereadOrDelete(Read read, ChangeSink sink, ConfluenceEntity.Builder gone,
            String cursor) throws Exception {
        try {
            read.run();
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() != 404 || gone == null) {
                throw e;
            }
            sink.emit(delete(gone, cursor));
        }
    }

    private static ConfluenceChange delete(ConfluenceEntity.Builder entity, String cursor) {
        return ConfluenceChange.newBuilder().setChangeId(UUID.randomUUID().toString())
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(entity.setIngestedAt(timestamp(Instant.now())))
                .setCursor(cursor).setSource(ChangeSource.CHANGE_SOURCE_WEBHOOK)
                .setOccurredAt(timestamp(Instant.now())).build();
    }

    /** Numbers and sends the messages of one stream. */
    static final class Emitter {
        private final StreamObserver<WatchChangesResponse> observer;
        private final AtomicLong sequence = new AtomicLong();
        private volatile String cursor;
        /**
         * The CQL hits this stream sent, by entity id, with the operation
         * and {@code modified_at} of the last one sent. It lives as long as
         * the stream: a new stream starts with none.
         */
        private final Map<String, Sent> modifiedSent = new ConcurrentHashMap<>();

        /** The operation and {@code modified_at} of the last CQL hit sent for an entity. */
        private record Sent(ChangeOperation operation, Timestamp modifiedAt) {
        }

        /** What the stream's sent changes and its passes' listings show to exist. */
        private final ContentInventory inventory;

        Emitter(StreamObserver<WatchChangesResponse> observer, String cursor) {
            this(observer, cursor,
                    new ContentInventory(ContentInventory.Settings.DEFAULTS));
        }

        Emitter(StreamObserver<WatchChangesResponse> observer, String cursor,
                ContentInventory inventory) {
            this.observer = observer;
            this.cursor = cursor;
            this.inventory = inventory;
        }

        /** What this stream knows to exist; its passes find deletes against it. */
        ContentInventory inventory() {
            return inventory;
        }

        String cursor() {
            return cursor;
        }

        void cursor(String next) {
            this.cursor = next;
        }

        void change(ConfluenceChange change) {
            send(WatchChangesResponse.newBuilder().setChange(change));
            inventory.sent(change);
        }

        /**
         * Whether a pass's change is to be sent: false only for a CQL hit
         * (a change with {@code modified_at}) this stream already sent with
         * the same operation and {@code modified_at}, which the overlap of
         * the next pass's cursor finds again. A delete of a hit sent as an
         * upsert is sent, although Confluence reports the same
         * {@code lastModified} for both.
         */
        boolean firstSend(ConfluenceChange change) {
            if (!change.hasModifiedAt()) {
                return true;
            }
            Sent sent = new Sent(change.getOperation(), change.getModifiedAt());
            return !sent.equals(modifiedSent.put(change.getEntity().getEntityId(), sent));
        }

        /**
         * Forgets the CQL hits modified before {@code cursor}: the next pass
         * starts at that cursor and leaves them out.
         */
        void forgetModifiedBefore(String cursor) {
            Timestamp at = ConfluenceMapper.timestamp(cursor);
            if (at == null) {
                return;
            }
            modifiedSent.values().removeIf(sent -> sent.modifiedAt().getSeconds() < at.getSeconds()
                    || sent.modifiedAt().getSeconds() == at.getSeconds()
                            && sent.modifiedAt().getNanos() < at.getNanos());
        }

        void snapshot(ConfluenceSnapshot snapshot) {
            send(WatchChangesResponse.newBuilder().setSnapshot(snapshot));
        }

        void passCompleted(PassCompleted completed) {
            send(WatchChangesResponse.newBuilder().setPassCompleted(completed));
        }

        void unresolved(ConfluenceEvent event, UnresolvedReason reason) {
            send(WatchChangesResponse.newBuilder().setUnresolvedEvent(event)
                    .setUnresolvedReason(reason));
        }

        /** The sequence of the last message sent, 0 before the first. */
        long sequence() {
            return sequence.get();
        }

        private synchronized void send(WatchChangesResponse.Builder message) {
            observer.onNext(message.setSequence(sequence.incrementAndGet()).setResumeCursor(cursor)
                    .build());
        }
    }

    private static Duration duration(com.google.protobuf.Duration value) {
        return Duration.ofSeconds(value.getSeconds(), value.getNanos());
    }

    private static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano())
                .build();
    }
}
