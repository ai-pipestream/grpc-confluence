package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.WatchOptions;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/**
 * The client end of one connector {@code WatchChanges} call in a test that reads the Forge queue
 * only when told: the call opens without a first pass and with timers far apart, and
 * {@link #drainNow} moves the service's clock to the next read of the queue. Each read is
 * awaited with what it streamed and its acknowledgement upstream, so a step's requests stay in
 * the order a recording holds them.
 */
final class WatchedChanges implements AutoCloseable {

    /** The wait between two reads of the queue; only {@link #drainNow} moves the clock past it. */
    static final Duration EVENT_INTERVAL = Duration.ofHours(1);
    /**
     * The times the watch reads its clock after a read of the queue until it has set the time of
     * the next one and removed the events that sent nothing: a test told of the read earlier
     * could move the clock too soon, or have its acknowledgement joined with theirs.
     */
    private static final int READS_AFTER_DRAIN = 2;
    /** The wait between two passes; no step moves the clock that far. */
    private static final Duration POLL_INTERVAL = Duration.ofDays(3650);

    /** What one watch frame of a queued event holds, in the connector's own terms. */
    record Streamed(ConfluenceChange change, ConfluenceEvent unresolved) {

        boolean hasChange() {
            return change != null;
        }

        ConfluenceChange getChange() {
            return change;
        }

        boolean hasUnresolvedEvent() {
            return unresolved != null;
        }

        ConfluenceEvent getUnresolvedEvent() {
            return unresolved;
        }
    }

    private record Drain(List<ForgeEventQueue.Queued> taken, long lastSequence, Set<String> waiting) {
    }

    private final ShiftedClock clock;
    private final WatchCall call;
    private final Queue<Drain> drains = new ConcurrentLinkedQueue<>();
    private final Set<String> acknowledged = new HashSet<>();
    private int read;

    private WatchedChanges(ConfluenceConnectorGrpcService service, ShiftedClock clock, String connectionId,
            ConnectorServiceGrpc.ConnectorServiceStub connector, WatchOpen open) {
        this.clock = clock;
        service.onQueue(new ConfluenceWatch.QueueListener() {
            @Override
            public void drained(String connection, List<ForgeEventQueue.Queued> taken, long lastSequence,
                    Set<String> waiting) {
                if (connection.equals(connectionId)) {
                    Drain drain = new Drain(List.copyOf(taken), lastSequence, waiting);
                    clock.afterReads(READS_AFTER_DRAIN, () -> drains.add(drain));
                }
            }

            @Override
            public void acknowledged(String connection, List<String> keys) {
                if (connection.equals(connectionId)) {
                    synchronized (acknowledged) {
                        acknowledged.addAll(keys);
                        acknowledged.notifyAll();
                    }
                }
            }
        });
        this.call = WatchCall.open(connector, open);
    }

    /**
     * Opens a watch of some spaces, with security, that reads the queue once when it opens.
     *
     * @param service the connector behind {@code platform}; its clock is {@code clock}
     * @param clock the service's clock
     * @param platform the platform the connection is saved in
     * @param connectionId the connection
     * @param spaceKeys the spaces
     * @return the watch
     */
    static WatchedChanges open(ConfluenceConnectorGrpcService service, ShiftedClock clock, PlatformStack platform,
            String connectionId, List<String> spaceKeys) {
        WatchOpen open = WatchOpen.newBuilder().setConnection(platform.context(connectionId))
                .setIncludeSecurity(true).setSkipInitialPass(true)
                .setPollInterval(duration(POLL_INTERVAL))
                .setOptions(Any.pack(WatchOptions.newBuilder().addAllSpaceKeys(spaceKeys)
                        .setEventInterval(duration(EVENT_INTERVAL)).build()))
                .build();
        return new WatchedChanges(service, clock, connectionId, platform.connectorAsync(), open);
    }

    /** Moves the clock to the next read of the queue. */
    void drainNow() {
        clock.shift(EVENT_INTERVAL);
    }

    /**
     * Waits for the next read of the queue to end, for every frame it sent to arrive, and, once
     * those are acknowledged, for its events to leave the queue.
     *
     * @param wait how long to wait for each
     * @return the events the read took
     * @throws InterruptedException when interrupted
     */
    List<ForgeEventQueue.Queued> awaitDrain(Duration wait) throws InterruptedException {
        call.await("end of a read of the queue", frames -> !drains.isEmpty(), wait);
        Drain drain = drains.remove();
        if (call.ended() != null) {
            throw new AssertionError("the stream failed: " + call.ended());
        }
        if (drain.lastSequence() > 0) {
            call.await("frame " + drain.lastSequence(), frames -> !frames.isEmpty()
                    && frames.getLast().getSequence() >= drain.lastSequence(), wait);
            call.ack(drain.lastSequence());
        }
        long deadline = System.nanoTime() + wait.toNanos();
        synchronized (acknowledged) {
            while (!acknowledged.containsAll(drain.waiting())) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    throw new AssertionError("the events of the read did not leave the queue");
                }
                TimeUnit.NANOSECONDS.timedWait(acknowledged, left);
            }
        }
        return drain.taken();
    }

    /**
     * Moves the frames of queued events that arrived since the last call to {@code into}.
     *
     * @param into receives them, in stream order
     */
    void drainTo(List<Streamed> into) {
        List<WatchChangesResponse> frames = call.frames();
        for (WatchChangesResponse frame : frames.subList(read, frames.size())) {
            ExtractEvent event = frame.getEvent();
            if (event.hasChange() && event.getChange().hasCause()) {
                into.add(new Streamed(change(event.getChange()), null));
            } else if (event.hasSourceEvent()) {
                into.add(new Streamed(null, unpack(event.getSourceEvent().getEvent())));
            }
        }
        read = frames.size();
    }

    /**
     * The status the call ended with.
     *
     * @return the status, or {@code null} while the call is open
     */
    Status error() {
        return call.ended();
    }

    /** Cancels the call. */
    @Override
    public void close() {
        call.close();
    }

    /** One platform change of an event as the Confluence change it was sent from. */
    private static ConfluenceChange change(Change change) {
        ConfluenceEntity.Builder entity = ConfluenceEntity.newBuilder()
                .setEntityId(change.getEntity().getRef().getNativeId());
        if (change.getEntity().hasPayload()) {
            setPayload(entity, change.getEntity().getPayload());
        }
        if (change.getEntity().hasAccess()) {
            entity.setSecurityCompleteness(change.getEntity().getAccess().getCompleteness());
        }
        return ConfluenceChange.newBuilder().setEntity(entity).setCursor(change.getCursor())
                .setOperation(change.getOperation()
                        == ai.pipestream.integration.v1.ChangeOperation.CHANGE_OPERATION_DELETE
                        ? ChangeOperation.CHANGE_OPERATION_DELETE : ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setSource(ChangeSource.CHANGE_SOURCE_WEBHOOK)
                .setEvent(unpack(change.getCause())).build();
    }

    /** Sets the variant of {@code entity} that {@code payload} packs. */
    private static void setPayload(ConfluenceEntity.Builder entity, Any payload) {
        String type = payload.getTypeUrl().substring(payload.getTypeUrl().lastIndexOf('/') + 1);
        for (Descriptors.FieldDescriptor field : ConfluenceEntity.getDescriptor().getFields()) {
            if (field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE
                    && field.getMessageType().getFullName().equals(type)) {
                try {
                    entity.setField(field, entity.newBuilderForField(field).mergeFrom(payload.getValue()).build());
                } catch (InvalidProtocolBufferException e) {
                    throw new AssertionError("the payload of " + type + " does not parse", e);
                }
                return;
            }
        }
        throw new AssertionError("no ConfluenceEntity variant of type " + type);
    }

    private static ConfluenceEvent unpack(Any event) {
        try {
            return event.unpack(ConfluenceEvent.class);
        } catch (InvalidProtocolBufferException e) {
            throw new AssertionError("the cause is no ConfluenceEvent", e);
        }
    }

    private static com.google.protobuf.Duration duration(Duration duration) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(duration.getSeconds())
                .setNanos(duration.getNano()).build();
    }
}
