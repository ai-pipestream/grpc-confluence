package ai.pipestream.confluence;

import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchAck;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.concurrent.TimeUnit;

/** One WatchChanges call of the connector platform, as its caller sees it. */
final class WatchCall implements AutoCloseable {

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private final List<WatchChangesResponse> frames = new CopyOnWriteArrayList<>();
    private final CompletableFuture<Status> ended = new CompletableFuture<>();
    private final StreamObserver<WatchChangesRequest> requests;

    private WatchCall(ConnectorServiceGrpc.ConnectorServiceStub connector) {
        this.requests = connector.watchChanges(new StreamObserver<>() {
            @Override
            public void onNext(WatchChangesResponse frame) {
                frames.add(frame);
            }

            @Override
            public void onError(Throwable failure) {
                ended.complete(Status.fromThrowable(failure));
            }

            @Override
            public void onCompleted() {
                ended.complete(Status.OK);
            }
        });
    }

    /**
     * Starts a call without sending a frame.
     *
     * @param connector the connector's streaming stub
     * @return the call
     */
    static WatchCall start(ConnectorServiceGrpc.ConnectorServiceStub connector) {
        return new WatchCall(connector);
    }

    /**
     * Starts a call and opens the feed.
     *
     * @param connector the connector's streaming stub
     * @param open the open frame
     * @return the call
     */
    static WatchCall open(ConnectorServiceGrpc.ConnectorServiceStub connector, WatchOpen open) {
        WatchCall call = new WatchCall(connector);
        call.send(WatchChangesRequest.newBuilder().setOpen(open).build());
        return call;
    }

    /** Sends one frame. */
    void send(WatchChangesRequest frame) {
        requests.onNext(frame);
    }

    /** Acknowledges every frame up to a sequence. */
    void ack(long throughSequence) {
        send(WatchChangesRequest.newBuilder().setAck(WatchAck.newBuilder().setThroughSequence(throughSequence))
                .build());
    }

    /** Half-closes the call. */
    void complete() {
        requests.onCompleted();
    }

    /** The frames received so far. */
    List<WatchChangesResponse> frames() {
        return List.copyOf(frames);
    }

    /** The events of the frames received so far. */
    List<ExtractEvent> events() {
        return frames.stream().map(WatchChangesResponse::getEvent).toList();
    }

    /**
     * Waits until the frames received satisfy a condition.
     *
     * @param what what is waited for, for the failure message
     * @param condition the condition on the frames received so far
     * @return the frames received when the condition held
     */
    List<WatchChangesResponse> await(String what, Predicate<List<WatchChangesResponse>> condition)
            throws InterruptedException {
        return await(what, condition, PATIENCE);
    }

    /**
     * Waits until the frames received satisfy a condition.
     *
     * @param what what is waited for, for the failure message
     * @param condition the condition on the frames received so far
     * @param patience how long to wait at most
     * @return the frames received when the condition held
     */
    List<WatchChangesResponse> await(String what, Predicate<List<WatchChangesResponse>> condition,
            Duration patience) throws InterruptedException {
        long deadline = System.nanoTime() + patience.toNanos();
        while (true) {
            List<WatchChangesResponse> now = frames();
            if (condition.test(now)) {
                return now;
            }
            if (ended.isDone()) {
                throw new AssertionError("the call ended with " + ended.join() + " before " + what);
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no " + what + " within " + patience + "; frames: "
                        + now.stream().map(frame -> frame.getEvent().getEventCase().name()).toList());
            }
            Thread.sleep(10);
        }
    }

    /**
     * Waits for the end of a pass.
     *
     * @param number the pass number
     * @return the frames of that pass, its marker last
     */
    List<WatchChangesResponse> awaitPass(long number) throws InterruptedException {
        return awaitPass(number, PATIENCE);
    }

    /**
     * Waits for the end of a pass.
     *
     * @param number the pass number
     * @param patience how long to wait at most
     * @return the frames of that pass, its marker last
     */
    List<WatchChangesResponse> awaitPass(long number, Duration patience) throws InterruptedException {
        List<WatchChangesResponse> all = await("end of pass " + number, frames -> frames.stream()
                .anyMatch(frame -> frame.getEvent().getPassCompleted().getPass() == number), patience);
        List<WatchChangesResponse> pass = new ArrayList<>();
        for (WatchChangesResponse frame : all) {
            if (frame.getEvent().hasPassCompleted() && frame.getEvent().getPassCompleted().getPass() < number) {
                pass.clear();
                continue;
            }
            pass.add(frame);
            if (frame.getEvent().hasPassCompleted()) {
                break;
            }
        }
        return pass;
    }

    /** The frames of a pass as the responses of an Extract call. */
    static Iterator<ExtractResponse> asExtract(List<WatchChangesResponse> pass) {
        return pass.stream().map(frame -> ExtractResponse.newBuilder().setEvent(frame.getEvent()).build()).iterator();
    }

    /** The cursor of each space of a pass, from its markers. */
    static List<ScopeCursor> cursors(List<WatchChangesResponse> pass) {
        return pass.stream().map(frame -> frame.getEvent().getScopeCompleted())
                .filter(marker -> !marker.getCursor().isEmpty()).map(PassRecorder::cursor).toList();
    }

    /**
     * Waits for the call to end.
     *
     * @return the status it ended with
     */
    Status awaitEnd() throws Exception {
        return ended.get(PATIENCE.toSeconds(), TimeUnit.SECONDS);
    }

    /** The status the call ended with; null while it runs. */
    Status ended() {
        return ended.getNow(null);
    }

    /** Cancels the call when it has not ended. */
    @Override
    public void close() {
        if (!ended.isDone()) {
            try {
                requests.onError(Status.CANCELLED.withDescription("the test is over").asRuntimeException());
            } catch (IllegalStateException e) {
                // Already half-closed.
            }
        }
    }
}
