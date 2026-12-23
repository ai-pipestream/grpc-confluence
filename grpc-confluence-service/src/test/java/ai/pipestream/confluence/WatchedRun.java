package ai.pipestream.confluence;

import ai.pipestream.integration.v1.PassRecorded;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import io.grpc.stub.StreamObserver;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/** The log of a watch run, as the core streams it. */
final class WatchedRun implements StreamObserver<WatchRunResponse> {

    private final String runId;
    private final List<WatchRunResponse> log = new CopyOnWriteArrayList<>();
    private volatile String ended = "";

    /**
     * Creates the log of a run.
     *
     * @param runId the run
     */
    WatchedRun(String runId) {
        this.runId = runId;
    }

    String runId() {
        return runId;
    }

    @Override
    public void onNext(WatchRunResponse entry) {
        log.add(entry);
    }

    @Override
    public void onError(Throwable failure) {
        ended = "the log of the run broke off: " + failure;
    }

    @Override
    public void onCompleted() {
        ended = "the run ended: " + log.getLast().getCompleted().getState();
    }

    /** The passes recorded so far, in order. */
    List<PassRecorded> passes() {
        return log.stream().filter(WatchRunResponse::hasPassRecorded).map(WatchRunResponse::getPassRecorded).toList();
    }

    /**
     * Waits for a pass to be recorded.
     *
     * @param number the pass, from 1
     * @param patience how long to wait at most
     * @return the pass
     */
    PassRecorded pass(int number, Duration patience) throws InterruptedException {
        long deadline = System.nanoTime() + patience.toNanos();
        while (passes().size() < number) {
            if (!ended.isEmpty()) {
                throw new AssertionError(ended + " before pass " + number);
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("pass " + number + " was not recorded within " + patience);
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        return passes().get(number - 1);
    }

    /**
     * The scope markers of a recorded pass, those of every stream it took.
     *
     * @param number the pass, from 1
     * @return the markers, in order
     */
    List<ScopeCompleted> markers(int number) {
        List<ScopeCompleted> markers = new ArrayList<>();
        int passed = 0;
        for (WatchRunResponse entry : log) {
            if (entry.hasPassRecorded()) {
                passed++;
            } else if (passed == number - 1 && entry.getConnector().hasScopeCompleted()) {
                markers.add(entry.getConnector().getScopeCompleted());
            }
        }
        return markers;
    }
}
