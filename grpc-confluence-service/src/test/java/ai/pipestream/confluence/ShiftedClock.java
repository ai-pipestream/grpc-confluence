package ai.pipestream.confluence;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.concurrent.atomic.AtomicReference;

/** The system time moved ahead by an offset that only grows: a test moves a watch's timers on. */
final class ShiftedClock implements InstantSource {

    private record Awaited(int reads, Runnable action) {
    }

    private final AtomicReference<Duration> offset = new AtomicReference<>(Duration.ZERO);
    private final ThreadLocal<Awaited> awaited = new ThreadLocal<>();

    @Override
    public Instant instant() {
        Instant now = Instant.now().plus(offset.get());
        Awaited waiting = awaited.get();
        if (waiting != null) {
            if (waiting.reads() > 1) {
                awaited.set(new Awaited(waiting.reads() - 1, waiting.action()));
            } else {
                awaited.remove();
                waiting.action().run();
            }
        }
        return now;
    }

    /**
     * Runs an action on the calling thread once that thread has read the time some more times.
     * A shift the action leads to does not change the time those reads answer.
     *
     * @param reads how many reads
     * @param action what to run
     */
    void afterReads(int reads, Runnable action) {
        awaited.set(new Awaited(reads, action));
    }

    /**
     * Moves the time ahead.
     *
     * @param by how far
     */
    void shift(Duration by) {
        offset.accumulateAndGet(by, Duration::plus);
    }
}
