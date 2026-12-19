package ai.pipestream.confluence;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.concurrent.atomic.AtomicReference;

/** The system time moved ahead by an offset that only grows: a test moves a watch's timers on. */
final class ShiftedClock implements InstantSource {

    private final AtomicReference<Duration> offset = new AtomicReference<>(Duration.ZERO);

    @Override
    public Instant instant() {
        return Instant.now().plus(offset.get());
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
