package ai.pipestream.confluence;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * What a {@link ConfluenceClient} did while a measurement was open: every request of every
 * caller of the client counts, not only the opener's.
 */
public final class RequestUsage implements AutoCloseable {
    final LongAdder requests = new LongAdder();
    final LongAdder throttled = new LongAdder();
    final LongAdder waitedNanos = new LongAdder();
    final AtomicInteger peakInFlight = new AtomicInteger();

    private final List<RequestUsage> open;

    RequestUsage(List<RequestUsage> open) {
        this.open = open;
    }

    /**
     * The requests sent.
     *
     * @return the number of requests, retries included
     */
    public long requests() {
        return requests.sum();
    }

    /**
     * The requests Confluence answered with 429.
     *
     * @return the number of 429 answers
     */
    public long throttled() {
        return throttled.sum();
    }

    /**
     * The time callers spent waiting for an in-flight slot, a rate token,
     * the end of a 429 pause or a retry backoff, summed over all callers.
     *
     * @return the total wait
     */
    public Duration waited() {
        return Duration.ofNanos(waitedNanos.sum());
    }

    /**
     * The most requests that were in flight at once.
     *
     * @return the peak number of requests in flight
     */
    public int peakInFlight() {
        return peakInFlight.get();
    }

    /** Stops counting; the values read stay as they are. */
    @Override
    public void close() {
        open.remove(this);
    }
}
