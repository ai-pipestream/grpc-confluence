package ai.pipestream.confluence;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The request budget of one {@link ConfluenceClient}: at most {@code maxInFlight} requests at
 * once, at most {@code requestsPerSecond} started per second, and after a 429 a pause of every
 * caller and a lower rate ({@link RequestRate}). Callers get their turn in arrival order. It counts
 * what the open {@link RequestUsage} measurements see.
 */
final class RequestBudget {

    private static final System.Logger LOG = System.getLogger(RequestBudget.class.getName());

    /** Seconds every caller waits after a 429 that names no {@code Retry-After}. */
    private static final long DEFAULT_THROTTLE_WAIT_SECONDS = 2L;
    /** The longest {@code Retry-After} that is honored, in seconds. */
    private static final long MAX_THROTTLE_WAIT_SECONDS = 60L;
    /** Upper bound of the random time added to a wait, in milliseconds. */
    private static final long JITTER_MILLIS = 500L;

    /** One permit per request that may be in flight. */
    private final Semaphore inFlight;
    /** The request rate limiter; {@code null} when the rate is not limited. */
    private final RequestRate rate;
    /** Held by the caller that waits for its turn; the others queue for it in arrival order. */
    private final ReentrantLock turn = new ReentrantLock(true);
    /** The {@link System#nanoTime()} before which no request is sent, set by a 429. */
    private final AtomicLong pausedUntilNanos = new AtomicLong(System.nanoTime());
    /** Requests being sent now. */
    private final AtomicInteger sending = new AtomicInteger();
    /** The open {@link RequestUsage} measurements. */
    private final CopyOnWriteArrayList<RequestUsage> measurements = new CopyOnWriteArrayList<>();

    /**
     * A budget of {@code limits}.
     *
     * @param limits the most requests in flight and per second
     */
    RequestBudget(ConfluenceLimits limits) {
        this.inFlight = new Semaphore(limits.maxInFlight(), true);
        this.rate = limits.requestsPerSecond() > 0
                ? new RequestRate(limits.requestsPerSecond(), System.nanoTime()) : null;
    }

    /**
     * Starts measuring what this client does.
     *
     * @return the measurement; close it to stop counting
     */
    RequestUsage measure() {
        RequestUsage usage = new RequestUsage(measurements);
        measurements.add(usage);
        return usage;
    }

    /**
     * The in-flight slots no request holds now.
     *
     * @return the free slots; {@code maxInFlight} when the client is idle
     */
    int idleSlots() {
        return inFlight.availablePermits();
    }

    /**
     * The callers waiting for an in-flight slot now.
     *
     * @return an estimate of the number of waiting callers
     */
    int waitingForSlot() {
        return inFlight.getQueueLength();
    }

    /**
     * Sends one request within the budget: takes an in-flight slot, waits
     * out a 429 pause and for a rate token, sends, and frees the slot when
     * {@code handler} has the response. A 429 answer pauses every caller and lowers the rate.
     */
    <T> HttpResponse<T> send(HttpClient http, HttpRequest req, HttpResponse.BodyHandler<T> handler)
            throws IOException, InterruptedException {
        long began = System.nanoTime();
        inFlight.acquire();
        try {
            try {
                awaitTurn();
            } finally {
                waited(System.nanoTime() - began);
            }
            int now = sending.incrementAndGet();
            long sentAfter = rate == null ? 0L : rate.slowdowns();
            try {
                for (RequestUsage usage : measurements) {
                    usage.requests.increment();
                    usage.peakInFlight.accumulateAndGet(now, Math::max);
                }
                HttpResponse<T> response = http.send(req, handler);
                if (response.statusCode() == 429) {
                    pause(response, sentAfter);
                }
                return response;
            } finally {
                sending.decrementAndGet();
            }
        } finally {
            inFlight.release();
        }
    }

    /**
     * Waits until no 429 pause is in force and a rate token was taken, after every caller that
     * came before.
     */
    private void awaitTurn() throws InterruptedException {
        turn.lockInterruptibly();
        try {
            while (true) {
                long now = System.nanoTime();
                long wait = pausedUntilNanos.get() - now;
                if (wait <= 0 && rate != null) {
                    wait = rate.take(now);
                }
                if (wait <= 0) {
                    return;
                }
                Thread.sleep(Duration.ofNanos(wait));
            }
        } finally {
            turn.unlock();
        }
    }

    /**
     * Stops every caller until the {@code Retry-After} of a 429 answer, plus jitter, has passed, and
     * lowers the rate.
     */
    private void pause(HttpResponse<?> throttledResponse, long sentAfter) {
        long named = retryAfter(throttledResponse);
        long seconds = Math.min(named < 0 ? DEFAULT_THROTTLE_WAIT_SECONDS : named,
                MAX_THROTTLE_WAIT_SECONDS);
        long until = System.nanoTime()
                + Duration.ofSeconds(seconds).plusMillis(jitterMillis()).toNanos();
        pausedUntilNanos.accumulateAndGet(until,
                (current, candidate) -> candidate - current > 0 ? candidate : current);
        if (rate != null && rate.slowDown(sentAfter, until)) {
            LOG.log(System.Logger.Level.INFO, "Confluence answered 429: at most {0} requests a second from now, "
                    + "growing back over {1}", rate.perSecond(), RequestRate.RECOVERY);
        }
        for (RequestUsage usage : measurements) {
            usage.throttled.increment();
        }
    }

    void waited(long nanos) {
        for (RequestUsage usage : measurements) {
            usage.waitedNanos.add(nanos);
        }
    }

    static long jitterMillis() {
        return ThreadLocalRandom.current().nextLong(JITTER_MILLIS);
    }

    /** The {@code Retry-After} seconds of a response, or -1 when absent or not a number. */
    static long retryAfter(HttpResponse<?> response) {
        String value = response.headers().firstValue("Retry-After").orElse("").trim();
        try {
            return value.isEmpty() ? -1L : Math.max(-1L, Long.parseLong(value));
        } catch (NumberFormatException e) {
            return -1L;
        }
    }
}
