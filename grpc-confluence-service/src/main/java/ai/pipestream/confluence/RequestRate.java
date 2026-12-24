package ai.pipestream.confluence;

import java.time.Duration;

/**
 * The rate at which a client may start requests: a token bucket that holds at most one second's worth of
 * tokens. A 429 halves the rate, down to one request a second or the configured rate if that is lower, and the
 * rate grows back to the configured one at a steady pace. Times are {@link System#nanoTime()} values.
 */
final class RequestRate {

    /** How long the rate takes to grow from nothing to the configured one. */
    static final Duration RECOVERY = Duration.ofMinutes(5);
    /** The rate a 429 does not go below, in requests a second. */
    private static final double SLOWEST = 1.0;
    private static final double NANOS = 1e9;

    private final double configured;
    private double rate;
    private double tokens;
    private long refilledNanos;
    private long slowdowns;

    /**
     * A full bucket.
     *
     * @param perSecond the configured rate, in requests a second
     * @param now the time
     */
    RequestRate(double perSecond, long now) {
        this.configured = perSecond;
        this.rate = perSecond;
        this.tokens = capacity();
        this.refilledNanos = now;
    }

    /**
     * Takes one token.
     *
     * @param now the time
     * @return 0 when a token was taken, else the nanoseconds until one is there
     */
    synchronized long take(long now) {
        long elapsed = now - refilledNanos;
        if (elapsed > 0) {
            rate = Math.min(configured, rate + configured * elapsed / RECOVERY.toNanos());
            tokens = Math.min(capacity(), tokens + elapsed * rate / NANOS);
            refilledNanos = now;
        }
        if (elapsed >= 0 && tokens >= 1.0) {
            tokens -= 1.0;
            return 0L;
        }
        return Math.max(0L, -elapsed) + Math.max(1L, (long) Math.ceil((1.0 - tokens) * NANOS / rate));
    }

    /**
     * How often the rate was lowered.
     *
     * @return the count; a request keeps it from before it is sent and hands it to {@link #slowDown}
     */
    synchronized long slowdowns() {
        return slowdowns;
    }

    /**
     * Empties the bucket after a 429 and lowers the rate, once for all requests that were in flight together.
     *
     * @param sentAfter what {@link #slowdowns} was when the request was sent
     * @param untilNanos the end of the pause, from which on the bucket fills again
     * @return true when the rate was lowered
     */
    synchronized boolean slowDown(long sentAfter, long untilNanos) {
        tokens = 0.0;
        if (untilNanos - refilledNanos > 0) {
            refilledNanos = untilNanos;
        }
        if (sentAfter != slowdowns) {
            return false;
        }
        slowdowns++;
        rate = Math.min(rate, Math.max(rate / 2, SLOWEST));
        return true;
    }

    /**
     * The rate in force.
     *
     * @return the requests a second, at most the configured rate
     */
    synchronized double perSecond() {
        return rate;
    }

    /** One second's worth of tokens, and at least the one a request takes. */
    private double capacity() {
        return Math.max(1.0, rate);
    }
}
