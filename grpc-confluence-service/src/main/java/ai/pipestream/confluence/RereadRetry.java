package ai.pipestream.confluence;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * When the change feed tries a failed re-read of a queued event again, and
 * how often before it sends the event unresolved.
 *
 * <p>The wait after the n-th failed attempt is {@code initialDelay * 2^(n-1)},
 * at most {@code maxDelay}. While an event waits, it and every event behind it
 * stay in the queue.</p>
 *
 * @param initialDelay the wait after the first failed attempt
 *        ({@code CONFLUENCE_CHANGE_RETRY_INITIAL_SECONDS}, default 15); at least 1 second
 * @param maxDelay the longest wait between attempts
 *        ({@code CONFLUENCE_CHANGE_RETRY_MAX_DELAY_SECONDS}, default 900); at least
 *        {@code initialDelay}
 * @param maxAttempts the attempts after which the event is sent unresolved
 *        ({@code CONFLUENCE_CHANGE_RETRY_MAX_ATTEMPTS}, default 10); 0 = no limit
 */
public record RereadRetry(Duration initialDelay, Duration maxDelay, int maxAttempts) {

    /** Environment variable for the wait after the first failed attempt, in seconds. */
    public static final String ENV_INITIAL_SECONDS = "CONFLUENCE_CHANGE_RETRY_INITIAL_SECONDS";
    /** Environment variable for the longest wait between attempts, in seconds. */
    public static final String ENV_MAX_DELAY_SECONDS = "CONFLUENCE_CHANGE_RETRY_MAX_DELAY_SECONDS";
    /** Environment variable for the attempts after which an event is sent unresolved. */
    public static final String ENV_MAX_ATTEMPTS = "CONFLUENCE_CHANGE_RETRY_MAX_ATTEMPTS";

    /** Default for {@link #ENV_INITIAL_SECONDS}. */
    public static final Duration DEFAULT_INITIAL_DELAY = Duration.ofSeconds(15);
    /** Default for {@link #ENV_MAX_DELAY_SECONDS}. */
    public static final Duration DEFAULT_MAX_DELAY = Duration.ofMinutes(15);
    /** Default for {@link #ENV_MAX_ATTEMPTS}. */
    public static final int DEFAULT_MAX_ATTEMPTS = 10;

    /** The policy used when the environment sets none. */
    public static final RereadRetry DEFAULTS =
            new RereadRetry(DEFAULT_INITIAL_DELAY, DEFAULT_MAX_DELAY, DEFAULT_MAX_ATTEMPTS);

    /** Validates the fields. */
    public RereadRetry {
        Objects.requireNonNull(initialDelay, "initialDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        if (initialDelay.compareTo(Duration.ofSeconds(1)) < 0) {
            throw new IllegalArgumentException(ENV_INITIAL_SECONDS + " must be at least 1");
        }
        if (maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException(ENV_MAX_DELAY_SECONDS + " must be at least "
                    + ENV_INITIAL_SECONDS);
        }
        if (maxAttempts < 0) {
            throw new IllegalArgumentException(ENV_MAX_ATTEMPTS
                    + " must be 0 (no limit) or a positive number");
        }
    }

    /**
     * Reads the policy from an environment; an unset or blank variable keeps
     * its default.
     *
     * @param env the environment to read
     * @return the policy
     * @throws IllegalArgumentException when a variable is set to something that is not a valid
     *         value; the message names the variable
     */
    public static RereadRetry fromEnvironment(Map<String, String> env) {
        return new RereadRetry(
                Duration.ofSeconds(parseLong(env, ENV_INITIAL_SECONDS,
                        DEFAULT_INITIAL_DELAY.toSeconds(), Long.MIN_VALUE, Long.MAX_VALUE)),
                Duration.ofSeconds(parseLong(env, ENV_MAX_DELAY_SECONDS,
                        DEFAULT_MAX_DELAY.toSeconds(), Long.MIN_VALUE, Long.MAX_VALUE)),
                Math.toIntExact(parseLong(env, ENV_MAX_ATTEMPTS, DEFAULT_MAX_ATTEMPTS,
                        Integer.MIN_VALUE, Integer.MAX_VALUE)));
    }

    /**
     * The wait after {@code failures} failed attempts.
     *
     * @param failures the failed attempts so far; at least 1
     * @return {@code initialDelay * 2^(failures-1)}, at most {@link #maxDelay()}
     */
    public Duration delay(int failures) {
        Duration delay = initialDelay;
        try {
            for (int i = 1; i < failures && delay.compareTo(maxDelay) < 0; i++) {
                delay = delay.multipliedBy(2);
            }
        } catch (ArithmeticException e) {
            return maxDelay;
        }
        return delay.compareTo(maxDelay) > 0 ? maxDelay : delay;
    }

    /**
     * Whether an event whose re-read failed {@code failures} times is sent unresolved.
     *
     * @param failures the failed attempts so far
     * @return {@code true} when {@link #maxAttempts()} is set and reached
     */
    public boolean exhausted(int failures) {
        return maxAttempts > 0 && failures >= maxAttempts;
    }

    private static long parseLong(Map<String, String> env, String name, long fallback, long min,
            long max) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        long parsed;
        try {
            parsed = Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number (got \"" + value
                    + "\")");
        }
        if (parsed < min || parsed > max) {
            throw new IllegalArgumentException(name + " is out of range (got \"" + value + "\")");
        }
        return parsed;
    }
}
