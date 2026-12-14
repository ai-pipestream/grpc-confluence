package ai.pipestream.confluence;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * The request budget one {@link ConfluenceClient} keeps to, the number of
 * content items one crawl walks at a time, how long a catalog connection
 * is kept before the catalog is read again, and how long an action waits
 * for a background task of Confluence.
 *
 * @param maxInFlight the most requests a client has in flight at a time
 *        ({@code CONFLUENCE_MAX_IN_FLIGHT}, default 8); at least 1
 * @param requestsPerSecond the most requests a client starts per second, with
 *        bursts of up to one second's worth
 *        ({@code CONFLUENCE_REQUESTS_PER_SECOND}, default 10); 0 = no rate limit
 * @param crawlWorkers the most pages and blog posts one crawl walks at a time
 *        ({@code CONFLUENCE_CRAWL_WORKERS}, default 16); at least 1
 * @param catalogCache how long a connection read from the catalog, its
 *        credentials included, is used before it is read again
 *        ({@code CONFLUENCE_CATALOG_CACHE_SECONDS}, default 900); zero reads
 *        the catalog on every rpc
 * @param actionTaskWait how long an action whose rpc Confluence runs as a
 *        background task waits for that task to end
 *        ({@code CONFLUENCE_ACTION_TASK_WAIT_SECONDS}, default 600); zero
 *        reads the task once
 */
public record ConfluenceLimits(int maxInFlight, double requestsPerSecond, int crawlWorkers,
        Duration catalogCache, Duration actionTaskWait) {

    /** Environment variable for the most requests in flight per client. */
    public static final String ENV_MAX_IN_FLIGHT = "CONFLUENCE_MAX_IN_FLIGHT";
    /** Environment variable for the most requests started per second per client. */
    public static final String ENV_REQUESTS_PER_SECOND = "CONFLUENCE_REQUESTS_PER_SECOND";
    /** Environment variable for the most content items walked at a time per crawl. */
    public static final String ENV_CRAWL_WORKERS = "CONFLUENCE_CRAWL_WORKERS";
    /** Environment variable for the seconds a catalog connection is kept. */
    public static final String ENV_CATALOG_CACHE_SECONDS = "CONFLUENCE_CATALOG_CACHE_SECONDS";
    /** Environment variable for the seconds an action waits for a background task. */
    public static final String ENV_ACTION_TASK_WAIT_SECONDS = "CONFLUENCE_ACTION_TASK_WAIT_SECONDS";

    /** Default for {@link #ENV_MAX_IN_FLIGHT}. */
    public static final int DEFAULT_MAX_IN_FLIGHT = 8;
    /** Default for {@link #ENV_REQUESTS_PER_SECOND}. */
    public static final double DEFAULT_REQUESTS_PER_SECOND = 10.0;
    /** Default for {@link #ENV_CRAWL_WORKERS}. */
    public static final int DEFAULT_CRAWL_WORKERS = 16;
    /** Default for {@link #ENV_CATALOG_CACHE_SECONDS}: 15 minutes. */
    public static final Duration DEFAULT_CATALOG_CACHE = Duration.ofMinutes(15);
    /** Default for {@link #ENV_ACTION_TASK_WAIT_SECONDS}: 10 minutes. */
    public static final Duration DEFAULT_ACTION_TASK_WAIT = Duration.ofMinutes(10);

    /** The limits used when the environment sets none. */
    public static final ConfluenceLimits DEFAULTS = new ConfluenceLimits(DEFAULT_MAX_IN_FLIGHT,
            DEFAULT_REQUESTS_PER_SECOND, DEFAULT_CRAWL_WORKERS, DEFAULT_CATALOG_CACHE, DEFAULT_ACTION_TASK_WAIT);

    /** Validates the fields. */
    public ConfluenceLimits {
        if (maxInFlight < 1) {
            throw new IllegalArgumentException(ENV_MAX_IN_FLIGHT + " must be at least 1");
        }
        if (!Double.isFinite(requestsPerSecond) || requestsPerSecond < 0) {
            throw new IllegalArgumentException(ENV_REQUESTS_PER_SECOND
                    + " must be 0 (no rate limit) or a positive number");
        }
        if (crawlWorkers < 1) {
            throw new IllegalArgumentException(ENV_CRAWL_WORKERS + " must be at least 1");
        }
        Objects.requireNonNull(catalogCache, "catalogCache");
        if (catalogCache.isNegative()) {
            throw new IllegalArgumentException(ENV_CATALOG_CACHE_SECONDS + " must not be negative");
        }
        Objects.requireNonNull(actionTaskWait, "actionTaskWait");
        if (actionTaskWait.isNegative()) {
            throw new IllegalArgumentException(ENV_ACTION_TASK_WAIT_SECONDS + " must not be negative");
        }
    }

    /**
     * Limits with the default wait for a background task.
     *
     * @param maxInFlight the most requests a client has in flight at a time
     * @param requestsPerSecond the most requests a client starts per second; 0 = no rate limit
     * @param crawlWorkers the most pages and blog posts one crawl walks at a time
     * @param catalogCache how long a catalog connection is kept; zero reads the catalog on every rpc
     */
    public ConfluenceLimits(int maxInFlight, double requestsPerSecond, int crawlWorkers, Duration catalogCache) {
        this(maxInFlight, requestsPerSecond, crawlWorkers, catalogCache, DEFAULT_ACTION_TASK_WAIT);
    }

    /**
     * Limits with the default catalog cache and wait for a background task.
     *
     * @param maxInFlight the most requests a client has in flight at a time
     * @param requestsPerSecond the most requests a client starts per second; 0 = no rate limit
     * @param crawlWorkers the most pages and blog posts one crawl walks at a time
     */
    public ConfluenceLimits(int maxInFlight, double requestsPerSecond, int crawlWorkers) {
        this(maxInFlight, requestsPerSecond, crawlWorkers, DEFAULT_CATALOG_CACHE);
    }

    /**
     * Reads the limits from an environment; an unset or blank variable keeps
     * its default.
     *
     * @param env the environment to read
     * @return the limits
     * @throws IllegalArgumentException when a variable is set to something that is not a valid limit
     */
    public static ConfluenceLimits fromEnvironment(Map<String, String> env) {
        return new ConfluenceLimits(
                parseInt(env, ENV_MAX_IN_FLIGHT, DEFAULT_MAX_IN_FLIGHT),
                parseRate(env.get(ENV_REQUESTS_PER_SECOND)),
                parseInt(env, ENV_CRAWL_WORKERS, DEFAULT_CRAWL_WORKERS),
                Duration.ofSeconds(parseLong(env, ENV_CATALOG_CACHE_SECONDS,
                        DEFAULT_CATALOG_CACHE.toSeconds())),
                Duration.ofSeconds(parseLong(env, ENV_ACTION_TASK_WAIT_SECONDS,
                        DEFAULT_ACTION_TASK_WAIT.toSeconds())));
    }

    /**
     * These limits with the request rate that one request per {@code gap} gives.
     *
     * @param gap the average time between requests; zero or less means no rate limit
     * @return the limits with that rate
     */
    public ConfluenceLimits withRequestGap(Duration gap) {
        double rate = gap.isZero() || gap.isNegative() ? 0.0 : 1e9 / gap.toNanos();
        return new ConfluenceLimits(maxInFlight, rate, crawlWorkers, catalogCache, actionTaskWait);
    }

    /**
     * These limits with another catalog cache time.
     *
     * @param ttl how long a catalog connection is kept; zero reads the catalog on every rpc
     * @return the limits with that cache time
     */
    public ConfluenceLimits withCatalogCache(Duration ttl) {
        return new ConfluenceLimits(maxInFlight, requestsPerSecond, crawlWorkers, ttl, actionTaskWait);
    }

    /**
     * These limits with another wait for a background task.
     *
     * @param wait how long an action waits for a background task of Confluence; zero reads the task once
     * @return the limits with that wait
     */
    public ConfluenceLimits withActionTaskWait(Duration wait) {
        return new ConfluenceLimits(maxInFlight, requestsPerSecond, crawlWorkers, catalogCache, wait);
    }

    private static int parseInt(Map<String, String> env, String name, int fallback) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number (got \"" + value
                    + "\")");
        }
    }

    private static long parseLong(Map<String, String> env, String name, long fallback) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number (got \"" + value
                    + "\")");
        }
    }

    private static double parseRate(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_REQUESTS_PER_SECOND;
        }
        try {
            return Double.parseDouble(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_REQUESTS_PER_SECOND
                    + " must be a number (got \"" + value + "\")");
        }
    }
}
