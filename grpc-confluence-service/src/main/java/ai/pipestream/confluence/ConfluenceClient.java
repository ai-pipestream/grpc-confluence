package ai.pipestream.confluence;

import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.StreamWriteConstraints;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.cfg.JsonNodeFeature;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * A thin authorized client for the Confluence Cloud REST API: JSON in, JSON
 * out, basic auth from the account email plus API token, and the service's
 * throttling contract honored. No Atlassian SDK: the crawler needs a
 * handful of read routes, and the whole client stays inspectable.
 *
 * <p>One client holds one request budget ({@link ConfluenceLimits}), shared
 * by every thread that calls it: at most {@code maxInFlight} requests are in
 * flight, a token bucket caps the requests started per second, and a 429
 * answer stops every caller until its {@code Retry-After} (plus jitter) has
 * passed, after which the throttled request is retried. An in-flight slot is
 * held until the response headers arrive, and through the body unless the
 * body is handed back as a stream.</p>
 *
 * <p>All calls are blocking and virtual-thread friendly: run them on virtual
 * threads and the waits park instead of pinning.</p>
 */
public final class ConfluenceClient implements AutoCloseable {

    /** A Confluence API error, carrying the service's status and raw body. */
    public static final class ConfluenceApiException extends IOException {
        /** Serialization identifier. */
        @java.io.Serial
        private static final long serialVersionUID = 1L;

        /** HTTP status of the failing response. */
        private final int status;
        /** Raw error response body. */
        private final String body;
        /** Seconds of the response's {@code Retry-After}, or -1. */
        private final long retryAfterSeconds;

        ConfluenceApiException(int status, String body) {
            this(status, body, -1L);
        }

        ConfluenceApiException(int status, String body, long retryAfterSeconds) {
            this("Confluence " + status + ": " + abbreviate(body), status, body, retryAfterSeconds);
        }

        private ConfluenceApiException(String message, int status, String body,
                long retryAfterSeconds) {
            super(message);
            this.status = status;
            this.body = body == null ? "" : body;
            this.retryAfterSeconds = retryAfterSeconds;
        }

        /**
         * This failure with the read it broke named in the message, for a
         * caller that fails a whole crawl on it.
         *
         * @param what what was being read, for example {@code direct children}
         * @param path the request path
         * @return a copy with the same status, body and retry delay
         */
        ConfluenceApiException reading(String what, String path) {
            ConfluenceApiException named = new ConfluenceApiException(
                    "Confluence " + status + " reading " + what + " at " + path + ": "
                            + abbreviate(body),
                    status, body, retryAfterSeconds);
            named.initCause(this);
            return named;
        }

        /**
         * The seconds the failing response asked the caller to wait.
         *
         * @return the {@code Retry-After} seconds, or -1 when the response named none
         */
        public long retryAfterSeconds() {
            return retryAfterSeconds;
        }

        /**
         * The HTTP status of the failing response.
         *
         * @return the status code
         */
        public int status() {
            return status;
        }

        /**
         * The raw error response body.
         *
         * @return the body, empty when the service sent none
         */
        public String body() {
            return body;
        }

        private static String abbreviate(String body) {
            if (body == null) {
                return "";
            }
            String oneLine = body.replace('\n', ' ').trim();
            return oneLine.length() <= 200 ? oneLine : oneLine.substring(0, 200) + "...";
        }
    }

    /**
     * Deepest JSON nesting read from or written to Confluence and the Forge
     * app: 1000 levels, the Jackson 2 default the service was built and
     * recorded against. Jackson 3 lowers its default to 500 for both reading
     * and writing. Content property values are arbitrary app JSON mapped at
     * every depth, and one value past the limit fails the whole response
     * (the read throws an {@link IOException}), so the limit keeps its
     * Jackson 2 value.
     */
    static final int MAX_JSON_DEPTH = 1000;

    /** JSON factory with the read and write nesting limit, shared by every mapper on the wire. */
    static final JsonFactory JSON_FACTORY = JsonFactory.builder()
            .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(MAX_JSON_DEPTH).build())
            .streamWriteConstraints(StreamWriteConstraints.builder().maxNestingDepth(MAX_JSON_DEPTH).build())
            .build();

    /**
     * Response parser. Floating-point numbers parse as exact
     * {@link java.math.BigDecimal}s with their scale kept, and integers
     * beyond int64 as {@link java.math.BigInteger}s, so no numeric value is
     * rounded before the mapper decides between a double and an exact
     * decimal. {@code doubleValue()} and integral accessors on these nodes
     * return the same values the default double parse gave.
     */
    private static final ObjectMapper JSON = JsonMapper.builder(JSON_FACTORY)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
            .build();
    private static final int MAX_THROTTLE_RETRIES = 5;
    private static final int MAX_SERVER_FAULT_RETRIES = 2;
    private static final Duration SERVER_FAULT_BACKOFF = Duration.ofMillis(500);
    private static final int MAX_STORAGE_CONFLICT_RETRIES = 4;
    private static final Duration STORAGE_CONFLICT_BACKOFF = Duration.ofSeconds(1);
    /** How Confluence words the 409 of a write that met another write of the same item in its storage. */
    private static final String STORAGE_CONFLICT = "Batch update returned unexpected row count";
    /** Redirect hops allowed on an attachment download (302 to the media CDN). */
    private static final int MAX_DOWNLOAD_REDIRECTS = 5;
    /** Seconds every caller waits after a 429 that names no {@code Retry-After}. */
    private static final long DEFAULT_THROTTLE_WAIT_SECONDS = 2L;
    /** The longest {@code Retry-After} that is honored, in seconds. */
    private static final long MAX_THROTTLE_WAIT_SECONDS = 60L;
    /** Upper bound of the random time added to a wait, in milliseconds. */
    private static final long JITTER_MILLIS = 500L;
    /** Time allowed for one streamed upload. */
    private static final Duration UPLOAD_TIMEOUT = Duration.ofHours(1);

    /**
     * The mapper responses are parsed with, so tests build exactly the
     * trees the client hands the mapper.
     *
     * @return the shared, fully configured response mapper
     */
    static ObjectMapper responseJson() {
        return JSON;
    }

    private final String baseUrl;
    private final String origin;
    private final String basePath;
    private final String authHeader;
    private final HttpClient http;
    private final boolean ownsHttp;
    /** One permit per request that may be in flight. */
    private final Semaphore inFlight;
    /** The request rate limiter; {@code null} when the rate is not limited. */
    private final TokenBucket bucket;
    /** The {@link System#nanoTime()} before which no request is sent, set by a 429. */
    private final AtomicLong pausedUntilNanos = new AtomicLong(System.nanoTime());
    /** Requests being sent now. */
    private final AtomicInteger sending = new AtomicInteger();
    /** The open {@link Usage} measurements. */
    private final CopyOnWriteArrayList<Usage> measurements = new CopyOnWriteArrayList<>();

    private volatile ForgeApp forgeApp = ForgeApp.fromEnvironment(System.getenv());
    /** Whether an app property call with no Forge app is refused, not sent to Confluence. */
    private volatile boolean forgeAppOnly;

    /**
     * A Forge app's web trigger that makes Confluence calls as the app.
     * Confluence serves app properties to a Forge app only.
     *
     * @param triggerUrl the web trigger's URL
     * @param secret value of the {@link #SECRET_HEADER} header the trigger expects
     */
    public record ForgeApp(String triggerUrl, String secret) {

        /** Environment variable holding the web trigger's URL. */
        public static final String ENV_URL = "CONFLUENCE_FORGE_APP_URL";
        /** Environment variable holding the trigger's secret. */
        public static final String ENV_SECRET = "CONFLUENCE_FORGE_APP_SECRET";
        /** Header the secret is sent in. */
        public static final String SECRET_HEADER = "x-pipestream-queue-secret";

        /** Requires both values. */
        public ForgeApp {
            if (triggerUrl == null || triggerUrl.isBlank() || secret == null || secret.isBlank()) {
                throw new IllegalArgumentException(ENV_URL + " and " + ENV_SECRET
                        + " must both be set");
            }
        }

        /**
         * Reads the trigger from the environment.
         *
         * @param env the environment
         * @return the trigger, or {@code null} when neither variable is set
         */
        static ForgeApp fromEnvironment(Map<String, String> env) {
            String url = env.get(ENV_URL);
            String secret = env.get(ENV_SECRET);
            boolean noUrl = url == null || url.isBlank();
            boolean noSecret = secret == null || secret.isBlank();
            return noUrl && noSecret ? null : new ForgeApp(url, secret);
        }
    }

    /**
     * Sets the Forge app that app property calls go through.
     *
     * @param forgeApp the app's trigger; {@code null} sends them to Confluence directly
     */
    public void forgeApp(ForgeApp forgeApp) {
        this.forgeApp = forgeApp;
    }

    /**
     * Sets the Forge app that app property calls go through, and refuses
     * those calls when there is none.
     *
     * @param forgeApp the app's trigger; {@code null} refuses app property calls
     */
    public void forgeAppOnly(ForgeApp forgeApp) {
        this.forgeApp = forgeApp;
        this.forgeAppOnly = true;
    }

    /** An app property call of a client that sends them through a Forge app only and has none. */
    public static final class ForgeAppRequiredException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        ForgeAppRequiredException() {
            super("Confluence serves app properties to an app only, and no Forge app is set");
        }
    }

    /** Whether a URL is an app property route, which only a Forge app may call. */
    private boolean throughForge(String url) {
        if (!onOrigin(url) || !URI.create(url).getRawPath().startsWith(basePath + "/api/v2/app/properties")) {
            return false;
        }
        if (forgeApp == null && forgeAppOnly) {
            throw new ForgeAppRequiredException();
        }
        return forgeApp != null;
    }

    /** Makes one call through the Forge app's trigger and answers as Confluence did. */
    private JsonResponse viaForge(String method, String url, JsonNode body)
            throws IOException, InterruptedException {
        ForgeApp app = forgeApp;
        URI target = URI.create(url);
        tools.jackson.databind.node.ObjectNode call = JSON.createObjectNode();
        call.put("method", method);
        call.put("path", target.getRawQuery() == null ? target.getRawPath()
                : target.getRawPath() + "?" + target.getRawQuery());
        call.set("body", body == null ? JSON.nullNode() : body);
        HttpResponse<String> response = send(HttpRequest.newBuilder(URI.create(app.triggerUrl()))
                .timeout(Duration.ofSeconds(60))
                .header(ForgeApp.SECRET_HEADER, app.secret())
                .header("content-type", "application/json")
                .header("accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(call))).build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() >= 400) {
            throw new IOException("the Forge app trigger answered " + response.statusCode());
        }
        JsonNode answer = parse(JSON, response.body() == null || response.body().isBlank()
                ? "{}" : response.body());
        int status = answer.path("status").asInt(0);
        JsonNode answered = answer.path("body");
        if (status < 200 || status >= 300) {
            // A 3xx is no answer either: nothing here follows it.
            throw new ConfluenceApiException(status == 0 ? 502 : status,
                    answered.isMissingNode() || answered.isNull() ? "" : writeJson(answered));
        }
        return new JsonResponse(status, answered.isObject() || answered.isArray() ? answered
                : JSON.createObjectNode());
    }

    /**
     * Creates a client from connector config, with the request budget the
     * process environment sets ({@link ConfluenceLimits#fromEnvironment}).
     *
     * @param config the crawler config supplying base URL and credentials
     */
    public ConfluenceClient(ConfluenceConnectorConfig config) {
        this(config.apiBaseUrl(), config.email(), config.apiToken());
    }

    /**
     * Creates a client with the request budget the process environment sets
     * ({@link ConfluenceLimits#fromEnvironment}).
     *
     * @param baseUrl the Confluence Cloud base URL including {@code /wiki}
     * @param email the Atlassian account email for basic auth
     * @param apiToken the Atlassian API token for basic auth
     */
    public ConfluenceClient(String baseUrl, String email, String apiToken) {
        this(baseUrl, email, apiToken, ConfluenceLimits.fromEnvironment(System.getenv()));
    }

    /**
     * Creates a client with the default in-flight bound and the request rate
     * of one request per {@code minRequestInterval}.
     *
     * @param baseUrl the Confluence Cloud base URL including {@code /wiki}
     * @param email the Atlassian account email for basic auth
     * @param apiToken the Atlassian API token for basic auth
     * @param minRequestInterval average gap between requests; {@link Duration#ZERO}
     *        means no rate limit
     */
    public ConfluenceClient(String baseUrl, String email, String apiToken,
            Duration minRequestInterval) {
        this(baseUrl, email, apiToken,
                ConfluenceLimits.DEFAULTS.withRequestGap(minRequestInterval));
    }

    /**
     * Creates a client that sends its requests through {@code http}, with the
     * default in-flight bound and the request rate of one request per
     * {@code minRequestInterval}.
     *
     * @param baseUrl the Confluence Cloud base URL including {@code /wiki}
     * @param email the Atlassian account email for basic auth
     * @param apiToken the Atlassian API token for basic auth
     * @param minRequestInterval average gap between requests; {@link Duration#ZERO}
     *        means no rate limit
     * @param http the HTTP client every request is sent with; it must not follow redirects
     */
    public ConfluenceClient(String baseUrl, String email, String apiToken,
            Duration minRequestInterval, HttpClient http) {
        this(baseUrl, email, apiToken,
                ConfluenceLimits.DEFAULTS.withRequestGap(minRequestInterval), http);
    }

    /**
     * Creates a client with its own HTTP client and the given request budget.
     *
     * @param baseUrl the Confluence Cloud base URL including {@code /wiki}
     * @param email the Atlassian account email for basic auth
     * @param apiToken the Atlassian API token for basic auth
     * @param limits the request budget of this client
     */
    public ConfluenceClient(String baseUrl, String email, String apiToken,
            ConfluenceLimits limits) {
        this(baseUrl, email, apiToken, limits,
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build(), true);
    }

    /**
     * Creates a client that sends its requests through {@code http} and keeps
     * to {@code limits}. The HTTP client may be shared with other clients;
     * the budget is this client's own.
     *
     * @param baseUrl the Confluence Cloud base URL including {@code /wiki}
     * @param email the Atlassian account email for basic auth
     * @param apiToken the Atlassian API token for basic auth
     * @param limits the request budget of this client
     * @param http the HTTP client every request is sent with; it must not follow redirects
     */
    public ConfluenceClient(String baseUrl, String email, String apiToken,
            ConfluenceLimits limits, HttpClient http) {
        this(baseUrl, email, apiToken, limits, http, false);
    }

    private ConfluenceClient(String baseUrl, String email, String apiToken,
            ConfluenceLimits limits, HttpClient http, boolean ownsHttp) {
        String normalized = Strings.stripTrailingSlashes(Objects.requireNonNull(baseUrl, "baseUrl"));
        this.baseUrl = normalized;
        URI uri = URI.create(normalized);
        this.origin = uri.getScheme() + "://" + uri.getAuthority();
        this.basePath = uri.getPath() == null ? "" : uri.getPath();
        String credentials = Objects.requireNonNull(email, "email") + ":"
                + Objects.requireNonNull(apiToken, "apiToken");
        this.authHeader = "Basic "
                + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
        this.http = Objects.requireNonNull(http, "http");
        this.ownsHttp = ownsHttp;
        Objects.requireNonNull(limits, "limits");
        this.inFlight = new Semaphore(limits.maxInFlight(), true);
        this.bucket = limits.requestsPerSecond() > 0
                ? new TokenBucket(limits.requestsPerSecond(), System.nanoTime()) : null;
    }

    /**
     * Shuts down the HTTP client this client built, so a request still in
     * flight fails. An HTTP client passed to a constructor is left open.
     */
    @Override
    public void close() {
        if (ownsHttp) {
            http.shutdownNow();
        }
    }

    /**
     * What a client did while a measurement was open: every request of every
     * caller of the client counts, not only the opener's.
     */
    public final class Usage implements AutoCloseable {
        private final LongAdder requests = new LongAdder();
        private final LongAdder throttled = new LongAdder();
        private final LongAdder waitedNanos = new LongAdder();
        private final AtomicInteger peakInFlight = new AtomicInteger();

        private Usage() {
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
            measurements.remove(this);
        }
    }

    /**
     * Starts measuring what this client does.
     *
     * @return the measurement; close it to stop counting
     */
    public Usage measure() {
        Usage usage = new Usage();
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

    /** A token bucket holding at most one second's worth of tokens. */
    private static final class TokenBucket {
        private final double tokensPerNano;
        private final double capacity;
        private double tokens;
        private long refilledNanos;

        TokenBucket(double tokensPerSecond, long now) {
            this.tokensPerNano = tokensPerSecond / 1e9;
            this.capacity = Math.max(1.0, tokensPerSecond);
            this.tokens = capacity;
            this.refilledNanos = now;
        }

        /** Takes one token: 0 when taken, else the nanoseconds until one is there. */
        synchronized long take(long now) {
            long elapsed = now - refilledNanos;
            if (elapsed > 0) {
                tokens = Math.min(capacity, tokens + elapsed * tokensPerNano);
                refilledNanos = now;
            }
            if (elapsed >= 0 && tokens >= 1.0) {
                tokens -= 1.0;
                return 0L;
            }
            return Math.max(0L, -elapsed)
                    + Math.max(1L, (long) Math.ceil((1.0 - tokens) / tokensPerNano));
        }

        /** Empties the bucket; it refills from {@code untilNanos} on. */
        synchronized void emptyUntil(long untilNanos) {
            tokens = 0.0;
            if (untilNanos - refilledNanos > 0) {
                refilledNanos = untilNanos;
            }
        }
    }

    /**
     * One page of a list response: the body plus the resolved next-page URL, if any.
     *
     * @param body the JSON list body
     * @param nextUrl the absolute next-page URL, or {@code null} when this page is last
     */
    public record ResultPage(JsonNode body, String nextUrl) {
    }

    /**
     * GET a v2 route (e.g. {@code /api/v2/pages}) or an absolute URL taken
     * from a {@code _links.next} cursor, with query parameters.
     *
     * @param pathOrUrl a v2 path or an absolute URL
     * @param query query parameters; empty when the URL already carries them
     * @return the parsed JSON body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode get(String pathOrUrl, Map<String, String> query)
            throws IOException, InterruptedException {
        String url = url(pathOrUrl, query);
        if (throughForge(url)) {
            return viaForge("GET", url, null).body();
        }
        return json(send(request(url).GET().build(), HttpResponse.BodyHandlers.ofString()));
    }

    /**
     * GET with no query parameters.
     *
     * @param pathOrUrl a v2 path or an absolute URL
     * @return the parsed JSON body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode get(String pathOrUrl) throws IOException, InterruptedException {
        return get(pathOrUrl, Map.of());
    }

    /**
     * GET with one query parameter sent once for each of its values.
     *
     * @param path the route below the base URL
     * @param name the parameter's name
     * @param values its values, in the order they are sent
     * @return the parsed JSON response
     * @throws IOException on a non-2xx response or a transport failure
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public JsonNode getRepeated(String path, String name, List<String> values)
            throws IOException, InterruptedException {
        StringBuilder url = new StringBuilder(url(path, Map.of()));
        char separator = '?';
        for (String value : values) {
            url.append(separator).append(URLEncoder.encode(name, StandardCharsets.UTF_8))
                    .append('=').append(URLEncoder.encode(value, StandardCharsets.UTF_8));
            separator = '&';
        }
        return json(send(request(url.toString()).GET().build(),
                HttpResponse.BodyHandlers.ofString()));
    }

    /**
     * GET a route that answers a list: a body whose {@code results} member
     * is an array. A walk reads a page without a next link as the last one,
     * so a 2xx answer that is not a list fails here instead of ending the
     * walk as an empty page.
     *
     * @param pathOrUrl a v2 path or an absolute URL
     * @param query query parameters; empty when the URL already carries them
     * @return the parsed JSON body, whose {@code results} is an array
     * @throws MalformedResponseException if the 2xx body has no {@code results} array
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode getList(String pathOrUrl, Map<String, String> query)
            throws IOException, InterruptedException {
        JsonNode body = get(pathOrUrl, query);
        requireResults(body, url(pathOrUrl, query));
        return body;
    }

    /**
     * The {@code results} array of a list answer.
     *
     * @param body the parsed 2xx body of a list route
     * @param route the path or URL that was read, for the failure's message
     * @return the {@code results} array
     * @throws MalformedResponseException if {@code body} has no {@code results} array
     */
    public static JsonNode requireResults(JsonNode body, String route)
            throws MalformedResponseException {
        JsonNode results = body == null ? null : body.get("results");
        if (results == null || !results.isArray()) {
            throw new MalformedResponseException(route, body);
        }
        return results;
    }

    /**
     * GET one page of a cursor-paginated list endpoint. The next-page URL
     * comes from the body's {@code _links.next} (relative against the tenant
     * origin) or, failing that, a {@code Link: <...>; rel="next"} header.
     *
     * @param pathOrUrl a v2 path or an absolute URL
     * @param query query parameters; empty when the URL already carries them
     * @return the page body and resolved next-page URL
     * @throws MalformedResponseException if the 2xx body has no {@code results} array
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public ResultPage getPage(String pathOrUrl, Map<String, String> query)
            throws IOException, InterruptedException {
        String url = url(pathOrUrl, query);
        if (throughForge(url)) {
            JsonNode listed = viaForge("GET", url, null).body();
            requireResults(listed, url);
            return new ResultPage(listed, nextPageUrl(listed).orElse(null));
        }
        HttpResponse<String> response = send(request(url).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        JsonNode body = json(response);
        requireResults(body, url);
        String next = nextPageUrl(body)
                .or(() -> nextFromLinkHeader(response).map(this::resolveRelative))
                .orElse(null);
        return new ResultPage(body, next);
    }

    /**
     * POST a JSON body to a route.
     *
     * @param path a v2 path
     * @param body the JSON request body
     * @return the parsed JSON response body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode post(String path, JsonNode body) throws IOException, InterruptedException {
        HttpRequest req = request(url(path, Map.of()))
                .header("content-type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)))
                .build();
        return json(send(req, HttpResponse.BodyHandlers.ofString()));
    }

    /**
     * A JSON response with its HTTP status.
     *
     * @param status the HTTP status
     * @param body the parsed JSON body; an empty object when the response had none
     */
    public record JsonResponse(int status, JsonNode body) {
    }

    /**
     * POST a JSON body to a route, with query parameters.
     *
     * @param path a route path
     * @param query query parameters
     * @param body the JSON request body, or {@code null} for none
     * @return the parsed JSON response body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode post(String path, Map<String, String> query, JsonNode body)
            throws IOException, InterruptedException {
        return exchange("POST", path, query, body).body();
    }

    /**
     * PUT a JSON body to a route, with query parameters.
     *
     * @param path a route path
     * @param query query parameters
     * @param body the JSON request body, or {@code null} for none
     * @return the parsed JSON response body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode put(String path, Map<String, String> query, JsonNode body)
            throws IOException, InterruptedException {
        return exchange("PUT", path, query, body).body();
    }

    /**
     * DELETE a route, with query parameters.
     *
     * @param path a route path
     * @param query query parameters
     * @return the parsed JSON response body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode delete(String path, Map<String, String> query)
            throws IOException, InterruptedException {
        return exchange("DELETE", path, query, null).body();
    }

    /**
     * Send a JSON request with any method and return the status with the body.
     *
     * @param method the HTTP method
     * @param path a route path
     * @param query query parameters
     * @param body the JSON request body, or {@code null} for none
     * @return the HTTP status and parsed JSON response body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonResponse exchange(String method, String path, Map<String, String> query,
            JsonNode body) throws IOException, InterruptedException {
        return exchange(method, path, query, body, false);
    }

    /**
     * Send a body-less write that Confluence checks for a cross-site request
     * token, with the {@code X-Atlassian-Token: no-check} header.
     *
     * @param method the HTTP method
     * @param path a route path
     * @param query query parameters
     * @return the parsed JSON response body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode sendUnchecked(String method, String path, Map<String, String> query)
            throws IOException, InterruptedException {
        return exchange(method, path, query, null, true).body();
    }

    private JsonResponse exchange(String method, String path, Map<String, String> query,
            JsonNode body, boolean noTokenCheck) throws IOException, InterruptedException {
        String url = url(path, query);
        if (throughForge(url)) {
            return viaForge(method, url, body);
        }
        HttpRequest.Builder builder = request(url);
        if (noTokenCheck) {
            builder.header("X-Atlassian-Token", "no-check");
        }
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.header("content-type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
        }
        HttpResponse<String> response = send(builder.build(), HttpResponse.BodyHandlers.ofString());
        return new JsonResponse(response.statusCode(), json(response));
    }

    /**
     * Send one file as a {@code multipart/form-data} request, streaming the
     * content as it is read. The request is sent once: a throttled upload is
     * not retried. It holds one in-flight slot until Confluence has answered.
     *
     * @param method the HTTP method
     * @param path a route path
     * @param fields the text form fields, in order
     * @param fileName the file name of the {@code file} part
     * @param mediaType the media type of the {@code file} part
     * @param content the file content; read to its end and closed
     * @return the parsed JSON response body
     * @throws IOException if the request fails or the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public JsonNode uploadMultipart(String method, String path, Map<String, String> fields,
            String fileName, String mediaType, InputStream content)
            throws IOException, InterruptedException {
        String boundary = "----confluence-" + java.util.UUID.randomUUID();
        StringBuilder head = new StringBuilder();
        for (Map.Entry<String, String> field : fields.entrySet()) {
            head.append("--").append(boundary).append("\r\n")
                    .append("Content-Disposition: form-data; name=\"")
                    .append(quoted(field.getKey())).append("\"\r\n\r\n")
                    .append(field.getValue()).append("\r\n");
        }
        head.append("--").append(boundary).append("\r\n")
                .append("Content-Disposition: form-data; name=\"file\"; filename=\"")
                .append(quoted(fileName)).append("\"\r\n")
                .append("Content-Type: ").append(quoted(mediaType)).append("\r\n\r\n");
        byte[] tail = ("\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8);
        InputStream body = new java.io.SequenceInputStream(java.util.Collections.enumeration(
                java.util.List.of(
                        new java.io.ByteArrayInputStream(head.toString().getBytes(StandardCharsets.UTF_8)),
                        content, new java.io.ByteArrayInputStream(tail))));
        HttpRequest req = request(url(path, Map.of()))
                .timeout(UPLOAD_TIMEOUT)
                .header("content-type", "multipart/form-data; boundary=" + boundary)
                .header("X-Atlassian-Token", "no-check")
                .method(method, HttpRequest.BodyPublishers.ofInputStream(() -> body))
                .build();
        try {
            return json(sendOnce(req, HttpResponse.BodyHandlers.ofString()));
        } finally {
            body.close();
        }
    }

    /** A header parameter value with quotes and backslashes escaped; line breaks are refused. */
    private static String quoted(String value) {
        if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
            throw new IllegalArgumentException("a multipart header value contains a line break");
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    /**
     * Open an attachment binary as a stream. {@code downloadUrl} may be the
     * relative {@code downloadLink} of an attachment; it is resolved against
     * the tenant origin.
     *
     * <p>Confluence Cloud answers the download route with a 302 to a
     * pre-signed {@code api.media.atlassian.com} URL. Redirects are followed
     * by hand (the shared client never follows) and the basic-auth header is
     * sent to the tenant origin only: the media URL carries its own token.</p>
     *
     * @param downloadUrl a relative or absolute attachment download URL
     * @return the body stream and the final response's declared type and length
     * @throws IOException if the request fails, redirects too many times, or
     *         the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public StreamedBinary openAttachmentStream(String downloadUrl)
            throws IOException, InterruptedException {
        return streamed(openFollowingRedirects(resolveRelative(downloadUrl), downloadUrl));
    }

    /**
     * A streamed binary response: the body plus what the final response
     * declared about it.
     *
     * @param body the response body stream; the caller must close it
     * @param contentType the final response's {@code Content-Type}, empty when absent
     * @param contentLength the final response's {@code Content-Length}, -1 when absent
     */
    public record StreamedBinary(InputStream body, String contentType, long contentLength) {
    }

    /**
     * GET a v2 route that answers with a redirect to a binary (for example
     * {@code /api/v2/attachments/{id}/thumbnail/download}) and open the
     * final response as a stream. Redirects are followed exactly as in
     * {@link #openAttachmentStream} (credentials only to the tenant origin).
     *
     * @param path a v2 path
     * @param query query parameters
     * @return the body stream and the final response's declared type and length
     * @throws IOException if the request fails, redirects too many times, or
     *         the service returns an error status
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public StreamedBinary openBinaryStream(String path, Map<String, String> query)
            throws IOException, InterruptedException {
        return streamed(openFollowingRedirects(url(path, query), path));
    }

    /** The body of a 2xx response with the type and length its headers declare. */
    private static StreamedBinary streamed(HttpResponse<InputStream> response) {
        return new StreamedBinary(response.body(),
                response.headers().firstValue("content-type").orElse(""),
                response.headers().firstValueAsLong("content-length").orElse(-1L));
    }

    /**
     * GETs {@code url}, following redirects by hand; the 2xx response, body
     * unread. No in-flight slot is held while the caller reads the body.
     */
    private HttpResponse<InputStream> openFollowingRedirects(String url, String requested)
            throws IOException, InterruptedException {
        for (int hop = 0; hop <= MAX_DOWNLOAD_REDIRECTS; hop++) {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(60))
                    .header("accept", "*/*");
            if (onOrigin(url)) {
                builder.header("authorization", authHeader);
            }
            HttpResponse<InputStream> response = send(builder.GET().build(),
                    HttpResponse.BodyHandlers.ofInputStream());
            int status = response.statusCode();
            if (status >= 300 && status < 400) {
                response.body().close();
                String location = response.headers().firstValue("location").orElse(null);
                if (location == null || location.isBlank()) {
                    throw new ConfluenceApiException(status,
                            "redirect without a Location header from " + url);
                }
                url = URI.create(url).resolve(location).toString();
                continue;
            }
            if (status >= 400) {
                try (InputStream error = response.body()) {
                    throw new ConfluenceApiException(status,
                            new String(error.readAllBytes(), StandardCharsets.UTF_8));
                }
            }
            return response;
        }
        throw new IOException("download exceeded " + MAX_DOWNLOAD_REDIRECTS
                + " redirects: " + requested);
    }

    /**
     * The absolute URL of the next result page, from the body's
     * {@code _links.next} (relative against the tenant origin).
     *
     * @param body a list-endpoint JSON body
     * @return the absolute next-page URL, or empty when the page is the last
     */
    public Optional<String> nextPageUrl(JsonNode body) {
        JsonNode next = body.path("_links").path("next");
        if (next.isString() && !next.asString().isBlank()) {
            return Optional.of(resolveRelative(next.asString()));
        }
        return Optional.empty();
    }

    /**
     * The next-page URL a {@code Link} response header points at, when the
     * service paginates through headers instead of the body.
     */
    static Optional<String> nextFromLinkHeader(HttpResponse<?> response) {
        return response.headers().firstValue("Link").flatMap(header -> {
            for (String part : Strings.split(header, ',')) {
                java.util.List<String> segments = Strings.split(part, ';');
                if (segments.size() == 2 && segments.get(1).trim().equals("rel=\"next\"")) {
                    String url = segments.get(0).trim();
                    if (url.startsWith("<") && url.endsWith(">")) {
                        return Optional.of(url.substring(1, url.length() - 1));
                    }
                }
            }
            return Optional.empty();
        });
    }

    private String url(String pathOrUrl, Map<String, String> query) {
        String url;
        if (pathOrUrl.startsWith("http")) {
            url = pathOrUrl;
        } else {
            requireSafePath(pathOrUrl);
            url = baseUrl + pathOrUrl;
        }
        if (query == null || query.isEmpty()) {
            return url;
        }
        StringBuilder sb = new StringBuilder(url);
        sb.append(url.contains("?") ? '&' : '?');
        boolean first = true;
        for (Map.Entry<String, String> entry : query.entrySet()) {
            if (!first) {
                sb.append('&');
            }
            sb.append(URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8)).append('=')
                    .append(URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8));
            first = false;
        }
        return sb.toString();
    }

    /**
     * A route answered 2xx with a body that lacks what the route must
     * answer: a list without a {@code results} array (an empty body, an
     * error object sent with a success status, or another service's answer,
     * none of which is an empty list), or a write without the id it created.
     */
    public static final class MalformedResponseException extends IOException {
        /** Serialization identifier. */
        @java.io.Serial
        private static final long serialVersionUID = 1L;

        MalformedResponseException(String route, JsonNode body) {
            this("Confluence answered " + pathOf(route) + " with " + describe(body)
                    + ", which has no results array; not reading it as an empty list");
        }

        private MalformedResponseException(String message) {
            super(message);
        }

        /**
         * A 2xx answer of {@code route} that does not name {@code field}.
         *
         * @param route the route or URL that answered
         * @param field the JSON member the answer must carry
         * @param body the answer
         * @return the failure
         */
        static MalformedResponseException missing(String route, String field, JsonNode body) {
            return new MalformedResponseException("Confluence answered " + pathOf(route) + " with "
                    + describe(body) + ", which has no " + field);
        }

        /**
         * A 2xx answer of {@code route} whose integer {@code field} does not fit
         * the {@code type} the typed field carries.
         *
         * @param route the route or URL that answered
         * @param field the JSON member
         * @param type the Java type it must fit, such as {@code int}
         * @param body the answer
         * @return the failure
         */
        static MalformedResponseException outOfRange(String route, String field, String type, JsonNode body) {
            return new MalformedResponseException("Confluence answered " + pathOf(route) + " with "
                    + describe(body) + ", whose " + field + " " + writeJson(body.path(field))
                    + " does not fit in an " + type);
        }

        /** The path of a route or URL, without its query (a cursor is long and opaque). */
        private static String pathOf(String route) {
            int query = route.indexOf('?');
            String bare = query < 0 ? route : route.substring(0, query);
            int scheme = bare.indexOf("://");
            if (scheme < 0) {
                return bare;
            }
            int path = bare.indexOf('/', scheme + 3);
            return path < 0 ? bare : bare.substring(path);
        }

        private static String describe(JsonNode body) {
            if (body == null || body.isMissingNode() || (body.isObject() && body.isEmpty())) {
                return "an empty body";
            }
            String text = writeJson(body);
            return "the body " + (text.length() <= 200 ? text : text.substring(0, 200) + "...");
        }
    }

    /**
     * A list route handed back a next-page URL it had already returned in
     * the same walk: following it would loop forever.
     */
    public static final class RepeatedCursorException extends IOException {
        /** Serialization identifier. */
        @java.io.Serial
        private static final long serialVersionUID = 1L;

        RepeatedCursorException(String message) {
            super(message);
        }
    }

    /**
     * One pagination walk's memory of the next-page URLs it followed, so a
     * service that repeats a cursor fails the walk instead of spinning.
     * Not thread-safe: one guard per walk.
     */
    public static final class CursorGuard {
        private final String route;
        private final java.util.Set<String> seen = new java.util.HashSet<>();

        /**
         * Creates a guard for one walk.
         *
         * @param route the route being walked, for the error message
         */
        public CursorGuard(String route) {
            this.route = route;
        }

        /**
         * Admits the next-page URL of the page just read.
         *
         * @param next the next-page URL, or {@code null} at the last page
         * @return {@code next}, unchanged
         * @throws RepeatedCursorException when {@code next} was already followed
         */
        public String check(String next) throws RepeatedCursorException {
            if (next != null && !seen.add(next)) {
                throw new RepeatedCursorException(route + " repeated the next-page URL " + next
                        + "; refusing to loop");
            }
            return next;
        }
    }

    /**
     * A route path that a request id spliced into is not a single literal
     * route: it carries a query, fragment, backslash, whitespace, a dot
     * segment, or an escape of a dot, slash or backslash. Ids reach paths verbatim, so such a value could point
     * the tenant credential at a different route than the rpc names.
     */
    public static final class UnsafePathException extends IllegalArgumentException {
        /** Serialization identifier. */
        @java.io.Serial
        private static final long serialVersionUID = 1L;

        UnsafePathException(String message) {
            super(message);
        }
    }

    /**
     * Refuses a relative route path that is not one literal route (see
     * {@link UnsafePathException}). Percent-escapes are allowed (a route may
     * encode a free-form key) except those of {@code .}, {@code /} and
     * {@code \}, which a server may decode back into a dot segment or a
     * path separator.
     */
    static void requireSafePath(String path) {
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c == '%') {
                String escape = i + 2 < path.length() ? path.substring(i + 1, i + 3) : "";
                if (escape.length() != 2 || Character.digit(escape.charAt(0), 16) < 0
                        || Character.digit(escape.charAt(1), 16) < 0
                        || escape.equalsIgnoreCase("2e") || escape.equalsIgnoreCase("2f")
                        || escape.equalsIgnoreCase("5c")) {
                    throw new UnsafePathException("an id in the route carries the escape %"
                            + escape + ", which could change the route");
                }
                continue;
            }
            if (c == '?' || c == '#' || c == '\\' || c <= ' ' || c == 0x7f) {
                throw new UnsafePathException("an id in the route contains '" + c
                        + "', which a Confluence id never does");
            }
        }
        for (String segment : Strings.split(path, '/')) {
            if (segment.equals(".") || segment.equals("..")) {
                throw new UnsafePathException("an id in the route is a dot segment");
            }
        }
    }

    /**
     * Whether {@code url} is on the tenant origin: same scheme, host and
     * port, no user-info. A string-prefix test is not enough - it accepts
     * {@code https://tenant.atlassian.net.example.com} and
     * {@code https://tenant.atlassian.net@example.com}.
     */
    boolean onOrigin(String url) {
        URI target;
        try {
            target = new URI(url);
        } catch (java.net.URISyntaxException e) {
            return false;
        }
        URI base = URI.create(origin);
        return target.isAbsolute() && target.getRawUserInfo() == null && target.getHost() != null
                && base.getScheme().equalsIgnoreCase(target.getScheme())
                && base.getHost().equalsIgnoreCase(target.getHost())
                && port(base) == port(target);
    }

    private static int port(URI uri) {
        if (uri.getPort() >= 0) {
            return uri.getPort();
        }
        return "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    /**
     * Resolve a server-relative URL. Paths already carrying the base path
     * ({@code /wiki/api/v2/...}, as {@code _links.next} returns) or the end
     * of it (the same link behind a gateway base path such as
     * {@code /ex/confluence/{cloudId}/wiki}) resolve onto the base path;
     * bare paths ({@code /download/...}) against the full base URL.
     */
    private String resolveRelative(String url) {
        if (url.startsWith("http")) {
            return url;
        }
        String path = url.startsWith("/") ? url : "/" + url;
        for (int at = 0; at >= 0 && at < basePath.length(); at = basePath.indexOf('/', at + 1)) {
            String context = basePath.substring(at);
            if (path.startsWith(context + "/")) {
                return origin + basePath.substring(0, at) + path;
            }
        }
        return baseUrl + path;
    }

    private HttpRequest.Builder request(String url) throws IOException {
        if (!onOrigin(url)) {
            throw new IOException("refusing to send the Confluence credential to a URL outside "
                    + origin);
        }
        return HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(60))
                .header("authorization", authHeader)
                .header("accept", "application/json");
    }

    /**
     * Sends within the request budget. A 429 is retried once its pause has
     * passed; a 500, 502 or 504 answer to a GET, PUT or DELETE is retried a
     * few times, and so is the 409 Confluence answers to a PUT or DELETE
     * while it still stores an earlier write of the same item.
     */
    private <T> HttpResponse<T> send(HttpRequest req, HttpResponse.BodyHandler<T> handler)
            throws IOException, InterruptedException {
        int throttled = 0;
        int failed = 0;
        int conflicts = 0;
        while (true) {
            HttpResponse<T> response = sendOnce(req, handler);
            int status = response.statusCode();
            Duration backoff;
            if (status == 429 && throttled < MAX_THROTTLE_RETRIES) {
                throttled++;
                // The pause the 429 set holds the next attempt back.
                backoff = Duration.ZERO;
            } else if (serverFault(status) && repeatable(req.method()) && failed < MAX_SERVER_FAULT_RETRIES) {
                failed++;
                backoff = SERVER_FAULT_BACKOFF.multipliedBy(failed).plusMillis(jitterMillis());
            } else if (storageConflict(response) && repeatable(req.method())
                    && conflicts < MAX_STORAGE_CONFLICT_RETRIES) {
                conflicts++;
                backoff = STORAGE_CONFLICT_BACKOFF.multipliedBy(conflicts).plusMillis(jitterMillis());
            } else {
                return response;
            }
            if (response.body() instanceof java.io.Closeable streamed) {
                streamed.close();
            }
            if (!backoff.isZero()) {
                Thread.sleep(backoff);
                waited(backoff.toNanos());
            }
        }
    }

    /**
     * Sends one request within the budget: takes an in-flight slot, waits
     * out a 429 pause and for a rate token, sends, and frees the slot when
     * {@code handler} has the response. A 429 answer pauses every caller.
     */
    private <T> HttpResponse<T> sendOnce(HttpRequest req, HttpResponse.BodyHandler<T> handler)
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
            try {
                for (Usage usage : measurements) {
                    usage.requests.increment();
                    usage.peakInFlight.accumulateAndGet(now, Math::max);
                }
                HttpResponse<T> response = http.send(req, handler);
                if (response.statusCode() == 429) {
                    pause(response);
                }
                return response;
            } finally {
                sending.decrementAndGet();
            }
        } finally {
            inFlight.release();
        }
    }

    /** Waits until no 429 pause is in force and a rate token was taken. */
    private void awaitTurn() throws InterruptedException {
        while (true) {
            long now = System.nanoTime();
            long wait = pausedUntilNanos.get() - now;
            if (wait <= 0 && bucket != null) {
                wait = bucket.take(now);
            }
            if (wait <= 0) {
                return;
            }
            Thread.sleep(Duration.ofNanos(wait));
        }
    }

    /** Stops every caller until the {@code Retry-After} of a 429 answer, plus jitter, has passed. */
    private void pause(HttpResponse<?> throttledResponse) {
        long named = retryAfter(throttledResponse);
        long seconds = Math.min(named < 0 ? DEFAULT_THROTTLE_WAIT_SECONDS : named,
                MAX_THROTTLE_WAIT_SECONDS);
        long until = System.nanoTime()
                + Duration.ofSeconds(seconds).plusMillis(jitterMillis()).toNanos();
        pausedUntilNanos.accumulateAndGet(until,
                (current, candidate) -> candidate - current > 0 ? candidate : current);
        if (bucket != null) {
            bucket.emptyUntil(until);
        }
        for (Usage usage : measurements) {
            usage.throttled.increment();
        }
    }

    private void waited(long nanos) {
        for (Usage usage : measurements) {
            usage.waitedNanos.add(nanos);
        }
    }

    private static long jitterMillis() {
        return ThreadLocalRandom.current().nextLong(JITTER_MILLIS);
    }

    private static boolean serverFault(int status) {
        return status == 500 || status == 502 || status == 504;
    }

    /**
     * Whether a response is the 409 of Confluence's own storage: the write
     * was not made, and the same write passes once the earlier one is stored.
     * A 409 for a stale version number is worded otherwise.
     */
    private static boolean storageConflict(HttpResponse<?> response) {
        return response.statusCode() == 409 && response.body() instanceof String body
                && body.contains(STORAGE_CONFLICT);
    }

    /** Whether sending the same request twice leaves the same state as sending it once. */
    private static boolean repeatable(String method) {
        return method.equals("GET") || method.equals("PUT") || method.equals("DELETE");
    }

    /** The {@code Retry-After} seconds of a response, or -1 when absent or not a number. */
    private static long retryAfter(HttpResponse<?> response) {
        String value = response.headers().firstValue("Retry-After").orElse("").trim();
        try {
            return value.isEmpty() ? -1L : Math.max(-1L, Long.parseLong(value));
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    private static JsonNode json(HttpResponse<String> response) throws IOException {
        String body = response.body();
        int status = response.statusCode();
        if (status >= 300 && status < 400) {
            // The client never follows a redirect on an API route (the
            // credential must not travel to another origin), and a redirect
            // carries no answer: its empty body is not an empty result.
            String location = response.headers().firstValue("location").orElse("").trim();
            throw new ConfluenceApiException(status, (location.isEmpty()
                    ? "redirected with no Location header"
                    : "redirected to " + location)
                    + "; redirects are not followed, check the connection's base URL");
        }
        if (status < 200 || status >= 400) {
            throw new ConfluenceApiException(status, body, retryAfter(response));
        }
        if (body == null || body.isBlank()) {
            return JSON.createObjectNode();
        }
        return parse(JSON, body);
    }

    /**
     * Writes {@code node} as compact JSON text with the client's nesting limit.
     * Jackson 3's {@code JsonNode.toString()} writes through Jackson's shared
     * default mapper, whose write limit is 500 levels, so every JSON text this
     * service builds from a tree goes through here instead.
     *
     * @param node the tree
     * @return its JSON text
     */
    static String writeJson(JsonNode node) {
        return JSON.writeValueAsString(node);
    }

    /**
     * Parses a response body. Jackson 3 reports unreadable JSON with an
     * unchecked {@link JacksonException}; an answer that is not JSON is an
     * I/O failure of the call, like a dropped connection, so it is rethrown
     * as an {@link IOException} carrying the parser's message.
     */
    static JsonNode parse(ObjectMapper mapper, String body) throws IOException {
        try {
            return mapper.readTree(body);
        } catch (JacksonException e) {
            throw new IOException(e.getMessage(), e);
        }
    }
}
