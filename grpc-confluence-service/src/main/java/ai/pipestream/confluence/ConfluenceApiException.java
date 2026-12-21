package ai.pipestream.confluence;

import java.io.IOException;
import java.io.Serial;

/** A Confluence API error, carrying the service's status and raw body. */
public final class ConfluenceApiException extends IOException {
    /** Serialization identifier. */
    @Serial
    private static final long serialVersionUID = 1L;

    /** What the API gateway answers a scoped token that lacks a route's scope. */
    private static final String SCOPE_MISMATCH = "scope does not match";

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

    /**
     * Whether Confluence refused the request because the API token was not
     * granted a scope the route needs. The credentials are good; the token
     * cannot read or write this route, so other routes still work.
     *
     * @return true for a 401 whose body says the scope does not match
     */
    public boolean scopeRefused() {
        return status == 401 && body.contains(SCOPE_MISMATCH);
    }

    private static String abbreviate(String body) {
        if (body == null) {
            return "";
        }
        String oneLine = body.replace('\n', ' ').trim();
        return oneLine.length() <= 200 ? oneLine : oneLine.substring(0, 200) + "...";
    }
}
