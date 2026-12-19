package ai.pipestream.confluence;

import java.io.Serial;

/**
 * A route path that a request id spliced into is not a single literal
 * route: it carries a query, fragment, backslash, whitespace, a dot
 * segment, or an escape of a dot, slash or backslash. Ids reach paths verbatim, so such a value could point
 * the tenant credential at a different route than the rpc names.
 */
public final class UnsafePathException extends IllegalArgumentException {
    /** Serialization identifier. */
    @Serial
    private static final long serialVersionUID = 1L;

    UnsafePathException(String message) {
        super(message);
    }
}
