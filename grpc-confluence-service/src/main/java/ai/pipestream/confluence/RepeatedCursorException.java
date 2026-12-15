package ai.pipestream.confluence;

import java.io.IOException;
import java.io.Serial;

/**
 * A list route handed back a next-page URL it had already returned in
 * the same walk: following it would loop forever.
 */
public final class RepeatedCursorException extends IOException {
    /** Serialization identifier. */
    @Serial
    private static final long serialVersionUID = 1L;

    RepeatedCursorException(String message) {
        super(message);
    }
}
