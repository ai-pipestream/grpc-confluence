package ai.pipestream.confluence;

import java.util.HashSet;
import java.util.Set;

/**
 * One pagination walk's memory of the next-page URLs it followed, so a
 * service that repeats a cursor fails the walk instead of spinning.
 * Not thread-safe: one guard per walk.
 */
public final class CursorGuard {
    private final String route;
    private final Set<String> seen = new HashSet<>();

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
