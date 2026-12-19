package ai.pipestream.confluence;

import tools.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.Serial;

import static ai.pipestream.confluence.ConfluenceClient.writeJson;

/**
 * A route answered 2xx with a body that lacks what the route must
 * answer: a list without a {@code results} array (an empty body, an
 * error object sent with a success status, or another service's answer,
 * none of which is an empty list), or a write without the id it created.
 */
public final class MalformedResponseException extends IOException {
    /** Serialization identifier. */
    @Serial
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
