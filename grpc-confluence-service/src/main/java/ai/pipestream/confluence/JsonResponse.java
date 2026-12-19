package ai.pipestream.confluence;

import tools.jackson.databind.JsonNode;

/**
 * A JSON response with its HTTP status.
 *
 * @param status the HTTP status
 * @param body the parsed JSON body; an empty object when the response had none
 */
public record JsonResponse(int status, JsonNode body) {
}
