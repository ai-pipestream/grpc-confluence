package ai.pipestream.confluence;

import tools.jackson.databind.JsonNode;

/**
 * One page of a list response: the body plus the resolved next-page URL, if any.
 *
 * @param body the JSON list body
 * @param nextUrl the absolute next-page URL, or {@code null} when this page is last
 */
public record ResultPage(JsonNode body, String nextUrl) {
}
