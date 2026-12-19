package ai.pipestream.confluence;

import java.io.InputStream;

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
