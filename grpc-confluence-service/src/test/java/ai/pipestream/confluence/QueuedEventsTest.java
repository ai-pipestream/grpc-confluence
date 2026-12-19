package ai.pipestream.confluence;

import io.grpc.Status;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.http.HttpTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;

/** Which failed re-reads of a queued event are tried again, and which count as an attempt. */
class QueuedEventsTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void onlyAFailureOfTheReadCountsAsAnAttempt() {
        assertThat(QueuedEvents.countsAsAttempt(new IOException("reset"))).isTrue();
        assertThat(QueuedEvents.countsAsAttempt(
                new QueuedEvents.OutsideReadException(Status.UNAVAILABLE.asRuntimeException()))).isFalse();
        assertThat(QueuedEvents.countsAsAttempt(new IOException(new InterruptedException()))).isFalse();
    }

    @Test
    void onlyAnswersARetryCannotChangeArePermanent() {
        for (int status : List.of(400, 403, 404, 409, 410, 422)) {
            assertThat(QueuedEvents.permanent(new ConfluenceApiException(status, "{}"))).as("HTTP %s", status)
                    .isTrue();
        }
        for (int status : List.of(401, 408, 429, 500, 502, 503)) {
            assertThat(QueuedEvents.permanent(new ConfluenceApiException(status, "{}"))).as("HTTP %s", status)
                    .isFalse();
        }
        assertThat(QueuedEvents.permanent(MalformedResponseException.missing("/rest/api/group", "id",
                JSON.createObjectNode()))).isTrue();
        assertThat(QueuedEvents.permanent(new IOException("connection reset"))).isFalse();
    }

    @Test
    void anUncheckedFailureOfTheReadIsPermanent() {
        for (RuntimeException failure : List.of(
                new NullPointerException("node"),
                new IllegalArgumentException("no owner route for CONTENT_TYPE_UNSPECIFIED"),
                new IllegalStateException("unexpected enum value"),
                new UnsafePathException("an id in the route is a dot segment"),
                Status.FAILED_PRECONDITION.withDescription("confluence validation failed").asRuntimeException(),
                new IllegalStateException(MalformedResponseException.missing(
                        "/rest/api/group", "id", JSON.createObjectNode())),
                new UncheckedIOException(new ConfluenceApiException(403, "{}")))) {
            assertThat(QueuedEvents.permanent(failure)).as("%s", failure).isTrue();
        }
    }

    @Test
    void aFailureARetryMayNotMeetIsNotPermanent() {
        List<Exception> failures = new ArrayList<>(List.of(
                new HttpTimeoutException("request timed out"),
                new UncheckedIOException(new IOException("connection reset")),
                new UncheckedIOException(new ConfluenceApiException(500, "{}")),
                new CompletionException(new HttpTimeoutException("request timed out")),
                new InterruptedException("interrupted"),
                new IllegalStateException(new InterruptedException("interrupted")),
                new QueuedEvents.OutsideReadException(new NullPointerException("node")),
                new ForgeEventQueue.Busy("the Forge event queue answered HTTP 503"),
                new Exception("checked")));
        for (Status.Code code : List.of(Status.Code.CANCELLED, Status.Code.DEADLINE_EXCEEDED,
                Status.Code.UNAVAILABLE, Status.Code.RESOURCE_EXHAUSTED, Status.Code.ABORTED,
                Status.Code.UNAUTHENTICATED)) {
            failures.add(code.toStatus().asRuntimeException());
        }
        for (Exception failure : failures) {
            assertThat(QueuedEvents.permanent(failure)).as("%s", failure).isFalse();
        }
    }
}
