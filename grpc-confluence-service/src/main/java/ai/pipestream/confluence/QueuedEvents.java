package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceEventObject;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.io.Serial;
import java.util.EnumSet;
import java.util.Set;

/** How a watch keys queued Forge events and judges a failed re-read of one. */
final class QueuedEvents {

    /** gRPC statuses of a failed re-read that a retry may pass. */
    private static final Set<Status.Code> MAY_PASS = EnumSet.of(Status.Code.CANCELLED,
            Status.Code.DEADLINE_EXCEEDED, Status.Code.UNAVAILABLE, Status.Code.RESOURCE_EXHAUSTED,
            Status.Code.ABORTED, Status.Code.UNAUTHENTICATED);

    private QueuedEvents() {
    }

    /**
     * Whether a failed re-read can never succeed.
     * The failure and its causes are checked from the outside in, and the
     * first one recognised decides. A retry may succeed after an
     * {@link OutsideReadException}, an interruption, a gRPC status in
     * {@link #MAY_PASS}, or an {@link IOException} other than these two: a
     * {@link MalformedResponseException} is unmappable, and a
     * {@link ConfluenceApiException} is rejected when its
     * status is a 4xx other than 401, 408 and 429. When none is recognised, an
     * unchecked failure (a mapped record that fails validation, an id no route
     * takes, a mapper error) is unmappable.
     *
     * @param failure the failure of the re-read
     * @return true when no retry can succeed
     */
    static boolean permanent(Exception failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof OutsideReadException || t instanceof InterruptedException) {
                return false;
            }
            if (t instanceof MalformedResponseException) {
                return true;
            }
            if (t instanceof ConfluenceApiException api) {
                int status = api.status();
                return status >= 400 && status < 500 && status != 401 && status != 408 && status != 429;
            }
            if (t instanceof IOException || t instanceof StatusRuntimeException grpc
                    && MAY_PASS.contains(grpc.getStatus().getCode())) {
                return false;
            }
        }
        return failure instanceof RuntimeException;
    }

    /**
     * Whether {@code failure} counts as a failed attempt to re-read an event:
     * not when it, or a cause of it, is an {@link OutsideReadException} or an
     * {@link InterruptedException}.
     */
    static boolean countsAsAttempt(Exception failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof OutsideReadException || t instanceof InterruptedException) {
                return false;
            }
        }
        return true;
    }

    /**
     * A failure met while resolving an event that is not a failure of reading
     * or mapping the event's object: the connection could not be opened, or
     * the stream did not take a message.
     */
    static final class OutsideReadException extends RuntimeException {
        @Serial
        private static final long serialVersionUID = 1L;

        OutsideReadException(RuntimeException cause) {
            super(cause);
        }
    }

    /** The id of the object an event is about: the space of a space event, else the content. */
    private static String objectId(ConfluenceEvent event) {
        return event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_SPACE
                && !event.getSpaceId().isBlank() ? event.getSpaceId() : event.getContentId();
    }

    /** The key under which events of one type about one object coalesce; {@code null} = never. */
    static String coalesceKey(ConfluenceEvent event) {
        String target = objectId(event);
        if (target.isBlank() || event.getEventType().isBlank()) {
            return null;
        }
        // Each label of an item has its own record, so label events coalesce per label.
        String label = event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_LABEL
                ? "|" + event.getLabelId() + "|" + event.getLabelName() : "";
        return event.getEventType() + "|" + target + label;
    }
}
