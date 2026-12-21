package ai.pipestream.confluence;

import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.rpc.ErrorInfo;
import com.google.rpc.RetryInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;

/**
 * The failures of the connector platform's {@code ConnectorService}: gRPC
 * statuses that carry a {@code google.rpc.ErrorInfo} with one of the
 * contract's reasons where the contract names one.
 */
final class ConnectorErrors {

    /** Domain of every {@code ErrorInfo} reason of the contract. */
    static final String DOMAIN = "integration.pipestream.ai";
    /** Reason of credentials Confluence rejected. */
    static final String UPSTREAM_UNAUTHENTICATED = "UPSTREAM_UNAUTHENTICATED";
    /** Reason of a request Confluence throttled. */
    static final String RATE_LIMITED = "RATE_LIMITED";
    /** Reason of content above the caller's {@code max_bytes}. */
    static final String CONTENT_TOO_LARGE = "CONTENT_TOO_LARGE";
    /** Reason of a revision that cannot be read any more. */
    static final String CONTENT_UNAVAILABLE = "CONTENT_UNAVAILABLE";
    /** Reason of a write whose expected revision is not the current one. */
    static final String WRITE_CONFLICT = "WRITE_CONFLICT";
    /** Reason of a write the kind does not support. */
    static final String WRITE_UNSUPPORTED = "WRITE_UNSUPPORTED";
    /** Reason of a patch of the wrong type or with a value Confluence rejects. */
    static final String WRITE_INVALID_PATCH = "WRITE_INVALID_PATCH";
    /** Reason of a write whose target or parent does not exist. */
    static final String WRITE_TARGET_MISSING = "WRITE_TARGET_MISSING";
    /** Reason of a write that was not attempted because one it depends on failed. */
    static final String WRITE_DEPENDENCY_FAILED = "WRITE_DEPENDENCY_FAILED";
    /** A custom action the connector does not declare. */
    static final String ACTION_UNSUPPORTED = "ACTION_UNSUPPORTED";

    private ConnectorErrors() {
    }

    /**
     * Maps a failure of a call. A status a handler built is kept as it is.
     * A 401 of Confluence is UNAUTHENTICATED with UPSTREAM_UNAUTHENTICATED,
     * unless it refused a scope the token was not granted: that is
     * PERMISSION_DENIED,
     * a 429 is RESOURCE_EXHAUSTED with RATE_LIMITED and the wait Confluence
     * named; everything else maps as the connector's own service maps it.
     *
     * @param failure what the handler threw
     * @return the status to end the call with
     */
    static StatusRuntimeException of(Throwable failure) {
        if (failure instanceof StatusRuntimeException status) {
            return status;
        }
        if (failure instanceof ConfluenceApiException api && api.scopeRefused()) {
            return Status.PERMISSION_DENIED.withDescription(api.getMessage()).asRuntimeException();
        }
        return of(ConfluenceHandlers.Failure.of(failure));
    }

    /**
     * Maps a failure the connector's own service has mapped.
     *
     * @param mapped the failure, with what Confluence answered
     * @return the status to end the call with
     */
    static StatusRuntimeException of(ConfluenceHandlers.Failure mapped) {
        Status status = mapped.status();
        String reason = "";
        if (mapped.httpStatus() == 401) {
            status = Status.UNAUTHENTICATED.withDescription(status.getDescription());
            reason = UPSTREAM_UNAUTHENTICATED;
        } else if (mapped.httpStatus() == 429) {
            reason = RATE_LIMITED;
        }
        if (reason.isEmpty() && mapped.retryAfterSeconds() < 0) {
            return status.asRuntimeException();
        }
        com.google.rpc.Status.Builder detailed = com.google.rpc.Status.newBuilder()
                .setCode(status.getCode().value())
                .setMessage(String.valueOf(status.getDescription()));
        if (!reason.isEmpty()) {
            detailed.addDetails(Any.pack(ErrorInfo.newBuilder().setReason(reason).setDomain(DOMAIN).build()));
        }
        if (mapped.retryAfterSeconds() >= 0) {
            detailed.addDetails(Any.pack(RetryInfo.newBuilder()
                    .setRetryDelay(Duration.newBuilder().setSeconds(mapped.retryAfterSeconds())).build()));
        }
        return StatusProto.toStatusRuntimeException(detailed.build());
    }

    /**
     * Content above the caller's ceiling.
     *
     * @param message which content, its size and the ceiling
     * @return FAILED_PRECONDITION with CONTENT_TOO_LARGE
     */
    static StatusRuntimeException contentTooLarge(String message) {
        return StatusProto.toStatusRuntimeException(
                status(Status.Code.FAILED_PRECONDITION, CONTENT_TOO_LARGE, message));
    }

    /**
     * A revision that is not the entity's current one.
     *
     * @param message which entity and revision
     * @return FAILED_PRECONDITION with CONTENT_UNAVAILABLE
     */
    static StatusRuntimeException contentUnavailable(String message) {
        return StatusProto.toStatusRuntimeException(
                status(Status.Code.FAILED_PRECONDITION, CONTENT_UNAVAILABLE, message));
    }

    /**
     * A status with one of the contract's reasons.
     *
     * @param code the gRPC code
     * @param reason the {@code ErrorInfo} reason; empty for none
     * @param message the description
     * @return the status
     */
    static com.google.rpc.Status status(Status.Code code, String reason, String message) {
        com.google.rpc.Status.Builder status = com.google.rpc.Status.newBuilder()
                .setCode(code.value())
                .setMessage(message);
        if (!reason.isEmpty()) {
            status.addDetails(Any.pack(ErrorInfo.newBuilder().setReason(reason).setDomain(DOMAIN).build()));
        }
        return status.build();
    }
}
