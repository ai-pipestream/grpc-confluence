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

    private ConnectorErrors() {
    }

    /**
     * Maps a failure of a call. A status a handler built is kept as it is.
     * A 401 of Confluence is UNAUTHENTICATED with UPSTREAM_UNAUTHENTICATED,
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
        ConfluenceGrpcService.Failure mapped = ConfluenceGrpcService.Failure.of(failure);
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
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(Status.Code.FAILED_PRECONDITION.value())
                .setMessage(message)
                .addDetails(Any.pack(ErrorInfo.newBuilder().setReason(CONTENT_TOO_LARGE).setDomain(DOMAIN).build()))
                .build());
    }
}
