package ai.pipestream.confluence;

import com.google.rpc.ErrorInfo;
import com.google.rpc.RetryInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import com.google.protobuf.Any;
import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/** The statuses and {@code ErrorInfo} reasons the platform's {@code ConnectorService} ends a failed call with. */
class ConnectorErrorsTest {

    @Test
    void rejectedCredentialsAreUnauthenticatedWithTheContractsReason() throws Exception {
        StatusRuntimeException failure = ConnectorErrors.of(
                new ConfluenceApiException(401, "{\"message\":\"no\"}"));

        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(failure.getStatus().getDescription()).contains("401");
        assertThat(reasons(failure)).containsExactly("UPSTREAM_UNAUTHENTICATED");
    }

    @Test
    void aScopeTheTokenWasNotGrantedIsPermissionDeniedWithNoSignInReason() throws Exception {
        StatusRuntimeException failure = ConnectorErrors.of(new ConfluenceApiException(401,
                "{\"code\":401,\"message\":\"Unauthorized; scope does not match\"}"));

        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(failure.getStatus().getDescription()).contains("scope does not match");
        assertThat(reasons(failure)).isEmpty();
    }

    @Test
    void aThrottledRequestIsResourceExhaustedWithTheReasonAndTheWaitConfluenceNamed() throws Exception {
        StatusRuntimeException failure = ConnectorErrors.of(
                new ConfluenceApiException(429, "{}", 7));

        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(reasons(failure)).containsExactly("RATE_LIMITED");
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        assertThat(status.getDetailsList()).filteredOn(detail -> detail.is(RetryInfo.class)).singleElement()
                .satisfies(detail -> assertThat(detail.unpack(RetryInfo.class).getRetryDelay().getSeconds())
                        .isEqualTo(7));
    }

    @Test
    void otherFailuresKeepTheStatusOfTheConnectorsOwnServiceAndCarryNoReason() throws Exception {
        assertThat(ConnectorErrors.of(new ConfluenceApiException(403, "{}"))
                .getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(ConnectorErrors.of(new ConfluenceApiException(404, "{}"))
                .getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        StatusRuntimeException unreachable = ConnectorErrors.of(new IOException("connection refused"));
        assertThat(unreachable.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(reasons(unreachable)).isEmpty();
    }

    @Test
    void aStatusAHandlerBuiltIsKeptWithItsDetails() throws Exception {
        StatusRuntimeException tooLarge = ConnectorErrors.contentTooLarge("attachment a1 is 9 bytes, above max_bytes 4");

        StatusRuntimeException failure = ConnectorErrors.of(tooLarge);

        assertThat(failure).isSameAs(tooLarge);
        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(reasons(failure)).containsExactly("CONTENT_TOO_LARGE");
    }

    /** The reasons of the {@code ErrorInfo} details of a failure, each in the contract's domain. */
    static List<String> reasons(StatusRuntimeException failure) throws Exception {
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        if (status == null) {
            return List.of();
        }
        List<String> reasons = new ArrayList<>();
        for (Any detail : status.getDetailsList()) {
            if (detail.is(ErrorInfo.class)) {
                ErrorInfo info = detail.unpack(ErrorInfo.class);
                assertThat(info.getDomain()).isEqualTo("integration.pipestream.ai");
                reasons.add(info.getReason());
            }
        }
        return reasons;
    }
}
