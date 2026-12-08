package ai.pipestream.confluence;

import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import io.grpc.stub.StreamObserver;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Calls the connector platform's Write as one stream of frames. */
final class WriteCalls {

    private WriteCalls() {
    }

    /**
     * Sends the frames of one Write call and half-closes it.
     *
     * @param connector the connector's streaming stub
     * @param frames the frames, in order
     * @return the final response of each write by write id, once the call
     *         completes; failed with the call's status when the call fails,
     *         or with an {@link AssertionError} when a write is answered
     *         twice or with a response that is not final
     */
    static CompletableFuture<Map<String, WriteResponse>> send(ConnectorServiceGrpc.ConnectorServiceStub connector,
            WriteRequest... frames) {
        CompletableFuture<Map<String, WriteResponse>> done = new CompletableFuture<>();
        Map<String, WriteResponse> answers = new LinkedHashMap<>();
        StreamObserver<WriteRequest> call = connector.write(new StreamObserver<>() {
            @Override
            public void onNext(WriteResponse response) {
                if (!response.hasAck() && !response.hasError()) {
                    done.completeExceptionally(
                            new AssertionError("write " + response.getWriteId() + " got a response that is not final"));
                } else if (answers.put(response.getWriteId(), response) != null) {
                    done.completeExceptionally(
                            new AssertionError("write " + response.getWriteId() + " was answered twice"));
                }
            }

            @Override
            public void onError(Throwable t) {
                done.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                done.complete(answers);
            }
        });
        for (WriteRequest frame : frames) {
            call.onNext(frame);
        }
        call.onCompleted();
        return done;
    }
}
