package ai.pipestream.confluence;

import ai.pipestream.server.GrpcTransport;

import java.util.Map;

/** The gRPC transports of tests that are not about who may call. */
final class Transports {

    /** No TLS, no tokens and no message limit. */
    static final GrpcTransport PLAINTEXT = GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));

    private Transports() {
    }
}
