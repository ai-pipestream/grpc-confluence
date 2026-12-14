package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.SyncResponse;
import com.google.protobuf.DescriptorProtos;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.reflection.v1.ServerReflectionGrpc;
import io.grpc.reflection.v1.ServerReflectionRequest;
import io.grpc.reflection.v1.ServerReflectionResponse;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import ai.pipestream.sync.v1.Connection;
import ai.pipestream.sync.v1.ConnectionKind;
import ai.pipestream.sync.v1.ConnectionServiceGrpc;
import ai.pipestream.sync.v1.GetConnectionRequest;
import ai.pipestream.sync.v1.GetConnectionResponse;
import ai.pipestream.sync.v1.GetSettingsRequest;
import ai.pipestream.sync.v1.GetSettingsResponse;
import com.google.protobuf.ByteString;
import java.time.Clock;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The service as a whole against the fake REST server: connections read from the catalog, and
 * reflection.
 */
class ConfluenceGrpcServiceTest extends ConfluenceRpcTestBase {

    /**
     * A connection catalog holding the one connection {@code tenant-a}, and a
     * facade with no process-default client that resolves it.
     */
    private final class CatalogStack implements AutoCloseable {
        private final AtomicReference<Connection> row = new AtomicReference<>();
        /** The time the service's catalog cache sees. */
        private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-01T00:00:00Z"));
        /** When set, every {@code GetConnection} fails with this status. */
        private final AtomicReference<Status> catalogDown = new AtomicReference<>();
        private final ConfluenceGrpcService service;
        private final Server catalogServer;
        private final ManagedChannel catalogChannel;
        private final Server facadeServer;
        private final ManagedChannel facadeChannel;
        private final ConfluenceServiceGrpc.ConfluenceServiceBlockingStub facade;

        CatalogStack() throws Exception {
            token("token-123");
            String catalogName = InProcessServerBuilder.generateName();
            catalogServer = InProcessServerBuilder.forName(catalogName).directExecutor()
                    .addService(new ConnectionServiceGrpc.ConnectionServiceImplBase() {
                        @Override
                        public void getConnection(GetConnectionRequest request,
                                StreamObserver<GetConnectionResponse> observer) {
                            if (catalogDown.get() != null) {
                                observer.onError(catalogDown.get().asRuntimeException());
                                return;
                            }
                            observer.onNext(GetConnectionResponse.newBuilder()
                                    .setConnection(row.get()).build());
                            observer.onCompleted();
                        }

                        @Override
                        public void getSettings(GetSettingsRequest request,
                                StreamObserver<GetSettingsResponse> observer) {
                            observer.onNext(GetSettingsResponse
                                    .getDefaultInstance());
                            observer.onCompleted();
                        }
                    }).build().start();
            catalogChannel = InProcessChannelBuilder.forName(catalogName).directExecutor().build();
            service = ConfluenceGrpcService.builder()
                    .catalog(ConnectionServiceGrpc.newBlockingStub(catalogChannel))
                    .limits(new ConfluenceLimits(8, 0, 16))
                    .build();
            service.sessions().catalogClock(new Clock() {
                @Override
                public ZoneId getZone() {
                    return ZoneOffset.UTC;
                }

                @Override
                public Clock withZone(ZoneId zone) {
                    return this;
                }

                @Override
                public Instant instant() {
                    return now.get();
                }
            });
            String facadeName = InProcessServerBuilder.generateName();
            facadeServer = InProcessServerBuilder.forName(facadeName)
                    .executor(Executors.newVirtualThreadPerTaskExecutor())
                    .addService(service).build().start();
            facadeChannel = InProcessChannelBuilder.forName(facadeName).build();
            facade = ConfluenceServiceGrpc.newBlockingStub(facadeChannel);
        }

        /** Sets the API token the catalog holds for the connection. */
        void token(String token) {
            row.set(Connection.newBuilder()
                    .setConnectionId("tenant-a")
                    .setKind(ConnectionKind.CONNECTION_KIND_CONFLUENCE)
                    .setBaseUrl(fake.baseUrl())
                    .setEmail("bot@pipestream.ai")
                    .setToken(token)
                    .build());
        }

        /** Moves the catalog cache's clock forward. */
        void advance(Duration step) {
            now.updateAndGet(t -> t.plus(step));
        }

        /** A full Sync of the connection; its resume cursor. */
        String sync() {
            List<SyncResponse> events = new ArrayList<>();
            facade.sync(SyncRequest.newBuilder().setConnectionId("tenant-a").build())
                    .forEachRemaining(events::add);
            return events.getLast().getResumeCursor();
        }

        @Override
        public void close() {
            facadeChannel.shutdownNow();
            catalogChannel.shutdownNow();
            facadeServer.shutdownNow();
            catalogServer.shutdownNow();
            service.close();
        }
    }

    private static String basicAuth(String token) {
        return "Basic " + Base64.getEncoder()
                .encodeToString(("bot@pipestream.ai:" + token).getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void rpcsOnOneCatalogConnectionShareOneClientAndOneHttpClient() throws Exception {
        stubWorkspace();
        try (CatalogStack catalog = new CatalogStack();
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            // Two Syncs of the connection at the same time, then a third.
            var first = pool.submit(catalog::sync);
            var second = pool.submit(catalog::sync);
            assertThat(first.get(60, TimeUnit.SECONDS)).isNotBlank();
            assertThat(second.get(60, TimeUnit.SECONDS)).isNotBlank();
            assertThat(catalog.sync()).isNotBlank();

            assertThat(catalog.service.sessions().catalogClientsBuilt()).isEqualTo(1);
            assertThat(catalog.service.sessions().catalogClientCount()).isEqualTo(1);
            assertThat(catalog.service.sessions().httpClientsBuilt()).isEqualTo(1);

            // Another rpc on the connection, and a probe of credentials given inline.
            assertThat(catalog.facade.probeConnection(ProbeConnectionRequest.newBuilder()
                    .setConnectionId("tenant-a").build()).getOk()).isTrue();
            assertThat(catalog.facade.probeConnection(ProbeConnectionRequest.newBuilder()
                    .setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai").setToken("token-789")
                    .build()).getOk()).isTrue();

            assertThat(catalog.service.sessions().catalogClientsBuilt()).isEqualTo(1);
            assertThat(catalog.service.sessions().catalogClientCount()).isEqualTo(1);
            assertThat(catalog.service.sessions().httpClientsBuilt()).isEqualTo(1);
            assertThat(fake.requests().getLast().authorization()).isEqualTo(basicAuth("token-789"));
        }
    }

    @Test
    void aChangedCredentialReplacesTheClientOfTheConnection() throws Exception {
        stubWorkspace();
        try (CatalogStack catalog = new CatalogStack()) {
            catalog.sync();
            assertThat(fake.requests()).isNotEmpty()
                    .allSatisfy(request -> assertThat(request.authorization())
                            .isEqualTo(basicAuth("token-123")));
            assertThat(catalog.service.sessions().catalogClientsBuilt()).isEqualTo(1);

            catalog.token("token-456");
            fake.clearRequests();
            // Within the catalog cache time the connection as read before is used.
            catalog.advance(ConfluenceLimits.DEFAULT_CATALOG_CACHE.minusSeconds(1));
            catalog.sync();
            assertThat(fake.requests()).isNotEmpty()
                    .allSatisfy(request -> assertThat(request.authorization())
                            .isEqualTo(basicAuth("token-123")));
            assertThat(catalog.service.sessions().catalogReads()).isEqualTo(1);

            fake.clearRequests();
            catalog.advance(Duration.ofSeconds(1));
            catalog.sync();

            assertThat(catalog.service.sessions().catalogReads()).isEqualTo(2);
            assertThat(fake.requests()).isNotEmpty()
                    .allSatisfy(request -> assertThat(request.authorization())
                            .isEqualTo(basicAuth("token-456")));
            assertThat(catalog.service.sessions().catalogClientsBuilt()).isEqualTo(2);
            assertThat(catalog.service.sessions().catalogClientCount()).isEqualTo(1);
            assertThat(catalog.service.sessions().httpClientsBuilt()).isEqualTo(1);

            // The same credentials again keep the client.
            catalog.advance(ConfluenceLimits.DEFAULT_CATALOG_CACHE);
            catalog.sync();
            assertThat(catalog.service.sessions().catalogReads()).isEqualTo(3);
            assertThat(catalog.service.sessions().catalogClientsBuilt()).isEqualTo(2);
        }
    }

    @Test
    void aBurstOfRpcsOnOneConnectionReadsTheCatalogOnce() throws Exception {
        stubWorkspace();
        try (CatalogStack catalog = new CatalogStack();
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Boolean>> probes = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                probes.add(pool.submit(() -> catalog.facade.probeConnection(
                        ProbeConnectionRequest.newBuilder().setConnectionId("tenant-a").build())
                        .getOk()));
            }
            for (var probe : probes) {
                assertThat(probe.get(60, TimeUnit.SECONDS)).isTrue();
            }
            catalog.sync();

            assertThat(catalog.service.sessions().catalogReads()).isEqualTo(1);
        }
    }

    @Test
    void aConnectionReadWithinTheCacheTimeIsUsedWhileTheCatalogIsDown() throws Exception {
        stubWorkspace();
        try (CatalogStack catalog = new CatalogStack()) {
            catalog.sync();
            catalog.catalogDown.set(Status.UNAVAILABLE.withDescription("catalog down"));

            assertThat(catalog.sync()).isNotBlank();

            // Once the cache time has passed the catalog is read again, and its failure is the rpc's.
            catalog.advance(ConfluenceLimits.DEFAULT_CATALOG_CACHE);
            assertThatThrownBy(catalog::sync).isInstanceOf(StatusRuntimeException.class);
            assertThat(catalog.service.sessions().catalogReads()).isEqualTo(2);

            // A failed read is not kept: the next rpc reads again.
            catalog.catalogDown.set(null);
            assertThat(catalog.sync()).isNotBlank();
            assertThat(catalog.service.sessions().catalogReads()).isEqualTo(3);
        }
    }

    @Test
    void reflectionServesTheServiceDescriptor() throws Exception {
        ServerReflectionGrpc.ServerReflectionStub reflection =
                ServerReflectionGrpc.newStub(channel);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<ServerReflectionResponse> response = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        StreamObserver<ServerReflectionRequest> requests = reflection.serverReflectionInfo(
                new StreamObserver<>() {
                    @Override
                    public void onNext(ServerReflectionResponse value) {
                        response.set(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        error.set(t);
                        done.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        done.countDown();
                    }
                });
        requests.onNext(ServerReflectionRequest.newBuilder()
                .setFileContainingSymbol("ai.pipestream.confluence.v1.ConfluenceService")
                .build());
        requests.onCompleted();

        assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(error.get()).isNull();
        assertThat(response.get().hasFileDescriptorResponse()).isTrue();
        List<String> files = new ArrayList<>();
        for (ByteString bytes
                : response.get().getFileDescriptorResponse().getFileDescriptorProtoList()) {
            files.add(DescriptorProtos.FileDescriptorProto.parseFrom(bytes).getName());
        }
        assertThat(files).contains(
                "ai/pipestream/confluence/v1/confluence_service.proto");
    }
}
