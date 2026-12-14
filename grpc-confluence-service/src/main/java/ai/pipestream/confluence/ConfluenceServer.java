package ai.pipestream.confluence;

import ai.pipestream.sync.v1.Connection;
import ai.pipestream.sync.v1.ConnectionKind;
import ai.pipestream.sync.v1.ConnectionServiceGrpc;
import ai.pipestream.sync.v1.CreateConnectionRequest;
import io.grpc.BindableService;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import ai.pipestream.okf.OkfOutput;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;

/**
 * The standalone Confluence gRPC server: reads its configuration from the environment (listed in
 * the README's "Confluence proxy" section), serves on Netty with reflection and health, and runs
 * handlers on virtual threads.
 */
public final class ConfluenceServer {

    /** Environment variable for the gRPC listen port. */
    public static final String ENV_GRPC_PORT = "CONFLUENCE_GRPC_PORT";
    /** Environment variable for the inline attachment byte cap. */
    public static final String ENV_ATTACHMENT_MAX_BYTES = "CONFLUENCE_ATTACHMENT_MAX_BYTES";
    /** Environment variable for the most bytes in one message of a download stream. */
    public static final String ENV_DOWNLOAD_MAX_CHUNK_BYTES = "CONFLUENCE_DOWNLOAD_MAX_CHUNK_BYTES";
    /** Default gRPC listen port when {@link #ENV_GRPC_PORT} is unset. */
    public static final int DEFAULT_GRPC_PORT = 9095;

    private static final System.Logger LOG = System.getLogger(ConfluenceServer.class.getName());

    private ConfluenceServer() {
    }

    /**
     * Starts the proxy from the process environment and blocks until shutdown.
     *
     * @param args unused
     * @throws Exception if the server cannot start or is interrupted
     */
    public static void main(String[] args) throws Exception {
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig
                .tryFromEnvironment(System.getenv()).orElse(null);
        List<AutoCloseable> closables = new ArrayList<>();
        Sinks sinks = sinks(config, closables);
        ChangeSink downstream = sinks.downstream();
        SyncTableChangeSink ledgerSink = sinks.ledgerSink();
        ConnectionServiceGrpc.ConnectionServiceBlockingStub connections = sinks.connections();
        if (config == null && connections == null) {
            throw new IllegalStateException("CONFLUENCE_BASE_URL or SYNC_TABLE_TARGET is required");
        }
        ConfluenceLimits limits = ConfluenceLimits.fromEnvironment(System.getenv());
        ConfluenceClient client = config == null ? null
                : new ConfluenceClient(config.baseUrl(), config.email(), config.apiToken(), limits);
        ConfluenceGrpcService service = ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .attachmentMaxBytes(longSetting(System.getenv(), ENV_ATTACHMENT_MAX_BYTES,
                        ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES))
                .downstream(downstream)
                .catalog(connections)
                .ledgerSink(ledgerSink)
                .downloadMaxChunkBytes(intSetting(System.getenv(), ENV_DOWNLOAD_MAX_CHUNK_BYTES,
                        ConfluenceGrpcService.DEFAULT_DOWNLOAD_MAX_CHUNK_BYTES))
                .limits(limits)
                .build();
        closables.add(service);
        if (client != null) {
            closables.add(client);
        }
        ForgeEventQueue queue = ForgeEventQueue.fromEnvironment(
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build());
        if (queue != null) {
            LOG.log(System.Logger.Level.INFO, "grpc-confluence Forge event queue on");
        }
        ConfluenceChangeGrpcService changes = new ConfluenceChangeGrpcService(service, queue,
                Clock.systemUTC(), RereadRetry.fromEnvironment(System.getenv()),
                ContentInventory.Settings.fromEnvironment(System.getenv()));
        ConfluenceConnectorGrpcService connector = new ConfluenceConnectorGrpcService(limits,
                RereadRetry.fromEnvironment(System.getenv()));
        closables.add(connector);
        Server server = startNetty(intSetting(System.getenv(), ENV_GRPC_PORT, DEFAULT_GRPC_PORT),
                service, changes, connector);
        closeOnShutdown(server, closables);
        LOG.log(System.Logger.Level.INFO,
                "grpc-confluence listening on port {0} (base url {1}, spaces {2})",
                server.getPort(),
                config == null ? "catalog-only" : config.baseUrl(),
                config == null ? "catalog" : (config.hasSpaceAllowlist() ? config.spaces() : "all"));
        server.awaitTermination();
    }

    /** Where every change a sync emits goes, and the catalog of connections, as the environment sets them. */
    private record Sinks(ChangeSink downstream, SyncTableChangeSink ledgerSink,
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections) {
    }

    /**
     * Opens the sinks the environment sets: Kafka, the sync table ledger with its catalog of
     * connections, and the output SPI or OKF. Each opened resource is added to {@code closables}.
     */
    private static Sinks sinks(ConfluenceConnectorConfig config, List<AutoCloseable> closables)
            throws Exception {
        List<ChangeSink> sinks = new ArrayList<>();
        SyncTableChangeSink ledgerSink = null;
        ConnectionServiceGrpc.ConnectionServiceBlockingStub connections = null;
        if (KafkaChangeSink.enabled()) {
            KafkaChangeSink kafka = KafkaChangeSink.fromEnvironment();
            sinks.add(kafka);
            closables.add(kafka);
            LOG.log(System.Logger.Level.INFO, "grpc-confluence kafka sink active on {0}",
                    System.getenv(KafkaChangeSink.ENV_BOOTSTRAP_SERVERS));
        }
        if (SyncTableChangeSink.enabled()) {
            String target = System.getenv(SyncTableChangeSink.ENV_TARGET);
            boolean plaintext = !"false".equalsIgnoreCase(
                    Objects.toString(System.getenv(SyncTableChangeSink.ENV_PLAINTEXT),
                            "true"));
            ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(target.trim());
            if (plaintext) {
                builder.usePlaintext();
            }
            ManagedChannel catalog = builder.build();
            closables.add(catalog::shutdownNow);
            connections = ConnectionServiceGrpc.newBlockingStub(catalog);
            ledgerSink = new SyncTableChangeSink(catalog);
            closables.add(ledgerSink);
            seedDefaultConnection(connections, config);
            LOG.log(System.Logger.Level.INFO, "grpc-confluence ConnectionService + ledger on {0}",
                    target);
        }
        if (OutputChangeSink.enabled()) {
            OutputChangeSink output = OutputChangeSink.fromEnvironment();
            sinks.add(output);
            closables.add(output);
        } else if (OkfChangeSink.enabled()) {
            sinks.add(OkfChangeSink.fromEnvironment());
            LOG.log(System.Logger.Level.INFO, "grpc-confluence OKF sink active dir={0} zip={1} warc={2}",
                    System.getenv(OkfOutput.ENV_DIR),
                    System.getenv(OkfOutput.ENV_ZIP),
                    System.getenv(OkfOutput.ENV_WARC));
        }
        ChangeSink downstream = null;
        if (!sinks.isEmpty()) {
            downstream = sinks.size() == 1 ? sinks.get(0) : new CompositeChangeSink(sinks);
        }
        return new Sinks(downstream, ledgerSink, connections);
    }

    /** Stops {@code server} and closes {@code closables} when the process shuts down. */
    private static void closeOnShutdown(Server server, List<AutoCloseable> closables) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.shutdown();
            try {
                if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
                for (AutoCloseable closable : closables) {
                    closable.close();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                server.shutdownNow();
            } catch (Exception e) {
                LOG.log(System.Logger.Level.WARNING, "sink close failed: {0}", e.toString());
            }
        }, "grpc-confluence-shutdown"));
    }

    private static void seedDefaultConnection(
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections,
            ConfluenceConnectorConfig config) {
        if (config == null) {
            return;
        }
        try {
            connections.createConnection(CreateConnectionRequest.newBuilder()
                    .setConnection(Connection.newBuilder()
                            .setConnectionId(SyncTableChangeSink.DEFAULT_CONNECTION_ID)
                            .setKind(ConnectionKind.CONNECTION_KIND_CONFLUENCE)
                            .setDisplayName("default")
                            .setBaseUrl(config.baseUrl())
                            .setEmail(config.email())
                            .setToken(config.apiToken())
                            .addAllSpaceKeys(config.spaces()))
                    .build());
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.INFO, "default connection seed: {0}", e.getMessage());
        }
    }

    /**
     * Binds {@code service} on Netty with reflection, health, and a virtual-thread executor.
     *
     * @param service the gRPC service to serve
     * @param port the listen port
     * @return the started server
     * @throws IOException if the port cannot be bound
     */
    public static Server startNetty(BindableService service, int port) throws IOException {
        return startNetty(port, service);
    }

    /**
     * Binds {@code services} on Netty with reflection, health, and a virtual-thread executor.
     *
     * @param port the listen port
     * @param services the gRPC services to serve
     * @return the started server
     * @throws IOException if the port cannot be bound
     */
    public static Server startNetty(int port, BindableService... services) throws IOException {
        HealthStatusManager health = new HealthStatusManager();
        NettyServerBuilder builder = NettyServerBuilder.forPort(port)
                .executor(Executors.newVirtualThreadPerTaskExecutor());
        for (BindableService service : services) {
            builder.addService(service);
        }
        Server server = builder
                .addService(health.getHealthService())
                .addService(ProtoReflectionServiceV1.newInstance())
                .build().start();
        health.setStatus("", HealthCheckResponse.ServingStatus.SERVING);
        return server;
    }

    /**
     * Reads a whole-number setting.
     *
     * @param env the environment to read
     * @param name the variable's name
     * @param fallback the value when the variable is unset or blank
     * @return the variable's value, or {@code fallback}
     * @throws IllegalArgumentException when the variable is set to something that is not a whole
     *         number that fits an {@code int}; the message names the variable
     */
    static int intSetting(Map<String, String> env, String name, int fallback) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number (got \"" + value
                    + "\")");
        }
    }

    /**
     * Reads a whole-number setting that may exceed an {@code int}.
     *
     * @param env the environment to read
     * @param name the variable's name
     * @param fallback the value when the variable is unset or blank
     * @return the variable's value, or {@code fallback}
     * @throws IllegalArgumentException when the variable is set to something that is not a whole
     *         number; the message names the variable
     */
    static long longSetting(Map<String, String> env, String name, long fallback) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number (got \"" + value
                    + "\")");
        }
    }
}
