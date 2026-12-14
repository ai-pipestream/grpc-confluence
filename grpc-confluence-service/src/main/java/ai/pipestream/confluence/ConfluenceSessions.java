package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.v1.*;
import ai.pipestream.sync.v1.Connection;
import ai.pipestream.sync.v1.ConnectionKind;
import ai.pipestream.sync.v1.ConnectionOutput;
import ai.pipestream.sync.v1.ConnectionServiceGrpc;
import ai.pipestream.sync.v1.GetConnectionRequest;
import io.grpc.Status;
import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.time.Duration;

/**
 * The connections the service answers for: the process-default connection and
 * the catalog connections, each read through {@code ConnectionService} and cached
 * with its REST client.
 */
final class ConfluenceSessions implements AutoCloseable {

    private final ConfluenceConnectorConfig config;
    private final ConfluenceClient client;
    private final ConfluenceMapper mapper;
    private final ConnectionServiceGrpc.ConnectionServiceBlockingStub connections;
    /** The request budget of each catalog connection's client, and the crawl worker limit. */
    private final ConfluenceLimits limits;
    /** The client of each catalog connection, by connection id. */
    private final Map<String, CatalogClient> catalogClients =
            new ConcurrentHashMap<>();
    private final AtomicInteger catalogClientsBuilt =
            new AtomicInteger();
    private final AtomicInteger httpClientsBuilt =
            new AtomicInteger();
    /** The catalog's row of each catalog connection, kept for {@link ConfluenceLimits#catalogCache()}. */
    private final Map<String, CatalogRow> catalogRows =
            new ConcurrentHashMap<>();
    private final AtomicInteger catalogReads =
            new AtomicInteger();
    /** Time source of the catalog cache. */
    private volatile Clock clock = Clock.systemUTC();
    /** The HTTP client of every catalog connection and inline probe; built on first use. */
    private HttpClient catalogHttp;
    private boolean closed;

    /**
     * Creates the sessions of a service.
     *
     * @param config process-default connector config; {@code null} when only
     *        catalog connections are used
     * @param client process-default REST client; {@code null} when {@code config} is
     * @param connections {@code ConnectionService} stub; {@code null} when the
     *        catalog is not configured
     * @param limits the request budget of each catalog connection's client
     */
    ConfluenceSessions(ConfluenceConnectorConfig config, ConfluenceClient client,
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections, ConfluenceLimits limits) {
        if (config == null && connections == null) {
            throw new IllegalArgumentException("config or ConnectionService stub is required");
        }
        this.config = config;
        this.client = client;
        this.mapper = config == null ? null : new ConfluenceMapper(config.baseUrl());
        this.connections = connections;
        this.limits = Objects.requireNonNull(limits, "limits");
    }

    /** @return the request budget and crawl limits */
    ConfluenceLimits limits() {
        return limits;
    }

    /** @return the process-default connector config, or {@code null} */
    ConfluenceConnectorConfig config() {
        return config;
    }

    /** @return the {@code ConnectionService} stub, or {@code null} */
    ConnectionServiceGrpc.ConnectionServiceBlockingStub connections() {
        return connections;
    }

    /** Shuts down the HTTP client of the catalog connections, if one was built. */
    @Override
    public synchronized void close() {
        closed = true;
        if (catalogHttp != null) {
            catalogHttp.shutdownNow();
        }
    }

    Session session(String connectionId) {
        if (connectionId == null || connectionId.isBlank()
                || connectionId.equals(SyncTableChangeSink.DEFAULT_CONNECTION_ID)) {
            if (config == null || client == null) {
                throw Status.FAILED_PRECONDITION
                        .withDescription("connection_id is required")
                        .asRuntimeException();
            }
            return new Session(SyncTableChangeSink.DEFAULT_CONNECTION_ID, config, client,
                    mapper, ConnectionOutput.getDefaultInstance());
        }
        if (connections == null) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("ConnectionService is not configured")
                    .asRuntimeException();
        }
        Connection row = catalogConnection(connectionId);
        if (row.getKind() != ConnectionKind.CONNECTION_KIND_UNSPECIFIED
                && row.getKind() != ConnectionKind.CONNECTION_KIND_CONFLUENCE) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("connection " + connectionId + " is not Confluence")
                    .asRuntimeException();
        }
        if (row.getBaseUrl().isBlank() || row.getEmail().isBlank() || row.getToken().isBlank()) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("connection " + connectionId + " is missing credentials")
                    .asRuntimeException();
        }
        ConfluenceConnectorConfig resolved = ConfluenceConnectorConfig.builder()
                .baseUrl(row.getBaseUrl())
                .email(row.getEmail())
                .apiToken(row.getToken())
                .spaces(row.getSpaceKeysList())
                .build();
        return new Session(row.getConnectionId(), resolved,
                catalogClient(row.getConnectionId(), resolved),
                new ConfluenceMapper(resolved.baseUrl()), row.getOutput());
    }

    /**
     * The catalog's row for {@code connectionId}, secret included: the one
     * read within the last {@link ConfluenceLimits#catalogCache()}, else a new
     * read. Concurrent callers of one connection wait for one read. A failed
     * read is not kept.
     */
    private Connection catalogConnection(String connectionId) {
        if (limits.catalogCache().isZero()) {
            return readConnection(connectionId);
        }
        return catalogRows.computeIfAbsent(connectionId, id -> new CatalogRow())
                .get(connectionId);
    }

    private Connection readConnection(String connectionId) {
        catalogReads.incrementAndGet();
        return connections.getConnection(GetConnectionRequest.newBuilder()
                .setConnectionId(connectionId)
                .setIncludeSecret(true)
                .build()).getConnection();
    }

    /** One catalog connection as last read, and when it is read again. */
    private final class CatalogRow {
        private final ReentrantLock lock =
                new ReentrantLock();
        private Connection row;
        private Instant expires;

        Connection get(String connectionId) {
            lock.lock();
            try {
                Instant now = clock.instant();
                if (row == null || !now.isBefore(expires)) {
                    row = readConnection(connectionId);
                    expires = plus(now, limits.catalogCache());
                }
                return row;
            } finally {
                lock.unlock();
            }
        }
    }

    /** {@code instant + ttl}, or {@link Instant#MAX} when that is past it. */
    private static Instant plus(Instant instant, Duration ttl) {
        try {
            return instant.plus(ttl);
        } catch (DateTimeException | ArithmeticException e) {
            return Instant.MAX;
        }
    }

    /**
     * The reads of a connection from the catalog so far.
     *
     * @return the number of {@code GetConnection} calls
     */
    int catalogReads() {
        return catalogReads.get();
    }

    /**
     * Sets the time source of the catalog cache.
     *
     * @param clock the time source
     */
    void catalogClock(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** One catalog connection's client and the fingerprint of the credentials it was built for. */
    private static final class CatalogClient {
        private final byte[] fingerprint;
        private final ConfluenceClient client;

        CatalogClient(byte[] fingerprint, ConfluenceClient client) {
            this.fingerprint = fingerprint;
            this.client = client;
        }
    }

    /**
     * The client of a catalog connection: the one built for it before, or a
     * new one in its place when the base URL, email or token changed.
     */
    private ConfluenceClient catalogClient(String connectionId, ConfluenceConnectorConfig resolved) {
        byte[] fingerprint = fingerprint(resolved);
        return catalogClients.compute(connectionId, (id, cached) -> {
            if (cached != null && MessageDigest.isEqual(cached.fingerprint, fingerprint)) {
                return cached;
            }
            CatalogClient built = new CatalogClient(fingerprint, newClient(resolved));
            catalogClientsBuilt.incrementAndGet();
            return built;
        }).client;
    }

    /** A client with its own request budget on the shared HTTP client. */
    ConfluenceClient newClient(ConfluenceConnectorConfig resolved) {
        return new ConfluenceClient(resolved.baseUrl(), resolved.email(), resolved.apiToken(),
                limits, catalogHttp());
    }

    private synchronized HttpClient catalogHttp() {
        if (closed) {
            throw Status.UNAVAILABLE.withDescription("the service is shut down").asRuntimeException();
        }
        if (catalogHttp == null) {
            catalogHttp = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(20)).build();
            httpClientsBuilt.incrementAndGet();
        }
        return catalogHttp;
    }

    /** SHA-256 over the base URL, email and token of a connection, each with its length. */
    private static byte[] fingerprint(ConfluenceConnectorConfig resolved) {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        for (String part : List.of(resolved.baseUrl(), resolved.email(), resolved.apiToken())) {
            byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return digest.digest();
    }

    /**
     * The clients built for catalog connections so far, replacements included.
     *
     * @return the number of clients built
     */
    int catalogClientsBuilt() {
        return catalogClientsBuilt.get();
    }

    /**
     * The catalog connections that have a client now.
     *
     * @return the number of cached clients
     */
    int catalogClientCount() {
        return catalogClients.size();
    }

    /**
     * The HTTP clients this service built so far.
     *
     * @return the number of HTTP clients built; at most 1
     */
    int httpClientsBuilt() {
        return httpClientsBuilt.get();
    }
}
