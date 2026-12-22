package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.catalog.LedgerPositions;
import ai.pipestream.integration.entity.CelTransformCompiler;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.ledger.LedgerGrpcService;
import ai.pipestream.integration.ledger.LedgerWriteGrpcService;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import com.google.protobuf.Any;
import io.grpc.BindableService;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;

import java.io.IOException;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Executors;

/**
 * The connector platform around one connector service, in process: the
 * platform's catalog and its in-memory ledger, each served over gRPC, with
 * the connector registered under the endpoint {@code confluence}.
 */
final class PlatformStack implements AutoCloseable {

    private static final String ENDPOINT = "confluence";

    private final String prefix = InProcessServerBuilder.generateName() + "-";
    private final List<Server> servers = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final Catalog catalog;
    private final ConnectorServiceGrpc.ConnectorServiceBlockingStub connector;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;

    private PlatformStack(ConfluenceConnectorGrpcService service) throws IOException, SQLException {
        serve(ENDPOINT, service);
        Ledger rows = new Ledger();
        serve("ledger", new LedgerWriteGrpcService(rows), new LedgerGrpcService(rows));
        ManagedChannel ledgerChannel = channel("ledger");
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        catalog = Catalog.builder()
                .seal(AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(key)))
                .ledger(LedgerPositions.over(ledgerChannel))
                .endpoints(target -> InProcessChannelBuilder.forName(prefix + target).build())
                .transformCompiler(new CelTransformCompiler())
                .build();
        connector = ConnectorServiceGrpc.newBlockingStub(channel(ENDPOINT));
        ledger = LedgerServiceGrpc.newBlockingStub(ledgerChannel);
        ledgerWrite = LedgerWriteServiceGrpc.newBlockingStub(ledgerChannel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(ENDPOINT).build());
    }

    /**
     * Starts the stack and registers the connector in the catalog.
     *
     * @param service the connector service; the caller closes it
     * @return the running stack
     * @throws IOException when a server cannot start
     * @throws SQLException when the catalog cannot open its store
     */
    static PlatformStack start(ConfluenceConnectorGrpcService service) throws IOException, SQLException {
        return new PlatformStack(service);
    }

    /** The connector, called as the platform core calls it. */
    ConnectorServiceGrpc.ConnectorServiceBlockingStub connector() {
        return connector;
    }

    /** The connector's streaming calls, called as the platform core calls them. */
    ConnectorServiceGrpc.ConnectorServiceStub connectorAsync() {
        return ConnectorServiceGrpc.newStub(connector.getChannel());
    }

    /** The ledger's read service. */
    LedgerServiceGrpc.LedgerServiceBlockingStub ledger() {
        return ledger;
    }

    /** The ledger's write service. */
    LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite() {
        return ledgerWrite;
    }

    /**
     * Creates a connection of the connector in the catalog.
     *
     * @param settings the connection's settings
     * @param token the API token the catalog keeps sealed
     * @return the stored connection
     */
    Connection connect(ConnectorSettings settings, String token) {
        return connect(settings, ConnectorSecrets.newBuilder().setApiToken(token).build());
    }

    /**
     * Creates a connection of the connector in the catalog.
     *
     * @param settings the connection's settings
     * @param secrets the secrets the catalog keeps sealed
     * @return the stored connection
     */
    Connection connect(ConnectorSettings settings, ConnectorSecrets secrets) {
        return catalog.createConnection(CreateConnectionRequest.newBuilder()
                .setConnection(Connection.newBuilder()
                        .setConnectorId(ConfluenceKinds.CONNECTOR_ID)
                        .setDisplayName("test site")
                        .setSettings(Any.pack(settings))
                        .setSecrets(Any.pack(secrets)))
                .build()).getConnection();
    }

    /** What the catalog hands a call for a connection: its settings and unsealed secrets. */
    ConnectionContext context(String connectionId) {
        return catalog.context(connectionId);
    }

    private void serve(String name, BindableService... services) throws IOException {
        InProcessServerBuilder builder = InProcessServerBuilder.forName(prefix + name)
                .executor(Executors.newVirtualThreadPerTaskExecutor());
        for (BindableService one : services) {
            builder.addService(one);
        }
        servers.add(builder.build().start());
    }

    private ManagedChannel channel(String name) {
        ManagedChannel channel = InProcessChannelBuilder.forName(prefix + name).build();
        channels.add(channel);
        return channel;
    }

    @Override
    public void close() {
        channels.forEach(ManagedChannel::shutdownNow);
        servers.forEach(Server::shutdownNow);
        catalog.close();
    }
}
