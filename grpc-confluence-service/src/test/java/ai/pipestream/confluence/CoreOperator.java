package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import io.grpc.Channel;
import io.grpc.Status;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Calls a running core as an operator does: registers the connector and the OKF sink, connects one site,
 * runs passes and lists the rows.
 */
final class CoreOperator {

    /** The connection of the site, and the directory of its bundle: {@code confluence/conn-1}. */
    static final String CONNECTION = "conn-1";

    /** A check that may read files. */
    interface Check {
        void run() throws IOException;
    }

    private final Channel core;

    /**
     * Creates an operator.
     *
     * @param core a channel to the core, with a token it accepts
     */
    CoreOperator(Channel core) {
        this.core = core;
    }

    /**
     * Registers the connector and the sink, and connects a site whose entities the sink writes to a bundle.
     *
     * @param connector where the core reaches the connector
     * @param sink where the core reaches the OKF sink
     * @param settings the settings of the connection
     * @param apiToken the API token of the connection
     * @param bundles the directory the sink writes to, on the sink's host
     */
    void connect(String connector, String sink, ConnectorSettings settings, String apiToken, String bundles) {
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(core);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(connector).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId(CONNECTION).setConnectorId(ConfluenceKinds.CONNECTOR_ID).setDisplayName("test site")
                .setSettings(Any.pack(settings))
                .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken(apiToken).build()))).build());
        catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(sink).build());
        catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("okf-bundle").setSinkId("okf").setConnectionId(CONNECTION)
                .setSettings(Any.pack(OkfSinkSettings.newBuilder()
                        .setFilesystem(FilesystemSinkSettings.newBuilder().setDirectory(bundles))
                        .setQuiet(com.google.protobuf.Duration.newBuilder().setSeconds(1)).build()))).build());
    }

    /**
     * Runs one pass with security.
     *
     * @param resume whether it starts from the stored cursors
     * @param patience how long it may take
     * @return its log, which ends with the completed marker
     */
    List<WatchRunResponse> extract(boolean resume, Duration patience) {
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(core);
        String runId = entities.startExtract(StartExtractRequest.newBuilder().setConnectionId(CONNECTION)
                .setIncludeSecurity(true).setResume(resume).build()).getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        entities.withDeadlineAfter(patience.toSeconds(), TimeUnit.SECONDS)
                .watchRun(WatchRunRequest.newBuilder().setRunId(runId).build()).forEachRemaining(log::add);
        return log;
    }

    /**
     * Why a run failed.
     *
     * @param runId the run
     * @return the code and the message of its error
     */
    String failure(String runId) {
        com.google.rpc.Status error = EntityServiceGrpc.newBlockingStub(core)
                .getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun().getError();
        return Status.fromCodeValue(error.getCode()).getCode() + " " + error.getMessage();
    }

    /** Every row of the connection. */
    List<Asset> rows() {
        LedgerServiceGrpc.LedgerServiceBlockingStub ledger = LedgerServiceGrpc.newBlockingStub(core);
        List<Asset> rows = new ArrayList<>();
        ListAssetsRequest.Builder request = ListAssetsRequest.newBuilder().setConnectionId(CONNECTION);
        do {
            ListAssetsResponse page = ledger.listAssets(request.build());
            rows.addAll(page.getAssetsList());
            request.setPageToken(page.getNextPageToken());
        } while (!request.getPageToken().isEmpty());
        return rows;
    }

    /** The revision, the row version and the last delivered row version of each row, by asset id. */
    static Map<String, String> versions(List<Asset> rows) {
        Map<String, String> versions = new TreeMap<>();
        rows.forEach(row -> versions.put(row.getAssetId(), row.getRevisionId() + " " + row.getRowVersion() + " "
                + row.getDeliveriesList().stream().map(SinkDelivery::getDeliveredRowVersion).toList()));
        return versions;
    }

    /**
     * Repeats a check until it passes.
     *
     * @param patience how long it may fail; after that its failure is the test's
     * @param check the check
     */
    static void eventually(Duration patience, Check check) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + patience.toNanos();
        while (true) {
            try {
                check.run();
                return;
            } catch (AssertionError | IOException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
    }
}
