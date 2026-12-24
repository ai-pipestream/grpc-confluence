package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfArchives;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetCheckpointResponse;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.ListSinkBindingStatesRequest;
import ai.pipestream.integration.v1.ProbeConnectionRequest;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.integration.v1.WriteEntityRequest;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Calls a running core as an operator does: registers the connector and the sinks, connects one site, writes
 * to it, runs passes and lists the rows.
 */
final class CoreOperator {

    /** The connection of the site, and the directory of its bundle: {@code confluence/conn-1}. */
    static final String CONNECTION = "conn-1";

    /** A check that may read files. */
    interface Check {
        void run() throws IOException;
    }

    /** How long one call waits for a core that is starting and for its answer. */
    private static final long CALL_SECONDS = 300;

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
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = catalog();
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(connector).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId(CONNECTION).setConnectorId(ConfluenceKinds.CONNECTOR_ID).setDisplayName("test site")
                .setSettings(Any.pack(settings))
                .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken(apiToken).build()))).build());
        registerSink(sink);
        bind(okf("okf-bundle", bundles));
    }

    /**
     * Registers a sink.
     *
     * @param endpoint where the core reaches it
     */
    void registerSink(String endpoint) {
        catalog().registerSink(RegisterSinkRequest.newBuilder().setEndpoint(endpoint).build());
    }

    /**
     * Registers a hook that runs after each new revision of some kinds.
     *
     * @param hookId its id
     * @param endpoint where the core reaches it
     * @param timeout how long one call may take
     * @param kinds the kinds
     */
    void registerHook(String hookId, String endpoint, Duration timeout, String... kinds) {
        catalog().registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder().setHookId(hookId)
                .setVersion("1").setConnectorId(ConfluenceKinds.CONNECTOR_ID).setAction(Action.ACTION_EXTRACT)
                .setPhase(HookPhase.HOOK_PHASE_POST).addAllKinds(List.of(kinds)).setEndpoint(endpoint)
                .setTimeout(seconds(timeout))).build());
    }

    /**
     * Binds a sink to the connection.
     *
     * @param binding the binding; its connection is set here
     */
    void bind(SinkBinding.Builder binding) {
        catalog().putSinkBinding(PutSinkBindingRequest.newBuilder()
                .setBinding(binding.setConnectionId(CONNECTION)).build());
    }

    /**
     * A binding of the OKF sink to a bundle that is written, archives included, a second after its last change.
     *
     * @param bindingId the binding
     * @param directory the directory the sink writes to, on the sink's host
     */
    static SinkBinding.Builder okf(String bindingId, String directory) {
        return okf(bindingId, okf(directory));
    }

    /**
     * A binding of the OKF sink that holds back the archives of its bundle.
     *
     * @param bindingId the binding
     * @param directory the directory the sink writes to, on the sink's host
     * @param archives the archives it writes
     * @param interval the shortest time between two writes of them
     */
    static SinkBinding.Builder okf(String bindingId, String directory, OkfArchives archives, Duration interval) {
        return okf(bindingId, okf(directory).setArchives(archives).setArchiveInterval(seconds(interval)));
    }

    private static OkfSinkSettings.Builder okf(String directory) {
        return OkfSinkSettings.newBuilder().setFilesystem(FilesystemSinkSettings.newBuilder().setDirectory(directory))
                .setQuiet(seconds(Duration.ofSeconds(1)));
    }

    private static SinkBinding.Builder okf(String bindingId, OkfSinkSettings.Builder settings) {
        return SinkBinding.newBuilder().setBindingId(bindingId).setSinkId("okf")
                .setSettings(Any.pack(settings.build()));
    }

    private static com.google.protobuf.Duration seconds(Duration duration) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(duration.toSeconds()).build();
    }

    /** An entity of the connection. */
    static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId(ConfluenceKinds.CONNECTOR_ID).setConnectionId(CONNECTION)
                .setKind(kind).setNativeId(nativeId).build();
    }

    /**
     * Writes one entity through the core.
     *
     * @param ref the entity, or the parent of a new one
     * @param operation what to do
     * @param patch the vendor's request
     * @return the receipt of the connector
     */
    WriteReceipt write(EntityRef ref, WriteOperation operation, Message patch) {
        return entities(Duration.ofSeconds(CALL_SECONDS)).writeEntity(WriteEntityRequest.newBuilder().setRef(ref)
                .setOperation(operation).setPatch(Any.pack(patch)).build()).getReceipt();
    }

    /**
     * Runs one pass with security that deletes the rows of what is gone from what it lists in full.
     *
     * @param resume whether it starts from the stored cursors
     * @param patience how long it may take
     * @return its log, which ends with the completed marker
     */
    List<WatchRunResponse> extract(boolean resume, Duration patience) {
        return log(start(resume), patience);
    }

    /**
     * Starts the pass {@link #extract} runs.
     *
     * @param resume whether it starts from the stored cursors
     * @return the id of the run
     */
    String start(boolean resume) {
        return entities(Duration.ofSeconds(CALL_SECONDS)).startExtract(StartExtractRequest.newBuilder()
                .setConnectionId(CONNECTION).setIncludeSecurity(true).setResume(resume).setReconcile(true).build())
                .getRun().getRunId();
    }

    /** Whether the core reaches the connector and the connector the site. */
    boolean probe() {
        try {
            return entities(Duration.ofSeconds(CALL_SECONDS)).probeConnection(ProbeConnectionRequest.newBuilder()
                    .setConnectionId(CONNECTION).build()).getResult().getOk();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.UNAVAILABLE) {
                return false;
            }
            throw e;
        }
    }

    /** The log of a run up to its completed marker. */
    List<WatchRunResponse> log(String runId, Duration patience) {
        List<WatchRunResponse> log = new ArrayList<>();
        entities(patience).watchRun(WatchRunRequest.newBuilder().setRunId(runId).build()).forEachRemaining(log::add);
        return log;
    }

    /**
     * Starts a watch run with security that sweeps a scope in full when its last full sweep is too long ago, and
     * follows its log.
     *
     * @param poll the wait between two passes
     * @param fullPass how long a full sweep counts
     * @return the log of the run
     */
    WatchedRun watch(Duration poll, Duration fullPass) {
        WatchedRun run = new WatchedRun(entities(Duration.ofSeconds(CALL_SECONDS)).startWatch(StartWatchRequest
                .newBuilder().setConnectionId(CONNECTION).setIncludeSecurity(true).setPollInterval(seconds(poll))
                .setFullPassInterval(seconds(fullPass)).build()).getRun().getRunId());
        EntityServiceGrpc.newStub(core).watchRun(WatchRunRequest.newBuilder().setRunId(run.runId()).build(), run);
        return run;
    }

    /** A run as it is now. */
    Run run(String runId) {
        return entities(Duration.ofSeconds(CALL_SECONDS)).getRun(GetRunRequest.newBuilder().setRunId(runId).build())
                .getRun();
    }

    /** Ends a run. */
    Run cancel(String runId) {
        return entities(Duration.ofSeconds(CALL_SECONDS)).cancelRun(CancelRunRequest.newBuilder().setRunId(runId)
                .build()).getRun();
    }

    /** The stored checkpoint of the connection: an entry for each scope a pass has finished. */
    List<ScopeCursor> checkpoint() {
        List<ScopeCursor> cursors = new ArrayList<>();
        GetCheckpointRequest.Builder request = GetCheckpointRequest.newBuilder().setConnectionId(CONNECTION);
        GetCheckpointResponse page;
        do {
            page = LedgerServiceGrpc.newBlockingStub(core).withWaitForReady()
                    .withDeadlineAfter(CALL_SECONDS, TimeUnit.SECONDS).getCheckpoint(request.build());
            cursors.addAll(page.getCheckpoint().getCursorsList());
            request.setPageToken(page.getNextPageToken());
        } while (!page.getNextPageToken().isEmpty());
        return cursors;
    }

    /** How the deliveries to a binding stand. */
    SinkBindingState state(String bindingId) {
        return entities(Duration.ofSeconds(CALL_SECONDS)).listSinkBindingStates(ListSinkBindingStatesRequest
                .newBuilder().addBindingIds(bindingId).build()).getStates(0);
    }

    /**
     * Why a run failed.
     *
     * @param runId the run
     * @return the code and the message of its error
     */
    String failure(String runId) {
        com.google.rpc.Status error = run(runId).getError();
        return Status.fromCodeValue(error.getCode()).getCode() + " " + error.getMessage();
    }

    /** Every row of the connection. */
    List<Asset> rows() {
        LedgerServiceGrpc.LedgerServiceBlockingStub ledger = LedgerServiceGrpc.newBlockingStub(core).withWaitForReady()
                .withDeadlineAfter(CALL_SECONDS, TimeUnit.SECONDS);
        List<Asset> rows = new ArrayList<>();
        ListAssetsRequest.Builder request = ListAssetsRequest.newBuilder().setConnectionId(CONNECTION);
        do {
            ListAssetsResponse page = ledger.listAssets(request.build());
            rows.addAll(page.getAssetsList());
            request.setPageToken(page.getNextPageToken());
        } while (!request.getPageToken().isEmpty());
        return rows;
    }

    /** How many rows the ledger returns when a request names no page size, when it has more. */
    int page() {
        return LedgerServiceGrpc.newBlockingStub(core).withWaitForReady()
                .withDeadlineAfter(CALL_SECONDS, TimeUnit.SECONDS)
                .listAssets(ListAssetsRequest.newBuilder().setConnectionId(CONNECTION).build()).getAssetsCount();
    }

    /** The row of an entity; empty when the core has none. */
    Optional<Asset> row(EntityRef ref) {
        return rows().stream().filter(row -> row.getRef().equals(ref)).findFirst();
    }

    /** What a binding was last sent of a row; the default instance before the first delivery. */
    static SinkDelivery delivery(Asset row, String bindingId) {
        return row.getDeliveriesList().stream().filter(delivery -> delivery.getBindingId().equals(bindingId))
                .findFirst().orElseGet(SinkDelivery::getDefaultInstance);
    }

    /**
     * True when a binding has acknowledged the last change of a row. A row deleted before the sink took it is
     * never sent.
     */
    static boolean delivered(Asset row, String bindingId) {
        long delivered = delivery(row, bindingId).getDeliveredRowVersion();
        return delivered >= row.getChangePosition() || delivered == 0 && row.hasDeletedAt();
    }

    private CatalogServiceGrpc.CatalogServiceBlockingStub catalog() {
        return CatalogServiceGrpc.newBlockingStub(core).withWaitForReady()
                .withDeadlineAfter(CALL_SECONDS, TimeUnit.SECONDS);
    }

    private EntityServiceGrpc.EntityServiceBlockingStub entities(Duration patience) {
        return EntityServiceGrpc.newBlockingStub(core).withWaitForReady()
                .withDeadlineAfter(patience.toSeconds(), TimeUnit.SECONDS);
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
