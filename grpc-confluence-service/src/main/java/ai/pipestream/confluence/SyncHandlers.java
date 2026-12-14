package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.sync.v1.ConnectionOutput;
import ai.pipestream.sync.v1.GetSettingsRequest;
import ai.pipestream.sync.v1.RecordProbeRequest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/** {@code Sync} and {@code ProbeConnection}. */
final class SyncHandlers extends ConfluenceHandlers {

    SyncHandlers(Shared shared) {
        super(shared);
    }

    /** A crawler over the connection's credentials that emits to {@code sink}. */
    ConfluenceCrawler crawler(String connectionId, ChangeSink sink) {
        Session session = session(connectionId);
        return new ConfluenceCrawler(session.config(), session.client(), sink, limits.crawlWorkers());
    }

    /** The space keys a Sync of {@code request} covers; empty = every space. */
    List<String> spaceScope(SyncRequest request) {
        if (!request.getSpaceKeysList().isEmpty()) {
            return request.getSpaceKeysList();
        }
        ConfluenceConnectorConfig config = session(request.getConnectionId()).config();
        return config.hasSpaceAllowlist() ? List.copyOf(config.spaces()) : List.of();
    }

    void sync(SyncRequest request, StreamObserver<SyncResponse> observer) {
        sync(request, observer, null);
    }

    /**
     * A Sync whose passes find deletes by absence against {@code inventory}
     * ({@link ConfluenceCrawler#reconcileWith}); {@code null} = none.
     */
    void sync(SyncRequest request, StreamObserver<SyncResponse> observer,
            ContentInventory inventory) {
        try {
            Session session = session(request.getConnectionId());
            ConfluenceConnectorConfig effective = effectiveConfig(session.config(), request);
            Object lock = new Object();
            AtomicReference<String> runId = new AtomicReference<>("");
            List<ChangeSink> extras = new ArrayList<>();
            extras.add(observerSink(request, observer, lock, runId));
            if (ledgerSink != null) {
                // The ledger reconciles only on a full sweep, see below.
                extras.add(ledgerSink.boundTo(session.connectionId()));
            }
            OutputChangeSink runtimeOutput = bindOutput(session);
            if (runtimeOutput != null) {
                extras.add(runtimeOutput);
            }
            if (downstream != null) {
                extras.add(downstream.forConnection(session.connectionId()));
            }
            ChangeSink sink = extras.size() == 1 ? extras.get(0) : new CompositeChangeSink(extras);
            ConfluenceCrawler crawler = new ConfluenceCrawler(effective, session.client(), sink,
                    limits.crawlWorkers());
            if (inventory != null) {
                crawler.reconcileWith(inventory);
            }
            try {
                String resumeCursor;
                if (request.getSinceCursor().isBlank()) {
                    resumeCursor = crawler.crawl();
                    // A crawl of a requested subset of spaces cannot prove
                    // absence outside those spaces: only a crawl of all the
                    // connection covers is a full sweep, which lets the
                    // ledger soft-delete the rows it did not see and the
                    // outputs drop the records it did not emit. A crawl
                    // that emitted nothing at all proves nothing either.
                    boolean fullSweep = request.getSpaceKeysList().isEmpty()
                            && !runId.get().isEmpty();
                    sink.completeRun(runId.get(), fullSweep);
                } else {
                    resumeCursor = crawler.crawlIncremental(request.getSinceCursor(),
                            request.getCqlChangeStep());
                    // The outputs still write their end-of-run artifacts for
                    // an incremental pass; nothing is reconciled.
                    sink.completeRun(request.getSinceCursor(), false);
                }
                synchronized (lock) {
                    observer.onNext(SyncResponse.newBuilder().setResumeCursor(resumeCursor).build());
                    observer.onCompleted();
                }
            } finally {
                if (runtimeOutput != null) {
                    runtimeOutput.close();
                }
            }
        } catch (Throwable t) {
            fail(observer, t);
        }
    }

    /** The connection's config, narrowed to the spaces the request names. */
    private static ConfluenceConnectorConfig effectiveConfig(ConfluenceConnectorConfig config, SyncRequest request) {
        if (request.getSpaceKeysList().isEmpty()) {
            return config;
        }
        return new ConfluenceConnectorConfig(config.baseUrl(), config.email(), config.apiToken(),
                request.getSpaceKeysList(), config.pageSize(), config.bodyFormat(), config.maxAttachmentBytes());
    }

    /**
     * The sink that sends a Sync's changes and snapshots to its caller, under
     * {@code lock}; it keeps the cursor of the first change in {@code runId}.
     */
    private static ChangeSink observerSink(SyncRequest request, StreamObserver<SyncResponse> observer, Object lock,
            AtomicReference<String> runId) {
        return new ChangeSink() {
            @Override
            public void emit(ConfluenceChange change) {
                runId.compareAndSet("", change.getCursor());
                ConfluenceChange out = request.getIncludeBodies() ? change : stripBodies(change);
                VALIDATOR.requireValid(out);
                synchronized (lock) {
                    observer.onNext(SyncResponse.newBuilder().setChange(out).build());
                }
            }

            @Override
            public void snapshot(ConfluenceSnapshot snapshot) {
                VALIDATOR.requireValid(snapshot);
                synchronized (lock) {
                    observer.onNext(SyncResponse.newBuilder().setSnapshot(snapshot).build());
                }
            }
        };
    }

    void probeConnection(ProbeConnectionRequest request,
            StreamObserver<ProbeConnectionResponse> observer) {
        String connectionId = request.getConnectionId();
        try {
            Session session;
            if (!request.getBaseUrl().isBlank() && !request.getEmail().isBlank()
                    && !request.getToken().isBlank()) {
                ConfluenceConnectorConfig inline = ConfluenceConnectorConfig.builder()
                        .baseUrl(request.getBaseUrl())
                        .email(request.getEmail())
                        .apiToken(request.getToken())
                        .build();
                session = new Session(connectionId, inline, sessions.newClient(inline),
                        new ConfluenceMapper(inline.baseUrl()),
                        ConnectionOutput.getDefaultInstance());
            } else {
                session = session(connectionId);
            }
            int cap = request.getLimit() > 0 ? request.getLimit() : 5;
            List<String> keys = new ArrayList<>();
            try {
                walk(session, "/api/v2/spaces", Map.of(
                        "limit", String.valueOf(session.config().pageSize()),
                        "description-format", "view"), node -> {
                    if (keys.size() < cap) {
                        Space space = requireValid(session.mapper().toSpace(node));
                        keys.add(space.getKey().isBlank() ? space.getId() : space.getKey());
                    }
                }, () -> keys.size() >= cap);
            } catch (IOException e) {
                // The probe itself ran; per the ProbeConnectionResponse contract
                // a bad token or unreachable Confluence is an ok=false result,
                // not an rpc failure. Only catalog-resolution problems (unknown
                // connection, wrong kind, missing credentials) fail the rpc.
                recordProbe(connectionId, false, String.valueOf(e.getMessage()));
                observer.onNext(ProbeConnectionResponse.newBuilder()
                        .setOk(false)
                        .setConnectionId(connectionId)
                        .setErrorMessage(String.valueOf(e.getMessage()))
                        .build());
                observer.onCompleted();
                return;
            }
            recordProbe(connectionId, true, null);
            observer.onNext(ProbeConnectionResponse.newBuilder()
                    .setOk(true)
                    .setConnectionId(connectionId)
                    .addAllSpaceKeys(keys)
                    .build());
            observer.onCompleted();
        } catch (Throwable t) {
            recordProbe(connectionId, false, String.valueOf(t.getMessage()));
            fail(observer, t);
        }
    }

    private void recordProbe(String connectionId, boolean ok, String errorMessage) {
        if (connections == null || connectionId.isBlank()) {
            return;
        }
        try {
            RecordProbeRequest.Builder record = RecordProbeRequest.newBuilder()
                    .setConnectionId(connectionId)
                    .setOk(ok);
            if (!ok) {
                record.setErrorMessage(errorMessage);
            }
            connections.recordProbe(record.build());
        } catch (RuntimeException ignored) {
            // catalog update is best-effort
        }
    }

    /**
     * Opens the output a Sync of {@code session} writes to: the connection's
     * own, else the process output from the catalog's settings.
     *
     * <p>Only "no output configured" returns {@code null}. An operator who
     * configured an output expects every Sync to write to it, so a store
     * that is not loaded or cannot be opened fails the rpc with
     * {@code FAILED_PRECONDITION}, and a catalog that cannot say what the
     * process output is fails it with {@code UNAVAILABLE} (or
     * {@code INTERNAL} when the catalog refuses the read).
     *
     * @param session the resolved connection
     * @return the sink, or {@code null} when no output is configured
     */
    private OutputChangeSink bindOutput(Session session) {
        ConnectionOutput output = session.output();
        if (!OutputChangeSink.configured(output)) {
            if (connections == null) {
                return null;
            }
            try {
                output = connections.getSettings(GetSettingsRequest.getDefaultInstance())
                        .getSettings()
                        .getOutput();
            } catch (StatusRuntimeException e) {
                // The catalog's own code is not this call's: its
                // PERMISSION_DENIED would read as Confluence's.
                Status status = switch (e.getStatus().getCode()) {
                    case UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, CANCELLED, ABORTED ->
                            Status.UNAVAILABLE;
                    default -> Status.INTERNAL;
                };
                String description = e.getStatus().getDescription();
                throw status.withDescription("connection catalog GetSettings failed, so the "
                        + "configured output is unknown: " + e.getStatus().getCode()
                        + (description == null ? "" : ": " + description))
                        .withCause(e).asRuntimeException();
            }
            if (!OutputChangeSink.configured(output)) {
                return null;
            }
        }
        try {
            return OutputChangeSink.from(output);
        } catch (IllegalStateException | IllegalArgumentException | UncheckedIOException e) {
            Throwable cause = e instanceof UncheckedIOException ? e.getCause() : e;
            throw Status.FAILED_PRECONDITION
                    .withDescription("the configured output could not be opened: "
                            + cause.getMessage())
                    .withCause(e).asRuntimeException();
        }
    }

    static ConfluenceChange stripBodies(ConfluenceChange change) {
        ConfluenceEntity entity = change.getEntity();
        ConfluenceEntity stripped = switch (entity.getEntityCase()) {
            case PAGE -> entity.toBuilder()
                    .setPage(entity.getPage().toBuilder().clearBody()).build();
            case BLOG_POST -> entity.toBuilder()
                    .setBlogPost(entity.getBlogPost().toBuilder().clearBody()).build();
            case COMMENT -> entity.toBuilder()
                    .setComment(entity.getComment().toBuilder().clearBody()).build();
            default -> entity;
        };
        return stripped == entity ? change : change.toBuilder().setEntity(stripped).build();
    }
}
