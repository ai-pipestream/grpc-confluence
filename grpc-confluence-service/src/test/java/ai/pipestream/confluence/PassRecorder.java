package ai.pipestream.confluence;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.DeleteAssetRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.MarkAssetSeenRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.ReconcileRequest;
import ai.pipestream.integration.v1.ReconcileScopeRequest;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RecordAssetResponse;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.ScopeProgress;
import com.google.protobuf.CodedOutputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Stands in for the platform core on one Extract pass: begins the pass in
 * the ledger, records every change as an asset whose revision is the
 * fingerprint of its envelope, marks the row of each entity error as seen,
 * deletes what a marker's enumerated kinds no longer hold, and merges the
 * marker's cursor into the checkpoint.
 */
final class PassRecorder {

    /**
     * What one pass sent and what the ledger made of it.
     *
     * @param runId the run id the rows were recorded under
     * @param changes every change, in order
     * @param scopes every scope marker, in order
     * @param completed the pass marker; null when the stream ended without one
     * @param wrote the entities whose change wrote a new revision
     * @param replayed the upserts the ledger already held unchanged
     * @param accessWritten the replays whose access changed
     * @param deleted the rows deleted by a delete change or by a marker's reconcile
     * @param checkpoint the checkpoint after the last cursor; null when no marker carried one
     * @param errors the entity errors, in order; each entity's row was marked as seen
     * @param progress where the sweeps went on, in order
     */
    record Pass(String runId, List<Change> changes, List<ScopeCompleted> scopes, PassCompleted completed,
            List<EntityRef> wrote, int replayed, int accessWritten, List<EntityRef> deleted,
            Checkpoint checkpoint, List<EntityError> errors, List<ScopeProgress> progress) {

        /** How many changes wrote a new revision. */
        int written() {
            return wrote.size();
        }

        /** The cursor of each scope whose marker carried one, in order. */
        List<ScopeCursor> cursors() {
            return scopes.stream().filter(marker -> !marker.getCursor().isEmpty())
                    .map(PassRecorder::cursor).toList();
        }

        /** The entities of the upserts, in order. */
        List<Entity> entities() {
            return changes.stream()
                    .filter(change -> change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT)
                    .map(Change::getEntity).toList();
        }
    }

    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger;

    /**
     * Creates a recorder over a ledger.
     *
     * @param ledger the ledger's write service
     */
    PassRecorder(LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger) {
        this.ledger = ledger;
    }

    /**
     * Records one pass.
     *
     * @param connectionId the connection the pass ran for
     * @param events the Extract stream
     * @return what was sent and recorded
     */
    Pass record(String connectionId, Iterator<ExtractResponse> events) {
        String runId = UUID.randomUUID().toString();
        long begin = ledger.beginPass(BeginPassRequest.newBuilder()
                .setConnectionId(connectionId).setRunId(runId).build()).getPosition();
        List<Change> changes = new ArrayList<>();
        List<ScopeCompleted> scopes = new ArrayList<>();
        List<EntityRef> deleted = new ArrayList<>();
        PassCompleted completed = null;
        Checkpoint checkpoint = null;
        List<EntityRef> wrote = new ArrayList<>();
        List<EntityError> errors = new ArrayList<>();
        List<ScopeProgress> progress = new ArrayList<>();
        int replayed = 0;
        int accessWritten = 0;
        while (events.hasNext()) {
            ExtractEvent event = events.next().getEvent();
            switch (event.getEventCase()) {
                case CHANGE -> {
                    Change change = event.getChange();
                    changes.add(change);
                    if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
                        ledger.deleteAsset(DeleteAssetRequest.newBuilder()
                                .setRef(change.getEntity().getRef()).setRunId(runId)
                                .setCursor(change.getCursor()).setObservedAt(change.getOccurredAt()).build())
                                .forEachRemaining(row -> deleted.add(row.getAsset().getRef()));
                    } else {
                        RecordAssetResponse recorded = ledger.recordAsset(RecordAssetRequest.newBuilder()
                                .setAsset(asset(change, runId)).build());
                        if (recorded.getWritten()) {
                            wrote.add(change.getEntity().getRef());
                        } else {
                            replayed++;
                        }
                        if (recorded.getAccessWritten()) {
                            accessWritten++;
                        }
                    }
                }
                case ENTITY_ERROR -> {
                    errors.add(event.getEntityError());
                    ledger.markAssetSeen(MarkAssetSeenRequest.newBuilder()
                            .setRef(event.getEntityError().getRef()).setRunId(runId).build());
                }
                case SCOPE_COMPLETED -> {
                    ScopeCompleted scope = event.getScopeCompleted();
                    scopes.add(scope);
                    if (scope.getEnumeratedKindsCount() > 0 && scope.hasScope()) {
                        ledger.reconcileScope(ReconcileScopeRequest.newBuilder()
                                .setConnectionId(connectionId).setRunId(runId).setScope(scope.getScope())
                                .addAllKinds(scope.getEnumeratedKindsList()).setBeginPosition(begin)
                                .setObservedAt(scope.getCompletedAt()).build())
                                .forEachRemaining(row -> deleted.add(row.getAsset().getRef()));
                    } else if (scope.getEnumeratedKindsCount() > 0) {
                        ledger.reconcile(ReconcileRequest.newBuilder()
                                .setConnectionId(connectionId).setRunId(runId)
                                .addAllKinds(scope.getEnumeratedKindsList()).setBeginPosition(begin)
                                .setObservedAt(scope.getCompletedAt()).build())
                                .forEachRemaining(row -> deleted.add(row.getAsset().getRef()));
                    }
                    if (!scope.getCursor().isEmpty()) {
                        checkpoint = ledger.putCheckpoint(PutCheckpointRequest.newBuilder()
                                .setCheckpoint(Checkpoint.newBuilder().setConnectionId(connectionId).setRunId(runId)
                                        .addCursors(cursor(scope)))
                                .setBeginPosition(begin).build()).getCheckpoint();
                    }
                }
                case SCOPE_PROGRESS -> progress.add(event.getScopeProgress());
                case PASS_COMPLETED -> {
                    completed = event.getPassCompleted();
                    assertThat(completed.getCursorsList()).as("the cursors come with the markers").isEmpty();
                }
                default -> throw new AssertionError("an event the pass was not expected to send: " + event);
            }
        }
        return new Pass(runId, List.copyOf(changes), List.copyOf(scopes), completed, List.copyOf(wrote), replayed,
                accessWritten, List.copyOf(deleted), checkpoint, List.copyOf(errors), List.copyOf(progress));
    }

    /** The cursor a marker carries, as the platform hands it to the next pass. */
    static ScopeCursor cursor(ScopeCompleted marker) {
        return ScopeCursor.newBuilder().setScope(marker.getScope()).setCursor(marker.getCursor()).build();
    }

    /**
     * Records one entity read outside a pass, as the platform records what
     * its own Fetch or Discover read.
     *
     * @param entity the envelope
     * @return the ledger's answer: whether it wrote a new revision
     */
    RecordAssetResponse recordOne(Entity entity) {
        return ledger.recordAsset(RecordAssetRequest.newBuilder()
                .setAsset(asset(Change.newBuilder().setEntity(entity).build(), UUID.randomUUID().toString()))
                .build());
    }

    /** The ledger row of an upsert; an entity with no revision takes its fingerprint as one. */
    private static Asset asset(Change change, String runId) {
        Entity entity = change.getEntity();
        String fingerprint = fingerprint(entity);
        Asset.Builder asset = Asset.newBuilder()
                .setRef(entity.getRef())
                .setRevisionId(entity.getRevisionId().isEmpty() ? fingerprint : entity.getRevisionId())
                .setFingerprint(fingerprint)
                .addAllParents(entity.getParentsList())
                .setTitle(entity.getTitle())
                .setSourceUri(entity.getSourceUri())
                .setPartial(entity.getPartial())
                .setRunId(runId)
                .setCursor(change.getCursor());
        if (entity.hasContent()) {
            asset.setContent(entity.getContent());
        }
        if (entity.hasModifiedAt()) {
            asset.setModifiedAt(entity.getModifiedAt());
        }
        if (entity.hasObservedAt()) {
            asset.setObservedAt(entity.getObservedAt());
        }
        if (entity.hasScope()) {
            asset.setScope(entity.getScope());
        }
        if (entity.hasAccess()) {
            asset.setAccess(entity.getAccess());
        }
        return asset.build();
    }

    /**
     * The SHA-256 of an envelope without what a re-read of the same revision
     * may change: when it was observed, its access, and where its bytes are.
     *
     * @param entity the envelope
     * @return the fingerprint, in hex
     */
    static String fingerprint(Entity entity) {
        Entity.Builder stable = entity.toBuilder().clearObservedAt().clearAccess().clearFingerprint()
                .clearPreviousRevisionId().clearAttributes();
        if (stable.getContent().hasReference()) {
            stable.setContent(stable.getContent().toBuilder().clearReference());
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        CodedOutputStream out = CodedOutputStream.newInstance(bytes);
        out.useDeterministicSerialization();
        try {
            stable.build().writeTo(out);
            out.flush();
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
