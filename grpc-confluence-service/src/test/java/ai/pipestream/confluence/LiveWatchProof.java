package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.PassTrigger;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.WatchOptions;
import ai.pipestream.confluence.v1.WatchPassDetail;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.DeleteMode;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * The live proof of the connector platform's WatchChanges: watches one space
 * over two streams while it makes, changes and deletes one page through
 * Write, and checks the passes, the changes the Forge events arrive as, and
 * that an event leaves the Forge queue only once its frames are
 * acknowledged. Every outcome is a code that names no value of the site.
 */
final class LiveWatchProof {

    private static final String OK = "OK";
    private static final Duration PASS_WAIT = Duration.ofMinutes(20);
    private static final Duration ACK_WAIT = Duration.ofMinutes(2);
    /** How often the watch of a live run reads the Forge queue. */
    static final Duration EVENT_INTERVAL = Duration.ofSeconds(5);
    /** How long the Forge queue of a live run must hold no event of the page before the run ends. */
    static final Duration QUIET = Duration.ofSeconds(45);

    private final PlatformStack platform;
    private final String connectionId;
    private final EntityRef space;
    private final String run;
    private final ForgeEventQueue queue;
    private final Duration eventInterval;
    private final Duration quiet;
    private final PassRecorder recorder;
    private final Map<String, String> outcomes = new LinkedHashMap<>();
    private EntityRef page;

    /**
     * Creates the proof.
     *
     * @param platform the platform the connector is registered in
     * @param connectionId the connection to watch and write through; it names the Forge queue
     * @param space the space the run stays in
     * @param run the prefix of every title the run makes
     * @param queue the connection's Forge queue, to look at what it holds
     * @param eventInterval how often the watch reads the Forge queue
     * @param quiet how long the queue must hold no event of the page before the run ends
     */
    LiveWatchProof(PlatformStack platform, String connectionId, EntityRef space, String run, ForgeEventQueue queue,
            Duration eventInterval, Duration quiet) {
        this.platform = platform;
        this.connectionId = connectionId;
        this.space = space;
        this.run = run;
        this.queue = queue;
        this.eventInterval = eventInterval;
        this.quiet = quiet;
        this.recorder = new PassRecorder(platform.ledgerWrite());
    }

    /**
     * Runs every step and deletes the page when a step left it behind.
     *
     * @return the outcome of each step, by its label
     */
    Map<String, String> run() {
        try {
            steps();
        } catch (Exception e) {
            outcomes.put("the run", "ABORTED_" + (e instanceof StatusRuntimeException status
                    ? status.getStatus().getCode().name() : e.getClass().getSimpleName()));
        } finally {
            cleanUp();
        }
        return outcomes;
    }

    private void steps() throws Exception {
        PassCompleted firstPass;
        List<ScopeCursor> cursors;
        String pending;
        String changed;
        try (WatchCall first = WatchCall.open(platform.connectorAsync(), open().build())) {
            // The stream starts with a full pass, recorded as the platform records it.
            List<WatchChangesResponse> pass = pass("a watch with no cursor starts with a full pass", first);
            if (pass == null) {
                return;
            }
            firstPass = pass.getLast().getEvent().getPassCompleted();
            PassRecorder.Pass recorded = recorder.record(connectionId, WatchCall.asExtract(pass));
            cursors = recorded.cursors();
            outcomes.put("a watch with no cursor starts with a full pass", !firstPass.getFull() ? "NOT_FULL"
                    : trigger(firstPass) != PassTrigger.PASS_TRIGGER_START ? "TRIGGER"
                    : recorded.cursors().isEmpty() ? "NO_CURSOR"
                    : recorded.written() == 0 ? "NOTHING_RECORDED" : numbered(pass));

            // A page made through Write arrives as the change of its Forge event.
            WriteReceipt made = write("the page is made through Write", frame(header()
                    .setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(space)
                    .setPatch(Any.pack(CreatePageRequest.newBuilder().setTitle(run + " page")
                            .setBody(storage("<p>Watched by " + run + "</p>")).build()))));
            if (made == null) {
                return;
            }
            page = made.getEntity();
            String arrives = "the page's Forge event arrives as a change with the revision of the Write receipt"
                    + " and the event as its cause";
            WatchChangesResponse created = event(arrives, first, pass.getLast().getSequence(),
                    frame -> upsert(frame, made.getRevisionId()));
            if (created == null) {
                return;
            }
            Change change = created.getEvent().getChange();
            ConfluenceEvent cause = change.getCause().unpack(ConfluenceEvent.class);
            outcomes.put(arrives, !cause.getContentId().equals(page.getNativeId()) ? "CAUSE"
                    : change.getCursor().isEmpty() ? "NO_CURSOR" : OK);
            boolean written = recorder.recordOne(change.getEntity()).getWritten();
            boolean replay = !recorder.recordOne(fetch(page)).getWritten();
            outcomes.put("the event's envelope is the one Fetch reads (a new row, then a replay in the ledger)",
                    !written ? "NOT_NEW" : !replay ? "NOT_A_REPLAY" : OK);

            // The event stays in the Forge queue until its frames are acknowledged.
            String key = change.getCursor();
            TimeUnit.MILLISECONDS.sleep(eventInterval.multipliedBy(3).toMillis());
            outcomes.put("an event whose frames are not acknowledged stays in the Forge queue",
                    held().contains(key) ? OK : "NOT_HELD");
            outcomes.put("the event leaves the Forge queue once its frames are acknowledged",
                    awaitGone(first, key) ? OK : "STILL_QUEUED");

            // A change of the page arrives the same way; the stream ends before its ack.
            long before = first.frames().getLast().getSequence();
            WriteReceipt updated = write("the page is changed through Write", frame(header().setTarget(page)
                    .setPatch(Any.pack(UpdatePageRequest.newBuilder().setTitle(run + " page v2").build()))));
            if (updated == null) {
                return;
            }
            changed = updated.getRevisionId();
            String changes = "the change of the page arrives with the revision of its Write receipt";
            WatchChangesResponse update = event(changes, first, before, frame -> upsert(frame, changed));
            if (update == null) {
                return;
            }
            pending = update.getEvent().getChange().getCursor();
            outcomes.put(changes, changed.equals(made.getRevisionId()) ? "SAME_REVISION"
                    : recorder.recordOne(update.getEvent().getChange().getEntity()).getWritten() ? OK : "NOT_NEW");
        }
        TimeUnit.MILLISECONDS.sleep(eventInterval.multipliedBy(3).toMillis());
        outcomes.put("an event of a stream that ended without its ack stays in the Forge queue",
                held().contains(pending) ? OK : "NOT_HELD");

        try (WatchCall second = WatchCall.open(platform.connectorAsync(), open()
                .addAllSince(cursors).setLastFullPassAt(firstPass.getCompletedAt()).build())) {
            // A stream opened with the cursors of the last pass starts from them.
            String fromCursors = "a watch opened with cursors starts with a pass from them that sends the changed"
                    + " page";
            List<WatchChangesResponse> pass = pass(fromCursors, second);
            if (pass == null) {
                return;
            }
            PassCompleted completed = pass.getLast().getEvent().getPassCompleted();
            boolean sent = pass.stream().anyMatch(frame -> upsert(frame, changed)
                    && frame.getEvent().getChange().getSource() != ChangeSource.CHANGE_SOURCE_EVENT);
            outcomes.put(fromCursors, completed.getFull() ? "FULL" : !sent ? "PAGE_NOT_SENT" : numbered(pass));

            // The event the first stream did not acknowledge comes again.
            String comesAgain = "the event the first stream did not acknowledge comes again on the next (a replay"
                    + " in the ledger)";
            WatchChangesResponse again = event(comesAgain, second, 0, frame -> upsert(frame, changed));
            if (again == null) {
                return;
            }
            outcomes.put(comesAgain, !again.getEvent().getChange().getCursor().equals(pending) ? "ANOTHER_EVENT"
                    : recorder.recordOne(again.getEvent().getChange().getEntity()).getWritten() ? "NOT_A_REPLAY"
                    : OK);
            outcomes.put("it leaves the Forge queue once the second stream acknowledges it",
                    awaitGone(second, pending) ? OK : "STILL_QUEUED");

            // A delete arrives as a delete of the entity.
            long before = second.frames().getLast().getSequence();
            WriteResponse deleted = one(frame(header().setOperation(WriteOperation.WRITE_OPERATION_DELETE)
                    .setTarget(page).setDeleteMode(DeleteMode.DELETE_MODE_PERMANENT)));
            outcomes.put("the page is deleted through Write", deleted.hasAck() ? OK : code(deleted));
            if (!deleted.hasAck()) {
                return;
            }
            EntityRef gone = page;
            page = null;
            String deletes = "the delete of the page arrives as a delete change";
            if (event(deletes, second, before, frame -> frame.getEvent().getChange().getOperation()
                    == ChangeOperation.CHANGE_OPERATION_DELETE
                    && frame.getEvent().getChange().getEntity().getRef().equals(gone)) == null) {
                return;
            }
            outcomes.put(deletes, OK);
            outcomes.put("every event of the page has left the Forge queue after the last ack",
                    drain(second, gone.getNativeId()) ? OK : "STILL_QUEUED");

            second.complete();
            Status ended = second.awaitEnd();
            outcomes.put("a stream its caller closes ends without a failure", ended.isOk() ? OK
                    : ended.getCode().name());
        }
    }

    private void cleanUp() {
        if (page == null) {
            return;
        }
        String outcome;
        try {
            WriteResponse answer = one(frame(header().setOperation(WriteOperation.WRITE_OPERATION_DELETE)
                    .setTarget(page).setDeleteMode(DeleteMode.DELETE_MODE_PERMANENT)));
            outcome = answer.hasAck() ? "DELETED_AT_CLEANUP" : "LEFT_BEHIND " + code(answer);
        } catch (Exception e) {
            outcome = "LEFT_BEHIND " + e.getClass().getSimpleName();
        }
        outcomes.put("the page of a run that stopped early", outcome);
    }

    // ======================================================================
    // STEPS
    // ======================================================================

    private WatchOpen.Builder open() {
        return WatchOpen.newBuilder().setConnection(platform.context(connectionId)).setRunId(run)
                .setPollInterval(duration(Duration.ofHours(6)))
                .setOptions(Any.pack(WatchOptions.newBuilder()
                        .setEventInterval(duration(eventInterval)).build()));
    }

    /**
     * The frames of the first pass of a stream; when it does not end in time
     * the step's outcome says so and the answer is null.
     */
    private List<WatchChangesResponse> pass(String label, WatchCall call) throws InterruptedException {
        try {
            return call.awaitPass(1, PASS_WAIT);
        } catch (AssertionError e) {
            outcomes.put(label, call.ended() != null ? "STREAM_ENDED_" + call.ended().getCode().name()
                    : "NO_PASS_END");
            return null;
        }
    }

    /**
     * The first frame after a sequence that an event made and that matches;
     * when none arrives in time the step's outcome says what did and the
     * answer is null.
     */
    private WatchChangesResponse event(String label, WatchCall call, long after,
            Predicate<WatchChangesResponse> match) throws InterruptedException {
        Predicate<WatchChangesResponse> fromEvent = frame -> frame.getSequence() > after
                && frame.getEvent().hasChange()
                && frame.getEvent().getChange().getSource() == ChangeSource.CHANGE_SOURCE_EVENT;
        Predicate<WatchChangesResponse> wanted = fromEvent.and(match);
        try {
            return call.await("change of a Forge event", frames -> frames.stream().anyMatch(wanted),
                    ChangeScenarios.EVENT_WAIT).stream().filter(wanted).findFirst().orElseThrow();
        } catch (AssertionError e) {
            List<WatchChangesResponse> frames = call.frames();
            String pageId = page == null ? "" : page.getNativeId();
            outcomes.put(label, call.ended() != null ? "STREAM_ENDED_" + call.ended().getCode().name()
                    : frames.stream().filter(fromEvent).anyMatch(frame -> frame.getEvent().getChange().getEntity()
                            .getRef().getNativeId().equals(pageId)) ? "OTHER_CHANGE_OF_THE_PAGE"
                    : frames.stream().anyMatch(frame -> frame.getSequence() > after
                            && frame.getEvent().hasSourceEvent()) ? "ONLY_SOURCE_EVENTS"
                    : frames.stream().anyMatch(fromEvent) ? "ONLY_OTHER_EVENTS" : "NO_EVENT");
            return null;
        }
    }

    /** Whether a frame is the page of the run with a revision. */
    private boolean upsert(WatchChangesResponse frame, String revision) {
        Change change = frame.getEvent().getChange();
        return frame.getEvent().hasChange() && change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT
                && change.getEntity().getRef().equals(page) && change.getEntity().getRevisionId().equals(revision);
    }

    /** OK when the frames carry consecutive sequences. */
    private static String numbered(List<WatchChangesResponse> frames) {
        long next = frames.getFirst().getSequence();
        for (WatchChangesResponse frame : frames) {
            if (frame.getSequence() != next++) {
                return "SEQUENCE";
            }
        }
        return OK;
    }

    private static PassTrigger trigger(PassCompleted pass) throws Exception {
        return pass.getDetail().is(WatchPassDetail.class) ? pass.getDetail().unpack(WatchPassDetail.class).getTrigger()
                : PassTrigger.PASS_TRIGGER_UNSPECIFIED;
    }

    /** The keys of the events the Forge queue holds now. */
    private Set<String> held() throws Exception {
        return queue.take(ForgeEventQueue.DEFAULT_TAKE).stream().map(ForgeEventQueue.Queued::key)
                .collect(Collectors.toSet());
    }

    /**
     * Acknowledges every frame as it arrives, the frames of an event may
     * still be on their way, until the Forge queue no longer holds the event.
     */
    private boolean awaitGone(WatchCall call, String key) throws Exception {
        long deadline = System.nanoTime() + ACK_WAIT.toNanos();
        while (true) {
            call.ack(call.frames().getLast().getSequence());
            if (!held().contains(key)) {
                return true;
            }
            if (System.nanoTime() > deadline) {
                return false;
            }
            TimeUnit.MILLISECONDS.sleep(eventInterval.toMillis() / 2);
        }
    }

    /**
     * Acknowledges every frame as it arrives until the Forge queue has held
     * no event of the page for a while.
     */
    private boolean drain(WatchCall call, String pageId) throws Exception {
        long deadline = System.nanoTime() + ChangeScenarios.EVENT_WAIT.toNanos();
        long quietSince = System.nanoTime();
        while (System.nanoTime() < deadline) {
            call.ack(call.frames().getLast().getSequence());
            boolean queued = queue.take(ForgeEventQueue.DEFAULT_TAKE).stream()
                    .anyMatch(event -> event.event().getContentId().equals(pageId));
            if (queued) {
                quietSince = System.nanoTime();
            } else if (System.nanoTime() - quietSince > quiet.toNanos()) {
                return true;
            }
            TimeUnit.MILLISECONDS.sleep(eventInterval.toMillis() / 2);
        }
        return false;
    }

    // ======================================================================
    // FRAMES AND CALLS
    // ======================================================================

    /** One write that must be made; a refusal is the step's outcome. */
    private WriteReceipt write(String label, WriteRequest frame) throws Exception {
        WriteResponse answer = one(frame);
        if (!answer.hasAck()) {
            outcomes.put(label, code(answer));
            return null;
        }
        outcomes.put(label, answer.getAck().getRevisionId().isEmpty() ? "NO_REVISION" : OK);
        return answer.getAck().getRevisionId().isEmpty() ? null : answer.getAck();
    }

    private WriteResponse one(WriteRequest frame) throws Exception {
        try {
            return Optional.ofNullable(WriteCalls.send(platform.connectorAsync(), frame).get(10, TimeUnit.MINUTES)
                    .get(frame.getHeader().getWriteId())).orElseThrow();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof StatusRuntimeException status) {
                throw status;
            }
            throw e;
        }
    }

    private WriteHeader.Builder header() {
        return WriteHeader.newBuilder().setWriteId("w").setRunId(run).setConnection(platform.context(connectionId));
    }

    private static WriteRequest frame(WriteHeader.Builder header) {
        return WriteRequest.newBuilder().setHeader(header).build();
    }

    private Entity fetch(EntityRef ref) {
        return platform.connector().withDeadlineAfter(5, TimeUnit.MINUTES).fetch(FetchRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setRef(ref).build()).next().getFrame().getEntity();
    }

    private static String code(WriteResponse answer) {
        return Status.fromCodeValue(answer.getError().getCode()).getCode().name();
    }

    private static com.google.protobuf.Duration duration(Duration time) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(time.getSeconds()).setNanos(time.getNano())
                .build();
    }

    private static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }
}
