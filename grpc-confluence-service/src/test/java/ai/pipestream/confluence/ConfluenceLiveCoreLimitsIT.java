package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.SinkRecord;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliveryPause;
import ai.pipestream.integration.v1.DeliveryState;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.server.EntitySizeGuard;
import com.google.protobuf.Any;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The live test space through a running stack of containers while one sink is frozen and while messages are
 * larger than a sink or the core accepts: everything else is still delivered. The test writes a page whose
 * body is over gRPC's default limit of 4 MiB, a small page and an attachment, and removes them for good. Run
 * with {@code scripts/live-core.sh --limits}, which starts the stack with its second sink.
 */
class ConfluenceLiveCoreLimitsIT {

    private static final int MIB = 1024 * 1024;
    /** The sizes of a page body tried in turn; the site documents a limit of 5 MB for one request. */
    private static final int[] PAGE_BYTES = {6 * MIB, 9 * MIB / 2};
    private static final int ATTACHMENT_BYTES = 3 * MIB;
    /** The message limit given to the sinks and then to the core. */
    private static final int SMALL_LIMIT = MIB;
    private static final Duration DELIVERY_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration PATIENCE = Duration.ofMinutes(10);
    /** Longer than the core waits before it looks for due rows again. */
    private static final Duration QUIET = Duration.ofSeconds(45);
    private static final String STUCK_SINK = "stuck-sink";
    private static final String OKF = "okf-bundle";
    /** The bindings of the sink that is frozen: one from the start, one while it is, one before it was reached. */
    private static final String FILES = "files";
    private static final String FILES_FROZEN = "files-frozen";
    private static final String FILES_UNREACHED = "files-unreached";
    /** A binding of the OKF sink made once the sink accepts small messages only. */
    private static final String OKF_SMALL = "okf-small";

    private final ComposeStack compose = new ComposeStack();
    /** The rows the core's ledger works through at a time, as the stack was started. */
    private final String batch = System.getenv("LEDGER_BATCH_SIZE");
    private LiveCoreStack stack;
    private CoreOperator core;
    private LivePages pages;
    private Page large;
    private EntityRef largeRef;
    private EntityRef smallRef;
    private Attachment attachment;
    private byte[] attached;

    @BeforeEach
    void openStack() throws Exception {
        stack = LiveCoreStack.open();
        assumeTrue(stack != null, "no live Confluence credentials or no running stack in the environment; skipping");
        core = stack.core();
        pages = new LivePages(stack);
    }

    /** Removes what the test wrote, however it ended. */
    @AfterEach
    void removeWhatWasWritten() throws Exception {
        if (stack == null) {
            return;
        }
        try {
            if (pages != null) {
                pages.removeAll();
            }
        } finally {
            stack.close();
        }
    }

    @Test
    void aFrozenSinkAndMessagesOverALimitHoldNothingElseUp() throws Exception {
        stack.connect();
        core.registerSink(STUCK_SINK + ":9099");
        core.bind(files(FILES, ""));

        writeALargePageWithAnAttachment();
        everythingArrivesWithNoLimitSet();
        assertThat(core.page()).as("rows of a page of the ledger").hasToString(batch);
        stack.report("The ledger works through " + batch + " rows at a time");
        aFrozenSinkTimesOutAndHoldsUpNoOther();
        aDeliveryOverTheSinksLimitFailsAlone();
        anEntityOverTheCoresLimitIsReportedAndKept();
        whatTheSiteDeletesIsDeletedInEveryStore();
    }

    private void writeALargePageWithAnAttachment() throws Exception {
        for (int size : PAGE_BYTES) {
            try {
                largeRef = pages.create("page of " + size / 1024 + " KiB", text(size));
                stack.report("The site takes a page with a body of " + size + " bytes, written through the core");
                break;
            } catch (StatusRuntimeException e) {
                stack.report("The site takes no page with a body of " + size + " bytes: " + e.getStatus().getCode()
                        + ": " + brief(String.valueOf(e.getStatus().getDescription())));
            }
        }
        assertThat(largeRef).as("a page over 4 MiB on the site").isNotNull();
        large = pages.read(largeRef);
        assertThat(body(large).length).as("the page's body on the site").isGreaterThan(4 * MIB);

        attached = text(ATTACHMENT_BYTES).getBytes(StandardCharsets.UTF_8);
        stack.site().uploadMultipart("POST", "/rest/api/content/" + large.getId() + "/child/attachment", Map.of(),
                pages.run() + ".txt", "text/plain", new ByteArrayInputStream(attached));
        attachment = stack.mapper().toAttachment(stack.all("/api/v2/pages/" + large.getId() + "/attachments",
                Map.of()).getFirst());
    }

    /** One pass brings the page and the attachment to both sinks, as the site returns them. */
    private void everythingArrivesWithNoLimitSet() throws Exception {
        passUntil("Pass with no limit set", false, () -> read(largeRef)
                && read(CoreOperator.ref("attachment", attachment.getId())));
        delivered(OKF, FILES);

        Path record = record("", largeRef);
        assertThat(Files.size(record)).as("the record of the page").isGreaterThan(4 * MIB);
        assertThat(body(SinkRecord.parseFrom(Files.readAllBytes(record)).getChange().getEntity().getPayload()
                .unpack(Page.class))).as("the body in the record of the page").isEqualTo(body(large));
        archived("bundles", true);
        stack.report("The record of the page the second sink wrote has " + Files.size(record)
                + " bytes, and the bundle the site's bytes of the page and of an attachment of "
                + attached.length + " bytes");
    }

    /** The core gives up on the frozen sink again and again, delivers to the other, and catches up once it thaws. */
    private void aFrozenSinkTimesOutAndHoldsUpNoOther() throws Exception {
        compose.pause(STUCK_SINK);
        core.bind(files(FILES_FROZEN, "frozen").setBackfill(true));
        smallRef = pages.create("small page", text(1024));
        passUntil("Pass from the cursors while the sink is frozen", true, () -> read(smallRef));
        delivered(OKF);
        CoreOperator.eventually(PATIENCE, () -> assertThat(timeouts(FILES_FROZEN))
                .as("deliveries to the frozen sink the core gave up on").hasSizeGreaterThan(1));
        assertThat(core.rows()).as("rows the frozen sink acknowledged")
                .noneMatch(row -> CoreOperator.delivery(row, FILES_FROZEN).getDeliveredRowVersion() > 0);
        stack.report("The frozen sink held up nothing: the other has all " + core.rows().size()
                + " rows; deliveries given up on after " + DELIVERY_TIMEOUT.toSeconds() + " s: "
                + timeouts(FILES_FROZEN).size() + " and " + timeouts(FILES).size());
        SinkBindingState paused = paused(FILES_FROZEN, Status.Code.DEADLINE_EXCEEDED);
        assertThat(paused.getPause().getFailedTries()).as("tries that failed").isGreaterThan(1);
        assertThat(paused.hasLastDeliveredAt()).as("the frozen binding has delivered").isFalse();
        paused(FILES, Status.Code.DEADLINE_EXCEEDED);
        delivering(OKF);

        compose.unpause(STUCK_SINK);
        long thawed = System.nanoTime();
        delivered(FILES, FILES_FROZEN);
        assertThat(record("frozen", largeRef)).as("the record of the page").exists();
        stack.report("Both bindings of the frozen sink had every row " + seconds(thawed) + " s after it went on");
        delivering(FILES);
        delivering(FILES_FROZEN);
    }

    /** The page fails for good on the binding whose sink takes less, and every other row is delivered. */
    private void aDeliveryOverTheSinksLimitFailsAlone() throws Exception {
        compose.recreate("sinks", "SINKS_MAX_MESSAGE_BYTES", Integer.toString(SMALL_LIMIT));
        core.bind(CoreOperator.okf(OKF_SMALL, "/bundles/small").setBackfill(true));
        CoreOperator.eventually(PATIENCE, () -> assertThat(core.rows()).as("rows sent to the small sink")
                .allMatch(row -> CoreOperator.delivered(row, OKF_SMALL)
                        || CoreOperator.delivery(row, OKF_SMALL).getFailedRowVersion() >= row.getChangePosition()));
        List<Asset> failed = core.rows().stream().filter(row -> !CoreOperator.delivered(row, OKF_SMALL)).toList();
        failed.forEach(row -> stack.report("Not delivered to a sink that takes " + SMALL_LIMIT + " bytes: "
                + row.getRef().getKind() + ": " + CoreOperator.delivery(row, OKF_SMALL).getErrorMessage()));
        assertThat(failed).extracting(Asset::getRef).as("rows that failed").containsExactly(largeRef);
        SinkDelivery failure = CoreOperator.delivery(failed.getFirst(), OKF_SMALL);
        assertThat(failure.getErrorMessage()).startsWith("the delivery is larger than the sink accepts");
        long later = core.rows().stream().filter(row -> row.getRowVersion() > failed.getFirst().getRowVersion())
                .count();
        assertThat(later).as("rows after the one that failed").isPositive();
        archived("bundles/small", false);

        Thread.sleep(QUIET);
        assertThat(CoreOperator.delivery(core.row(largeRef).orElseThrow(), OKF_SMALL))
                .as("the failed delivery, not tried again").isEqualTo(failure);
        stack.report("That row was not sent again, and the binding went on with the " + later + " rows after it");
    }

    /**
     * The page becomes an entity error of a pass that completes, and its row stays. The other sink is frozen
     * before the new core reaches it, which holds up nothing either.
     */
    private void anEntityOverTheCoresLimitIsReportedAndKept() throws Exception {
        Asset before = core.row(largeRef).orElseThrow();
        compose.pause(STUCK_SINK);
        compose.recreate("core", "CORE_MAX_MESSAGE_BYTES", Integer.toString(SMALL_LIMIT));
        core.bind(files(FILES_UNREACHED, "unreached").setBackfill(true));
        pages.retitle(smallRef, "small page, second version");
        long frozen = System.nanoTime();

        List<WatchRunResponse> log = stack.pass("Pass of a core that takes " + SMALL_LIMIT + " bytes", false);
        List<EntityError> errors = log.stream().filter(entry -> entry.getConnector().hasEntityError())
                .map(entry -> entry.getConnector().getEntityError()).toList();
        errors.forEach(error -> stack.report("Entity error in the log of the run: "
                + error.getStatus().getMessage()));
        assertThat(errors).extracting(EntityError::getRef).as("entities the pass could not send")
                .containsExactly(largeRef);
        ErrorInfo info = errors.getFirst().getStatus().getDetails(0).unpack(ErrorInfo.class);
        assertThat(info.getReason()).isEqualTo(EntitySizeGuard.ENTITY_TOO_LARGE);
        assertThat(info.getMetadataMap()).containsEntry("limit_bytes", Integer.toString(SMALL_LIMIT));
        assertThat(LiveCoreStack.completed(log).getErrors()).as("errors the pass counts").isEqualTo(1);
        Asset after = core.row(largeRef).orElseThrow();
        assertThat(after.hasDeletedAt()).as("the page is deleted").isFalse();
        assertThat(after.getRowVersion()).as("the version of the page's row").isEqualTo(before.getRowVersion());

        CoreOperator.eventually(PATIENCE, () -> assertThat(core.row(smallRef).orElseThrow())
                .matches(row -> row.getRowVersion() > before.getRowVersion(), "the small page was read again"));
        delivered(OKF);
        // Longer than a TLS handshake may take, twice, with the first two waits of the core between.
        Thread.sleep(Math.max(0, 30_000 - Duration.ofNanos(System.nanoTime() - frozen).toMillis()));
        assertThat(core.rows()).as("rows the unreached sink acknowledged")
                .noneMatch(row -> CoreOperator.delivery(row, FILES_UNREACHED).getDeliveredRowVersion() > 0);
        List<String> pauses = pauses(FILES_UNREACHED);
        assertThat(pauses).as("lines of the core's log that say the unreached sink's binding is paused").isNotEmpty();
        paused(FILES_UNREACHED, Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED);
        compose.unpause(STUCK_SINK);
        long thawed = System.nanoTime();
        delivered(FILES, FILES_FROZEN, FILES_UNREACHED);
        assertThat(record("unreached", largeRef)).as("the record of the page").exists();
        stack.report("A sink frozen before the core reached it held up nothing and had every row "
                + seconds(thawed) + " s after it went on; the core logged " + pauses.size()
                + " pauses of its binding, the first: " + brief(pauses.getFirst()));
        delivering(FILES_UNREACHED);
    }

    /** A full pass deletes the rows of the pages that are gone, and every store follows; a bundle deprecates. */
    private void whatTheSiteDeletesIsDeletedInEveryStore() throws Exception {
        pages.remove();
        EntityRef file = CoreOperator.ref("attachment", attachment.getId());
        passUntil("Pass after the pages were deleted", false, () -> List.of(largeRef, smallRef, file).stream()
                .allMatch(ref -> core.row(ref).orElseThrow().getStatus() == AssetStatus.ASSET_STATUS_DELETED));
        delivered(OKF, OKF_SMALL, FILES, FILES_FROZEN, FILES_UNREACHED);
        assertThat(SinkRecord.parseFrom(Files.readAllBytes(record("", largeRef))).getChange().getOperation())
                .as("the record of the page").isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
        CoreOperator.eventually(PATIENCE, () -> {
            for (Path concept : List.of(stack.concept("bundles", largeRef), stack.concept("bundles", smallRef),
                    stack.concept("bundles", file), stack.concept("bundles/small", smallRef),
                    stack.concept("bundles/small", file))) {
                assertThat(Files.readAllLines(concept)).as("the concept of what is gone")
                        .contains("status: deprecated");
            }
        });
        assertThat(stack.concept("bundles/small", largeRef)).as("the page the small sink never took").doesNotExist();
        stack.report("The rows of what was deleted on the site are deleted, and both bundles mark it deprecated");
    }

    /** Runs passes until one has brought what was just written; the lists of the site can lag a change. */
    private void passUntil(String name, boolean resume, BooleanSupplier arrived) throws InterruptedException {
        for (int attempt = 1; attempt <= 5; attempt++) {
            stack.pass(name, resume);
            if (arrived.getAsBoolean()) {
                return;
            }
            Thread.sleep(Duration.ofSeconds(15));
        }
        assertThat(arrived.getAsBoolean()).as("%s brought what changed", name).isTrue();
    }

    /** True once a pass has brought the entity; a write alone leaves a row with its receipt. */
    private boolean read(EntityRef ref) {
        return core.row(ref).filter(row -> !row.getRevisionId().isEmpty()).isPresent();
    }

    /** Waits until each binding has acknowledged the last change of every row. */
    private void delivered(String... bindings) throws IOException, InterruptedException {
        try {
            CoreOperator.eventually(PATIENCE, () -> assertThat(core.rows()).as("rows delivered to %s",
                    Arrays.toString(bindings)).isNotEmpty().allMatch(row -> Arrays.stream(bindings)
                            .allMatch(binding -> CoreOperator.delivered(row, binding))));
        } catch (AssertionError e) {
            for (String binding : bindings) {
                List<Asset> due = core.rows().stream().filter(row -> !CoreOperator.delivered(row, binding)).toList();
                stack.report("Rows not delivered to " + binding + ": " + due.size() + ", kinds "
                        + due.stream().map(row -> row.getRef().getKind()).distinct().toList());
            }
            throw e;
        }
    }

    /** Checks that the core lists a binding as paused by one of these failures, and reports what it says. */
    private SinkBindingState paused(String binding, Status.Code... failures) throws IOException, InterruptedException {
        CoreOperator.eventually(PATIENCE, () -> assertThat(core.state(binding).getState())
                .as("the state of %s", binding).isEqualTo(DeliveryState.DELIVERY_STATE_PAUSED));
        SinkBindingState state = core.state(binding);
        DeliveryPause pause = state.getPause();
        Status.Code failure = Status.fromCodeValue(pause.getLastFailure().getCode()).getCode();
        assertThat(failure).as("the last failure of %s", binding).isIn((Object[]) failures);
        assertThat(pause.getFailedTries()).as("the failed tries of %s", binding).isPositive();
        Instant first = ProtoTime.instant(pause.getFirstFailureAt());
        Instant next = ProtoTime.instant(pause.getNextTryAt());
        assertThat(next).as("the next try of %s", binding).isAfter(first);
        stack.report("State of " + binding + ": paused after " + pause.getFailedTries() + " failed tries by " + failure
                + ", tried next " + Duration.between(first, next).toSeconds() + " s after the first failure"
                + (state.hasLastDeliveredAt() ? "" : ", has delivered nothing yet"));
        return state;
    }

    /** Checks that the core lists a binding as delivering, with the time of its last delivery. */
    private void delivering(String binding) throws IOException, InterruptedException {
        CoreOperator.eventually(PATIENCE, () -> assertThat(core.state(binding).getState())
                .as("the state of %s", binding).isEqualTo(DeliveryState.DELIVERY_STATE_DELIVERING));
        SinkBindingState state = core.state(binding);
        assertThat(state.hasPause()).as("%s has a pause", binding).isFalse();
        assertThat(state.hasLastDeliveredAt()).as("%s has a last delivery", binding).isTrue();
        stack.report("State of " + binding + ": delivering, last row acknowledged "
                + Duration.between(ProtoTime.instant(state.getLastDeliveredAt()), Instant.now()).toSeconds() + " s ago");
    }

    /** The lines in which the core says that a binding's sink did not answer in time. */
    private List<String> timeouts(String binding) throws IOException {
        return pauses(binding).stream().filter(line -> line.contains("did not answer")).toList();
    }

    /** The lines in which the core says that it waits before it delivers to a binding again, and why. */
    private List<String> pauses(String binding) throws IOException {
        try {
            return compose.logs("core").stream().filter(line -> line.contains("binding " + binding + " is paused for "))
                    .toList();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    /** Checks that a bundle's archive holds the site's bytes of the attachment and, or not, of the large page. */
    private void archived(String store, boolean withPage) throws Exception {
        CoreOperator.eventually(PATIENCE, () -> {
            Map<String, byte[]> archived = LiveCoreStack.archived(stack.bundle(store));
            assertThat(archived.get(attachment.getDownloadUrl())).as("the archived attachment").isEqualTo(attached);
            assertThat(archived.get(large.getWebUrl())).as("the archived page")
                    .isEqualTo(withPage ? body(large) : null);
        });
        assertThat(stack.concept(store, CoreOperator.ref("attachment", attachment.getId()))).exists();
    }

    /** The record the second sink keeps of an entity under a prefix. */
    private Path record(String prefix, EntityRef ref) {
        return stack.bundle("stuck/" + prefix).resolve(ref.getKind()).resolve(ref.getNativeId() + ".pb");
    }

    private static SinkBinding.Builder files(String bindingId, String prefix) {
        return SinkBinding.newBuilder().setBindingId(bindingId).setSinkId("filesystem")
                .setSettings(Any.pack(FilesystemSinkSettings.newBuilder().setDirectory("/bundles").setPrefix(prefix)
                        .build()))
                .setDeliveryTimeout(com.google.protobuf.Duration.newBuilder()
                        .setSeconds(DELIVERY_TIMEOUT.toSeconds()));
    }

    private static byte[] body(Page page) {
        return page.getBody().getStorage().getValue().getBytes(StandardCharsets.UTF_8);
    }

    /** Paragraphs of numbered words, exactly this many bytes. */
    private static String text(int bytes) {
        StringBuilder text = new StringBuilder(bytes + 4096);
        for (int word = 0; text.length() < bytes - 2048;) {
            text.append("<p>");
            for (int end = word + 200; word < end; word++) {
                text.append("word").append(word).append(' ');
            }
            text.append("end</p>");
        }
        text.append("<p>");
        while (text.length() < bytes - 4) {
            text.append('x');
        }
        return text.append("</p>").toString();
    }

    private static String brief(String text) {
        return text.substring(0, Math.min(300, text.length()));
    }

    private static long seconds(long since) {
        return Duration.ofNanos(System.nanoTime() - since).toSeconds();
    }
}
