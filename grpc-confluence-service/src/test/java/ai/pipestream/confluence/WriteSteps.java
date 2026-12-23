package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.io.Serial;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The state one write run shares across its steps, and the step runner, checks, cleanup tracking
 * and stub every step uses.
 */
abstract class WriteSteps {

    static final long CALL_DEADLINE_SECONDS = 120;
    /** The label of the step that is run live only and never recorded. */
    static final String OVERSIZE_STEP = "UploadAttachment (over the site's size limit)";

    final List<Row> rows;
    final List<String> leftBehind;
    /** Items already listed as left in the trash. */
    final Set<String> inTrash;
    /** Items that answered NOT_FOUND to the trash and to the purge: gone, or trashed by a step. */
    final List<String> goneOrInTrash;
    /** Cleanup actions, run last-created first. */
    final List<Runnable> cleanups;
    final Channel channel;
    final Backend backend;
    final String run;
    final AtomicInteger localIds;

    /** The state of a new run. */
    WriteSteps(Channel channel, Backend backend) {
        this.rows = new ArrayList<>();
        this.leftBehind = new ArrayList<>();
        this.inTrash = new LinkedHashSet<>();
        this.goneOrInTrash = new ArrayList<>();
        this.cleanups = new ArrayList<>();
        this.channel = channel;
        this.backend = backend;
        this.run = backend.run();
        this.localIds = new AtomicInteger();
    }

    /** Steps over the state of {@code shared}'s run. */
    WriteSteps(WriteSteps shared) {
        this.rows = shared.rows;
        this.leftBehind = shared.leftBehind;
        this.inTrash = shared.inTrash;
        this.goneOrInTrash = shared.goneOrInTrash;
        this.cleanups = shared.cleanups;
        this.channel = shared.channel;
        this.backend = shared.backend;
        this.run = shared.run;
        this.localIds = shared.localIds;
    }

    /**
     * What the steps run against.
     *
     * @param spaceKey the space everything is created in
     * @param run the title of the parent page, and the prefix of every name the run creates
     * @param admin whether the tenant-level writes run
     * @param customContentType a custom content type of the tenant, or null
     * @param inviteEmail the address InviteByEmail invites, or null
     * @param secrets values that must never reach a row
     * @param tape the HTTP transport of the service under test
     * @param oversizeBytes size of an upload the site must refuse as too large; 0 = no such step
     * @param nonAdmin whether the account is no admin, so that each {@link AdminOnly} step must be refused
     */
    record Backend(String spaceKey, String run, boolean admin, String customContentType,
            String inviteEmail, List<String> secrets, ExchangeTape tape, long oversizeBytes, boolean nonAdmin) {

        /** A run whose account may do every step. */
        Backend(String spaceKey, String run, boolean admin, String customContentType, String inviteEmail,
                List<String> secrets, ExchangeTape tape, long oversizeBytes) {
            this(spaceKey, run, admin, customContentType, inviteEmail, secrets, tape, oversizeBytes, false);
        }
    }

    /** One report row. */
    record Row(String rpc, String label, String outcome, String detail) {
    }

    /** One step of the run; answers the detail of a PASS. */
    @FunctionalInterface
    interface Step {
        String run() throws Exception;
    }

    /** Ends a step as SKIPPED. */
    static final class Skip extends RuntimeException {
        @Serial
        static final long serialVersionUID = 1L;

        Skip(String reason) {
            super(reason);
        }
    }

    /** Registers a page to be trashed and purged at the end. */
    void trackPage(String id) {
        cleanups.add(() -> purge("page " + id,
                () -> stub().deletePage(DeletePageRequest.newBuilder().setId(id).build()),
                () -> stub().deletePage(DeletePageRequest.newBuilder().setId(id).setPurge(true).build())));
    }

    /**
     * Trashes and purges. Confluence answers a refused purge with NOT_FOUND, so a NOT_FOUND to
     * the purge of what was just trashed is a refusal, and a NOT_FOUND to both is decided at the
     * end of the clean-up: gone, unless the run saw a purge refused. The non-admin account must be
     * refused the purge; any other answer is a FAIL row.
     */
    void purge(String what, Runnable trash, Runnable purge) {
        boolean trashed = true;
        try {
            trash.run();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                leftBehind.add(what + " (not trashed): " + describe(e));
                return;
            }
            trashed = false;
        }
        try {
            purge.run();
            if (backend.nonAdmin()) {
                rows.add(new Row("Purge", "clean-up of " + what, "FAIL", AdminOnly.NOT_REFUSED));
            }
        } catch (StatusRuntimeException e) {
            if (backend.nonAdmin()
                    && !AdminOnly.PURGE.isRefusal(e.getStatus().getCode(), e.getStatus().getDescription())) {
                rows.add(new Row("Purge", "clean-up of " + what, "FAIL", describe(e)));
            }
            if (trashed || e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                leftInTrash(what, e);
            } else {
                goneOrInTrash.add(what);
            }
        }
    }

    /**
     * Checks that a page a step has just trashed reads as trashed. The non-admin account may not
     * read the trash, so for it the page must no longer be served, in the trash or out of it.
     */
    void checkTrashed(String pageId) {
        if (backend.nonAdmin()) {
            AdminOnly.READ_TRASHED.refusal(() -> stub().getPage(GetPageRequest.newBuilder().setId(pageId)
                    .addStatuses(ContentStatus.CONTENT_STATUS_TRASHED).build()));
            expectNotFound(() -> stub().getPage(GetPageRequest.newBuilder().setId(pageId).build()));
            return;
        }
        ContentStatus status = trashedStatus(pageId);
        check(status == ContentStatus.CONTENT_STATUS_TRASHED,
                "the status of page " + pageId + " after the delete is " + status);
    }

    /** Reads the status of a page a step has just trashed; a refused read fails the step by name. */
    private ContentStatus trashedStatus(String pageId) {
        try {
            return stub().getPage(GetPageRequest.newBuilder().setId(pageId)
                    .addStatuses(ContentStatus.CONTENT_STATUS_TRASHED).build()).getPage().getStatus();
        } catch (StatusRuntimeException e) {
            throw new AssertionError("trashed, but the read of the trashed page answered " + describe(e), e);
        }
    }

    /**
     * Purges what a step has just trashed; a refusal fails the step and lists the item. The
     * non-admin account must be refused, and the item is listed as left in the trash.
     *
     * @return what became of the item
     */
    String purgeTrashed(String what, Runnable purge) {
        if (backend.nonAdmin()) {
            StatusRuntimeException refusal = AdminOnly.PURGE.refusal(purge);
            leftInTrash(what, refusal);
            return "trashed; the purge is refused to the non-admin account with " + refusal.getStatus().getCode();
        }
        try {
            purge.run();
        } catch (StatusRuntimeException e) {
            leftInTrash(what, e);
            throw new AssertionError("trashed, but the purge answered " + describe(e), e);
        }
        return "trashed, then purged";
    }

    /** Lists an item whose purge was refused, once. */
    void leftInTrash(String what, StatusRuntimeException e) {
        if (inTrash.add(what)) {
            leftBehind.add(what + " (in the trash, not purged): " + describe(e));
        }
    }

    /** Waits until a long-running task has ended well; answers a line describing it. */
    String awaitTask(String taskId) throws InterruptedException {
        check(!taskId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 60; attempt++) {
            LongRunningTask task = stub().getLongRunningTask(GetLongRunningTaskRequest.newBuilder()
                    .setTaskId(taskId).build()).getTask();
            if (task.getFinished()) {
                check(task.getSuccessful(), "task " + taskId + " ended with errors " + task.getErrorsList());
                return "task " + taskId + " finished";
            }
            backend.tape().pause(Duration.ofSeconds(2));
        }
        throw new AssertionError("task " + taskId + " did not finish in two minutes");
    }

    void remove(String what, Runnable delete) {
        try {
            delete.run();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                leftBehind.add(what + ": " + describe(e));
            }
        }
    }

    /** Runs one step; any failure is a FAIL row. */
    boolean step(String rpc, String label, Step body) {
        return run(rpc, label, body, false);
    }

    /** Runs one step of a feature the tenant may not offer; a gRPC error is a SKIPPED row. */
    boolean optional(String rpc, String label, Step body) {
        return run(rpc, label, body, true);
    }

    boolean run(String rpc, String label, Step body, boolean tenantMayReject) {
        try {
            rows.add(new Row(rpc, label, "PASS", scrub(body.run())));
            return true;
        } catch (Skip e) {
            rows.add(new Row(rpc, label, "SKIPPED", scrub(e.getMessage())));
        } catch (StatusRuntimeException e) {
            Status.Code code = e.getStatus().getCode();
            if (ScopeLeftOut.rpc(rpc) && ScopeLeftOut.refused(e.getStatus())) {
                rows.add(new Row(rpc, label, ScopeLeftOut.OUTCOME, describe(e)));
                return false;
            }
            boolean rejected = tenantMayReject && code != Status.Code.INTERNAL
                    && code != Status.Code.UNKNOWN;
            rows.add(new Row(rpc, label, rejected ? "SKIPPED" : "FAIL",
                    (rejected ? "the tenant rejected it: " : "") + describe(e)));
        } catch (Throwable t) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            rows.add(new Row(rpc, label, "FAIL", scrub(t.getClass().getSimpleName() + ": "
                    + t.getMessage())));
        }
        return false;
    }

    static String describe(AuditRetentionPeriod period) {
        return period.getNumber() + " " + period.getUnits().name().substring("AUDIT_TIME_UNIT_".length());
    }

    void skipAll(String reason, String... rpcs) {
        for (String rpc : rpcs) {
            rows.add(new Row(rpc, rpc, "SKIPPED", reason));
        }
    }

    static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    static <T> T require(T value, String reason) {
        if (value == null) {
            throw new Skip(reason);
        }
        return value;
    }

    static void expectCode(Status.Code code, Runnable call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            check(e.getStatus().getCode() == code, "answered " + e.getStatus().getCode()
                    + ": " + e.getStatus().getDescription());
            return;
        }
        throw new AssertionError("the call succeeded");
    }

    static void expectNotFound(Runnable read) {
        try {
            read.run();
        } catch (StatusRuntimeException e) {
            check(e.getStatus().getCode() == Status.Code.NOT_FOUND,
                    "the read after the delete answered " + e.getStatus().getCode());
            return;
        }
        throw new AssertionError("still readable after the delete");
    }

    String describe(StatusRuntimeException e) {
        String description = String.valueOf(e.getStatus().getDescription()).replace('\n', ' ');
        return scrub(e.getStatus().getCode() + ": "
                + (description.length() > 300 ? description.substring(0, 300) + "..." : description));
    }

    String scrub(String text) {
        String out = text == null ? "" : text;
        for (String secret : backend.secrets()) {
            out = out.replace(secret, "***");
        }
        return out;
    }

    /** A name-based UUID that is the same in every run with the same run name. */
    String localId() {
        return UUID.nameUUIDFromBytes((run + "/local-id/" + localIds.incrementAndGet())
                .getBytes(StandardCharsets.UTF_8)).toString();
    }

    ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub() {
        return ConfluenceServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(CALL_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    static ContentRef ref(ContentType type, String id) {
        return ContentRef.newBuilder().setType(type).setId(id).build();
    }

    static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }

    static PropertyEntry entry(String key, PropertyValue.Builder value) {
        return PropertyEntry.newBuilder().setKey(key).setValue(value).build();
    }

    /** An object holding a string, integer, double, bool, null, list and nested object. */
    static PropertyValue plainValue(String marker) {
        return PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(entry("string", PropertyValue.newBuilder().setStringValue(marker)))
                .addEntries(entry("integer", PropertyValue.newBuilder().setIntegerValue(42)))
                .addEntries(entry("double", PropertyValue.newBuilder().setDoubleValue(2.5)))
                .addEntries(entry("bool", PropertyValue.newBuilder().setBoolValue(true)))
                .addEntries(entry("null", PropertyValue.newBuilder()
                        .setNullValue(PropertyNull.getDefaultInstance())))
                .addEntries(entry("list", PropertyValue.newBuilder().setListValue(
                        PropertyList.newBuilder()
                                .addValues(PropertyValue.newBuilder().setStringValue("a"))
                                .addValues(PropertyValue.newBuilder().setIntegerValue(1)))))
                .addEntries(entry("object", PropertyValue.newBuilder().setObjectValue(
                        PropertyObject.newBuilder().addEntries(
                                entry("nested", PropertyValue.newBuilder().setBoolValue(false)))))))
                .build();
    }

    static <T> StreamObserver<T> collector(List<T> into, AtomicReference<Throwable> failure,
            CountDownLatch done) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                synchronized (into) {
                    into.add(value);
                }
            }

            @Override
            public void onError(Throwable t) {
                failure.set(t);
                done.countDown();
            }

            @Override
            public void onCompleted() {
                done.countDown();
            }
        };
    }
}
