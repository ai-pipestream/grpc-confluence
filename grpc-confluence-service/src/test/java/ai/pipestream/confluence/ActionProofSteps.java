package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ListContentPermissionsRequest;
import ai.pipestream.confluence.v1.ListContentPermissionsResponse;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyObject;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.SetSpaceRoleAssignmentsRequest;
import ai.pipestream.confluence.v1.SpaceRoleAssignment;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.confluence.v1.UploadAttachmentHeader;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import ai.pipestream.integration.v1.WriteContentChunk;
import ai.pipestream.integration.v1.WriteContentEnd;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.BinaryOperator;
import java.util.HashSet;

/**
 * The state one action proof shares across its steps, and the actions, receipt checks, reads,
 * passes and deletes every step uses.
 */
abstract class ActionProofSteps {

    static final String OK = "OK";

    /** What later steps read of what earlier steps did. */
    static final class Fixture {
        /** The action or write that ran last and has not been checked for such changes. */
        String last;
        int actions;
        /** The delete of the user property the run set and has not deleted. */
        Delete property;
        /** What removes the label the run put on the space; null when there is none. */
        Delete spaceLabel;
        /** The type of the custom content the run makes; empty when it makes none. */
        String customContentType;
        /** Whether the account is no admin, so that each {@link AdminOnly} action must be refused. */
        boolean nonAdmin;
    }

    final PlatformStack platform;
    final String connectionId;
    final EntityRef space;
    final String run;
    /** Deletes a space the run made, by its key and id, and answers the outcome; null when the run makes none. */
    final BinaryOperator<String> spaceDeleter;
    final Map<String, String> outcomes;
    /** What the run made and has not deleted, the newest first, with the request that deletes each. */
    final Deque<Map.Entry<EntityRef, List<Delete>>> made;
    /** The revision of the last receipt of each entity that still exists. */
    final Map<EntityRef, String> revisions;
    /** The envelope Fetch sent for each of those entities when its revision was last taken. */
    final Map<EntityRef, Entity> envelopes;
    /** The step that made each entity, to name it in an outcome. */
    final Map<EntityRef, String> roles;
    /** The pages and blog posts that changed with no receipt naming them, by the action that ran before. */
    final List<String> drifted;
    /** What was seen that no step judges. */
    final List<String> notes;
    final Fixture fixture;

    /** The state of a new proof. */
    ActionProofSteps(PlatformStack platform, String connectionId, EntityRef space, String run,
            BinaryOperator<String> spaceDeleter) {
        this.platform = platform;
        this.connectionId = connectionId;
        this.space = space;
        this.run = run;
        this.spaceDeleter = spaceDeleter;
        this.outcomes = new LinkedHashMap<>();
        this.made = new ArrayDeque<>();
        this.revisions = new LinkedHashMap<>();
        this.envelopes = new HashMap<>();
        this.roles = new HashMap<>();
        this.drifted = new ArrayList<>();
        this.notes = new ArrayList<>();
        this.fixture = new Fixture();
        this.fixture.customContentType = "";
    }

    /** Steps over the state of {@code shared}'s proof. */
    ActionProofSteps(ActionProofSteps shared) {
        this.platform = shared.platform;
        this.connectionId = shared.connectionId;
        this.space = shared.space;
        this.run = shared.run;
        this.spaceDeleter = shared.spaceDeleter;
        this.outcomes = shared.outcomes;
        this.made = shared.made;
        this.revisions = shared.revisions;
        this.envelopes = shared.envelopes;
        this.roles = shared.roles;
        this.drifted = shared.drifted;
        this.notes = shared.notes;
        this.fixture = shared.fixture;
    }

    /** The frames of one action, or the code and the description it failed with. */
    record Acted(List<InvokeActionResponse> frames, String failure, String message) {

        /**
         * The outcome of an action the non-admin account must be refused before any frame.
         *
         * @param expected what the action does that only an admin may
         * @return {@code OK} for exactly that refusal
         */
        String refused(AdminOnly expected) {
            return failure == null ? AdminOnly.NOT_REFUSED
                    : failure.equals(ScopeLeftOut.OUTCOME)
                            || !expected.isRefusal(Status.Code.valueOf(failure), message) ? "FAILED_" + failure
                    : frames.isEmpty() ? OK : "FRAMES_" + frames.size();
        }

        /** The receipt of the entity the action is named for; null unless a result and then receipts came. */
        WriteReceipt receipt() {
            return frames.size() >= 2 && frames.stream().skip(1).allMatch(InvokeActionResponse::hasReceipt)
                    ? frames.get(1).getReceipt() : null;
        }

        /** The receipts after the first: what the action wrote besides. */
        List<WriteReceipt> others() {
            return receipt() == null ? List.of()
                    : frames.stream().skip(2).map(InvokeActionResponse::getReceipt).toList();
        }

        <R extends Message> R result(Class<R> type) {
            try {
                return frames.isEmpty() || !frames.getFirst().hasResult() ? null
                        : frames.getFirst().getResult().unpack(type);
            } catch (InvalidProtocolBufferException e) {
                return null;
            }
        }
    }

    /**
     * Judges an action that created or changed one entity: a result frame,
     * then one receipt that names the entity with the revision a read of it
     * sends right after.
     *
     * @param expected the entity the receipt must name; null when the action made it
     * @return the entity of the receipt; null when the step failed
     */
    EntityRef written(String label, Acted acted, EntityRef expected) {
        WriteReceipt receipt = acted.receipt();
        String outcome;
        if (acted.failure() != null) {
            outcome = "FAILED_" + acted.failure();
        } else if (receipt == null || !acted.frames().getFirst().hasResult()) {
            outcome = "FRAMES_" + acted.frames().size();
        } else if (receipt.getEntity().getNativeId().isEmpty()
                || expected != null && !receipt.getEntity().equals(expected)) {
            outcome = "OTHER_ENTITY";
        } else if (receipt.getWarningsCount() > 0) {
            outcome = "WARNINGS";
        } else if (receipt.getRevisionId().isEmpty()) {
            outcome = "NO_REVISION";
        } else {
            outcome = fetched(receipt);
            for (WriteReceipt other : acted.others()) {
                // What the action wrote besides: its receipt must hold the revision Fetch sends too.
                String also = other.getRevisionId().isEmpty() ? "NO_REVISION" : fetched(other);
                if (outcome.equals(OK) && !also.equals(OK)) {
                    outcome = also + "_OF_" + other.getEntity().getKind().toUpperCase(Locale.ROOT);
                }
                revisions.computeIfPresent(other.getEntity(), (ref, before) -> other.getRevisionId());
            }
        }
        outcomes.put(label, outcome);
        if (receipt == null || receipt.getEntity().getNativeId().isEmpty()) {
            return null;
        }
        revisions.put(receipt.getEntity(), receipt.getRevisionId());
        roles.putIfAbsent(receipt.getEntity(), label);
        return receipt.getEntity();
    }

    /** Whether Fetch sends the entity of a receipt with the receipt's revision; keeps the envelope. */
    String fetched(WriteReceipt receipt) {
        try {
            Entity entity = read(receipt.getEntity());
            envelopes.put(receipt.getEntity(), entity);
            return receipt.getRevisionId().equals(entity.getRevisionId()) ? OK : "OTHER_REVISION";
        } catch (StatusRuntimeException e) {
            return "READ_" + e.getStatus().getCode().name();
        }
    }

    /**
     * Reads every page and blog post the run made again: one whose revision
     * is no longer the one of its last receipt was changed by the action
     * that ran last, which sent no receipt for it.
     */
    void drift() {
        if (fixture.last == null) {
            return;
        }
        for (Map.Entry<EntityRef, String> held : List.copyOf(revisions.entrySet())) {
            EntityRef ref = held.getKey();
            if (!ref.getKind().equals("page") && !ref.getKind().equals("blog_post")) {
                continue;
            }
            try {
                Entity now = read(ref);
                if (!now.getRevisionId().equals(held.getValue())) {
                    drifted.add(fixture.last + " changed the " + what(ref) + " of [" + roles.get(ref) + "] "
                            + differing(envelopes.get(ref), now));
                    revisions.put(ref, now.getRevisionId());
                    envelopes.put(ref, now);
                }
            } catch (StatusRuntimeException e) {
                drifted.add(fixture.last + ": the " + what(ref) + " of [" + roles.get(ref) + "] READ_"
                        + e.getStatus().getCode().name());
            }
        }
        fixture.last = null;
    }

    /** The names of the envelope and payload fields in which two envelopes of one entity differ. */
    static Set<String> differing(Entity before, Entity now) {
        Set<String> names = new TreeSet<>();
        if (before == null) {
            return names;
        }
        ActionShadow.differences("", before.toBuilder().clearObservedAt().clearAccess().clearPayload()
                .clearRevisionId().clearFingerprint().build(), now.toBuilder().clearObservedAt().clearAccess()
                .clearPayload().clearRevisionId().clearFingerprint().build(), names);
        FieldDescriptor variant = ConfluenceEntity.getDescriptor().findFieldByName(now.getRef().getKind());
        if (variant == null || !before.getPayload().getTypeUrl().equals(now.getPayload().getTypeUrl())) {
            names.add("payload");
            return names;
        }
        try {
            ActionShadow.differences("payload",
                    DynamicMessage.parseFrom(variant.getMessageType(), before.getPayload().getValue()),
                    DynamicMessage.parseFrom(variant.getMessageType(), now.getPayload().getValue()), names);
        } catch (InvalidProtocolBufferException e) {
            names.add("payload");
        }
        return names;
    }

    /**
     * The step of an action that rewrites access control: a result, then
     * the receipt of each access entity it changed. A receipt of an entity
     * that exists must hold the revision Fetch sends for it; one of a
     * delete holds none, and Fetch must not find its entity.
     *
     * @param held the access entities the run's receipts named so far, with their revisions
     * @param expected a kind one receipt must name, with {@code -} before it
     *        for the receipt of a delete; null when the action may change nothing
     * @return whether the step passed
     */
    boolean accessWritten(String label, Acted acted, Map<EntityRef, String> held, String expected) {
        String outcome = OK;
        List<String> kinds = new ArrayList<>();
        if (acted.failure() != null) {
            outcome = "FAILED_" + acted.failure();
        } else if (acted.frames().isEmpty() || !acted.frames().getFirst().hasResult()
                || !acted.frames().stream().skip(1).allMatch(InvokeActionResponse::hasReceipt)) {
            outcome = "FRAMES_" + acted.frames().size();
        } else {
            for (InvokeActionResponse frame : acted.frames().subList(1, acted.frames().size())) {
                WriteReceipt receipt = frame.getReceipt();
                String kind = receipt.getEntity().getKind();
                String read;
                if (receipt.getRevisionId().isEmpty()) {
                    kinds.add("-" + kind);
                    held.remove(receipt.getEntity());
                    try {
                        read(receipt.getEntity());
                        read = "STILL_READ";
                    } catch (StatusRuntimeException e) {
                        read = e.getStatus().getCode() == Status.Code.NOT_FOUND ? OK
                                : "READ_" + e.getStatus().getCode().name();
                    }
                } else {
                    kinds.add(kind);
                    held.put(receipt.getEntity(), receipt.getRevisionId());
                    read = fetched(receipt);
                }
                if (outcome.equals(OK) && !read.equals(OK)) {
                    outcome = read + "_OF_" + kind.toUpperCase(Locale.ROOT);
                }
            }
            if (outcome.equals(OK) && expected != null && !kinds.contains(expected)) {
                outcome = "RECEIPTS " + new TreeSet<>(kinds);
            }
        }
        notes.add(label.substring(0, label.indexOf(' ')) + " sent the receipts of " + new TreeSet<>(kinds));
        outcomes.put(label, outcome);
        return outcome.equals(OK);
    }

    /** The receipts of an action that answered a result and then receipts alone; null for other frames. */
    static List<WriteReceipt> receipts(Acted acted) {
        if (acted.frames().isEmpty() || !acted.frames().getFirst().hasResult()
                || !acted.frames().stream().skip(1).allMatch(InvokeActionResponse::hasReceipt)) {
            return null;
        }
        return acted.frames().stream().skip(1).map(InvokeActionResponse::getReceipt).toList();
    }

    /** Whether the frames of an action are a result, then one receipt with no revision for each entity. */
    static String deletes(Acted acted, List<EntityRef> expected) {
        if (acted.failure() != null) {
            return "FAILED_" + acted.failure();
        }
        List<WriteReceipt> receipts = acted.frames().stream().skip(1).filter(InvokeActionResponse::hasReceipt)
                .map(InvokeActionResponse::getReceipt).toList();
        if (acted.frames().isEmpty() || !acted.frames().getFirst().hasResult()
                || receipts.size() != acted.frames().size() - 1) {
            return "FRAMES_" + acted.frames().size();
        }
        Set<EntityRef> named = new HashSet<>();
        receipts.forEach(receipt -> named.add(receipt.getEntity()));
        if (!named.equals(Set.copyOf(expected)) || receipts.stream().anyMatch(r -> !r.getRevisionId().isEmpty())) {
            Set<String> kinds = new TreeSet<>();
            receipts.forEach(r -> kinds.add((r.getRevisionId().isEmpty() ? "-" : "") + r.getEntity().getKind()));
            return "RECEIPTS " + kinds;
        }
        return OK;
    }

    /**
     * Reads an entity once a second until Fetch serves it, or no longer does.
     *
     * @param present whether to wait for the entity to be served
     * @return the seconds waited; -1 when the state did not come within a minute
     */
    int served(EntityRef ref, boolean present) throws InterruptedException {
        for (int waited = 0; waited <= 60; waited++) {
            boolean read;
            try {
                read(ref);
                read = true;
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    throw e;
                }
                read = false;
            }
            if (read == present) {
                return waited;
            }
            TimeUnit.SECONDS.sleep(1);
        }
        return -1;
    }

    static SetSpaceRoleAssignmentsRequest assignments(String spaceId, SpaceRoleAssignment assignment) {
        return SetSpaceRoleAssignmentsRequest.newBuilder().setSpaceId(spaceId).addAssignments(assignment).build();
    }

    /** The results of an action that reads, in the order they came; a failure is noted and ends them. */
    <R extends Message> List<R> results(String actionId, Message request, Class<R> type) {
        List<R> results = new ArrayList<>();
        try {
            platform.connector().withDeadlineAfter(2, TimeUnit.MINUTES)
                    .invokeAction(request(actionId, request, "")).forEachRemaining(frame -> {
                        try {
                            results.add(frame.getResult().unpack(type));
                        } catch (InvalidProtocolBufferException e) {
                            throw new IllegalStateException(e);
                        }
                    });
        } catch (StatusRuntimeException e) {
            notes.add(actionId + " ended " + e.getStatus().getCode().name());
        }
        return results;
    }

    /** The direct permissions of an item, read through the action of the rpc that lists them. */
    List<ContentPermission> listed(ContentRef content) {
        List<ContentPermission> permissions = new ArrayList<>();
        try {
            platform.connector().withDeadlineAfter(2, TimeUnit.MINUTES).invokeAction(request(
                    "list_content_permissions",
                    ListContentPermissionsRequest.newBuilder().setContent(content).build(), ""))
                    .forEachRemaining(frame -> {
                        try {
                            permissions.add(frame.getResult().unpack(ListContentPermissionsResponse.class)
                                    .getPermission());
                        } catch (InvalidProtocolBufferException e) {
                            throw new IllegalStateException(e);
                        }
                    });
        } catch (StatusRuntimeException e) {
            notes.add("list_content_permissions ended " + e.getStatus().getCode().name());
        }
        return permissions;
    }

    /** Permissions as their operation and kind of principal, the caller's marked; no ids. */
    static List<String> described(List<ContentPermission> permissions, String caller) {
        return permissions.stream().map(permission -> permission.getOperation().name()
                .substring("CONTENT_PERMISSION_OPERATION_".length()).toLowerCase(Locale.ROOT) + "/"
                + permission.getPrincipal().getPrincipalType().name()
                        .substring("CONTENT_PERMISSION_PRINCIPAL_TYPE_".length()).toLowerCase(Locale.ROOT)
                + (permission.getPrincipal().getPrincipalId().equals(caller) ? "/caller" : "")).sorted().toList();
    }

    /** One pass of the space with security: the revision each access entity is sent with against its receipt's. */
    String securedPass(Map<EntityRef, String> held) {
        Map<EntityRef, String> sent = new HashMap<>();
        Set<String> kinds = new TreeSet<>();
        held.keySet().forEach(ref -> kinds.add(ref.getKind()));
        try {
            platform.connector().withDeadlineAfter(30, TimeUnit.MINUTES).extract(ExtractRequest.newBuilder()
                    .setConnection(platform.context(connectionId)).setIncludeSecurity(true).addAllKinds(kinds)
                    .build()).forEachRemaining(response -> {
                        if (response.getEvent().hasChange()) {
                            Entity entity = response.getEvent().getChange().getEntity();
                            sent.put(entity.getRef(), entity.getRevisionId());
                        }
                    });
        } catch (StatusRuntimeException e) {
            return "PASS_" + e.getStatus().getCode().name();
        }
        Set<String> other = new TreeSet<>();
        held.forEach((ref, revision) -> {
            if (!revision.equals(sent.get(ref))) {
                other.add((sent.containsKey(ref) ? "OTHER_REVISION_OF_" : "NOT_SENT_")
                        + ref.getKind().toUpperCase(Locale.ROOT));
            }
        });
        return held.isEmpty() ? "NOTHING_HELD" : other.isEmpty() ? OK : String.join(" ", other);
    }

    /** A receipt's entity must be of a kind and have a native id that starts with its owner. */
    EntityRef under(String label, EntityRef ref, String kind, String owner) {
        if (ref != null && OK.equals(outcomes.get(label))
                && !(ref.getKind().equals(kind) && ref.getNativeId().startsWith(owner))) {
            outcomes.put(label, "OTHER_ENTITY");
        }
        return ref;
    }

    /** A change must give the entity another revision than it had. */
    void another(String label, String before, EntityRef ref) {
        if (OK.equals(outcomes.get(label)) && before != null && before.equals(revisions.get(ref))) {
            outcomes.put(label, "SAME_REVISION");
        }
    }

    /** The outcome of a purge the non-admin account must be refused; what stays in the trash is a note. */
    String purgeRefused(Acted acted, String what) {
        String outcome = acted.refused(AdminOnly.PURGE);
        if (outcome.equals(OK)) {
            notes.add("left in the trash, the purge refused: " + what);
        }
        return outcome;
    }

    static String resultOnly(Acted acted) {
        return acted.failure() != null ? "FAILED_" + acted.failure()
                : acted.frames().size() == 1 && acted.frames().getFirst().hasResult() ? OK
                : "FRAMES_" + acted.frames().size();
    }

    /** One pass of the space: the revision each written entity is sent with against the one Fetch sent. */
    String pass() throws InterruptedException {
        Map<EntityRef, Entity> sent = new HashMap<>();
        List<String> missing = new ArrayList<>();
        // A listing can lag a write by a few seconds.
        for (int attempt = 1; attempt <= 3; attempt++) {
            sent.clear();
            try {
                platform.connector().withDeadlineAfter(30, TimeUnit.MINUTES).extract(ExtractRequest.newBuilder()
                        .setConnection(platform.context(connectionId)).build()).forEachRemaining(response -> {
                            if (response.getEvent().hasChange()) {
                                Entity entity = response.getEvent().getChange().getEntity();
                                sent.put(entity.getRef(), entity);
                            }
                        });
            } catch (StatusRuntimeException e) {
                return "PASS_" + e.getStatus().getCode().name();
            }
            missing.clear();
            revisions.forEach((ref, revision) -> {
                Entity entity = sent.get(ref);
                if (entity == null) {
                    missing.add("the " + what(ref) + " of [" + roles.get(ref) + "] is not sent");
                } else if (!revision.equals(entity.getRevisionId())) {
                    missing.add("the " + what(ref) + " of [" + roles.get(ref) + "] "
                            + differing(envelopes.get(ref), entity));
                }
            });
            if (missing.isEmpty()) {
                return OK;
            }
            TimeUnit.SECONDS.sleep(10);
        }
        return "OTHER_REVISION " + missing;
    }

    /** Makes a small attachment on a page through Write; null, with an outcome, when it is not made. */
    EntityRef upload(EntityRef page) {
        drift();
        String label = "an attachment is made through Write for the attachment actions";
        byte[] bytes = new byte[4096];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 7 + i / 251);
        }
        try {
            WriteResponse answer = WriteCalls.send(platform.connectorAsync(),
                    WriteRequest.newBuilder().setHeader(WriteHeader.newBuilder().setWriteId("attach").setRunId(run)
                            .setConnection(platform.context(connectionId))
                            .setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(page)
                            .setPatch(Any.pack(UploadAttachmentHeader.newBuilder().setFileName(run + ".bin")
                                    .build()))
                            .setContent(Content.newBuilder().setMediaType("application/octet-stream")
                                    .setSizeBytes(bytes.length))).build(),
                    WriteRequest.newBuilder().setChunk(WriteContentChunk.newBuilder().setWriteId("attach")
                            .setData(ByteString.copyFrom(bytes))).build(),
                    WriteRequest.newBuilder().setEnd(WriteContentEnd.newBuilder().setWriteId("attach")
                            .setSha256(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                                    .digest(bytes)))).build())
                    .get(10, TimeUnit.MINUTES).get("attach");
            if (answer == null || !answer.hasAck()) {
                outcomes.put(label, answer == null ? "UNANSWERED" : "REFUSED_" + answer.getError().getCode());
                return null;
            }
            outcomes.put(label, OK);
            revisions.put(answer.getAck().getEntity(), answer.getAck().getRevisionId());
            roles.put(answer.getAck().getEntity(), label);
            fixture.last = "the Write of an attachment";
            return answer.getAck().getEntity();
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            outcomes.put(label, "FAILED_" + e.getClass().getSimpleName());
            return null;
        }
    }

    Acted act(String actionId, Message request, String key) {
        return act(request(actionId, request, key));
    }

    Acted act(InvokeActionRequest request) {
        drift();
        fixture.actions++;
        List<InvokeActionResponse> frames = new ArrayList<>();
        try {
            platform.connector().withDeadlineAfter(5, TimeUnit.MINUTES).invokeAction(request)
                    .forEachRemaining(frames::add);
            fixture.last = request.getCustomActionId();
            return new Acted(frames, null, "");
        } catch (StatusRuntimeException e) {
            return new Acted(frames, ScopeLeftOut.refused(e.getStatus()) ? ScopeLeftOut.OUTCOME
                    : e.getStatus().getCode().name(), String.valueOf(e.getStatus().getDescription()));
        }
    }

    InvokeActionRequest request(String actionId, Message request, String key) {
        return InvokeActionRequest.newBuilder().setConnection(platform.context(connectionId))
                .setCustomActionId(actionId).setRequest(Any.pack(request)).setIdempotencyKey(key).setRunId(run)
                .build();
    }

    Entity read(EntityRef ref) {
        return platform.connector().withDeadlineAfter(5, TimeUnit.MINUTES).fetch(FetchRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setRef(ref).build()).next().getFrame().getEntity();
    }

    void remember(EntityRef ref, Delete... deletes) {
        made.push(Map.entry(ref, List.of(deletes)));
    }

    static Delete del(String actionId, Message request) {
        return new Delete(actionId, request);
    }

    /** An action that deletes an item the run made. */
    record Delete(String actionId, Message request) {

        /** Whether the request deletes for good what is in the trash. */
        boolean purges() {
            FieldDescriptor purge = request.getDescriptorForType().findFieldByName("purge");
            return purge != null && (boolean) request.getField(purge);
        }
    }

    /** The kind of an entity in words, for a step's label. */
    static String what(EntityRef ref) {
        return ref.getKind().replace('_', ' ');
    }

    PropertyValue value(int step) {
        return PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(PropertyEntry.newBuilder().setKey("run")
                        .setValue(PropertyValue.newBuilder().setStringValue(run)))
                .addEntries(PropertyEntry.newBuilder().setKey("step")
                        .setValue(PropertyValue.newBuilder().setIntegerValue(step)))).build();
    }

    static Map<String, PropertyValue> entries(PropertyValue object) {
        Map<String, PropertyValue> entries = new TreeMap<>();
        object.getObjectValue().getEntriesList().forEach(entry -> entries.put(entry.getKey(), entry.getValue()));
        return entries;
    }

    static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }
}
