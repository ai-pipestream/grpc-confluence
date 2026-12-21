package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.ScopeCompleted;
import com.google.protobuf.Descriptors;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * The live coverage of three Extract passes recorded into the platform's ledger, of Fetch against
 * what they sent, and of every read again as a custom action.
 */
final class PlatformCoverage extends LiveCoverageCalls {

    PlatformCoverage(LiveCoverageCalls shared) {
        super(shared);
    }

    private static final long PASS_DEADLINE_MINUTES = 10;

    /**
     * Three Extract passes over one space through the connector platform:
     * its catalog registers the connector and resolves the connection, and
     * its ledger records each pass. The first pass is full, with security:
     * every entity must be of the kind and payload type Describe declares,
     * carry its scope, pass {@link ConfluenceValidator}, and name only
     * controls the pass sent. The second,
     * full again, must write no row and delete none. The third starts from
     * the first pass's cursors and must list no kind in full.
     */
    void extract(Space space) {
        String full = "ConnectorService.Extract [full pass of one space with security, into the ledger]";
        String again = "ConnectorService.Extract [second full pass writes and deletes no row]";
        String since = "ConnectorService.Extract [pass from the first pass's cursors]";
        String running = full;
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setApiBaseUrl(ConfluenceLiveCoverageIT.API_BASE_URL)
                    .setEmail(email).addSpaceKeys(space.getKey()).build(), token).getConnectionId();
            PassRecorder recorder = new PassRecorder(platform.ledgerWrite());
            ExtractRequest request = ExtractRequest.newBuilder()
                    .setConnection(platform.context(connectionId)).setIncludeSecurity(true).build();
            Map<String, EntityKind> kinds = new TreeMap<>();
            platform.connector().describe(DescribeRequest.getDefaultInstance()).getConnector().getKindsList()
                    .forEach(kind -> kinds.put(kind.getKind(), kind));

            PassRecorder.Pass first = recorder.record(connectionId, platform.connector()
                    .withDeadlineAfter(PASS_DEADLINE_MINUTES, TimeUnit.MINUTES).extract(request));
            List<String> problems = new ArrayList<>();
            Set<EntityRef> sent = new HashSet<>();
            Map<String, Long> counts = new TreeMap<>();
            Map<String, Long> access = new TreeMap<>();
            for (Entity entity : first.entities()) {
                EntityKind kind = kinds.get(entity.getRef().getKind());
                counts.merge(entity.getRef().getKind(), 1L, Long::sum);
                if (!sent.add(entity.getRef())) {
                    problems.add("DUPLICATE_REFS");
                }
                if (kind == null || !entity.getPayload().getTypeUrl().endsWith("/" + kind.getPayloadType())) {
                    problems.add("UNDECLARED_PAYLOAD");
                } else if (kind.getScoped() != entity.hasScope()) {
                    problems.add("SCOPE");
                }
                if (!entity.hasObservedAt() || entity.getRevisionId().isEmpty()) {
                    problems.add("ENVELOPE");
                }
                if (kind != null && entity.getPayload().getTypeUrl().endsWith("/" + kind.getPayloadType())) {
                    List<ConfluenceValidator.Violation> v = validate(payload(entity));
                    if (!v.isEmpty()) {
                        rows.add(new Row("Extract", "Extract [validation " + entity.getRef().getNativeId() + "]",
                                "MAPPING", clip(v.toString()), true));
                    }
                }
                if (entity.hasAccess()) {
                    access.merge(entity.getRef().getKind() + " " + entity.getAccess().getCompleteness().name()
                            .replace("ACL_COMPLETENESS_", ""), 1L, Long::sum);
                }
            }
            for (Entity entity : first.entities()) {
                if (!sent.containsAll(entity.getAccess().getControlsList())) {
                    problems.add("UNRESOLVED_CONTROLS");
                }
            }
            List<ScopeCompleted> spaceMarkers = first.scopes().stream().filter(ScopeCompleted::hasScope).toList();
            if (first.completed() == null || !first.completed().getFull()
                    || first.completed().getCursorsCount() != 1) {
                problems.add("PASS_MARKER");
            }
            if (spaceMarkers.size() != 1 || !spaceMarkers.getFirst().getEnumeratedKindsList().contains("page")
                    || first.scopes().size() != 2 || first.scopes().getLast().hasScope()) {
                problems.add("SCOPE_MARKERS");
            }
            if (first.written() != first.entities().size() || !first.deleted().isEmpty()) {
                problems.add("LEDGER");
            }
            row("Extract", full, problems, first.entities().size() + " entities, all written, "
                    + first.errors().size() + " entity errors");
            first.errors().forEach(error -> extractLines.add("Entity error: " + error.getRef().getKind() + " "
                    + Status.fromCodeValue(error.getStatus().getCode()).getCode()));
            extractLines.add("Space: " + space.getKey() + ". First pass, entities by kind:");
            counts.forEach((kind, n) -> extractLines.add("- " + kind + ": " + n));
            extractLines.add("");
            extractLines.add("Kinds listed in full: " + spaceMarkers.stream()
                    .flatMap(marker -> marker.getEnumeratedKindsList().stream()).sorted().toList());
            extractLines.add("");
            extractLines.add("Entity.access by kind and completeness:");
            access.forEach((key, n) -> extractLines.add("- " + key + ": " + n));

            running = again;
            PassRecorder.Pass second = recorder.record(connectionId, platform.connector()
                    .withDeadlineAfter(PASS_DEADLINE_MINUTES, TimeUnit.MINUTES).extract(request));
            row("Extract", again, ledgerProblems(second), second.replayed() + " replays, "
                    + second.written() + " written, " + second.deleted().size() + " deleted");

            running = since;
            PassRecorder.Pass third = recorder.record(connectionId, platform.connector()
                    .withDeadlineAfter(PASS_DEADLINE_MINUTES, TimeUnit.MINUTES)
                    .extract(request.toBuilder().addAllSince(first.completed().getCursorsList()).build()));
            List<String> thirdProblems = ledgerProblems(third);
            // A space with an entity error keeps an empty cursor, so the pass from the cursors sweeps it in full.
            boolean resweep = !first.errors().isEmpty();
            if (third.completed() == null || third.completed().getFull() != resweep
                    || third.completed().getCursorsCount() != 1) {
                thirdProblems.add("PASS_MARKER");
            }
            if (!resweep && third.scopes().stream().filter(ScopeCompleted::hasScope)
                    .anyMatch(marker -> marker.getEnumeratedKindsCount() > 0)) {
                thirdProblems.add("SCOPE_MARKERS");
            }
            row("Extract", since, thirdProblems, third.entities().size() + " entities, " + third.replayed()
                    + " replays, " + third.written() + " written" + (resweep ? ", swept in full again" : ""));
            extractLines.add("");
            extractLines.add("Second full pass: " + second.replayed() + " replays, " + second.written()
                    + " written, " + second.deleted().size() + " deleted.");
            extractLines.add("Pass from the cursors: " + third.entities().size() + " entities, "
                    + third.replayed() + " replays, " + third.written() + " written.");
            // What the ledger holds of each entity is what the last pass to send it sent.
            Map<EntityRef, Entity> latest = new LinkedHashMap<>();
            for (PassRecorder.Pass pass : List.of(first, second, third)) {
                pass.entities().forEach(entity -> latest.put(entity.getRef(), entity));
            }
            fetch(platform, recorder, connectionId, latest.values());
        } catch (Throwable t) {
            // A pass must end: one Confluence refused is a failure of the run, not a route it may refuse.
            failed("Extract", running, t);
        }
    }

    /**
     * Fetch of one entity of each kind the passes sent and Fetch reads by
     * id, with security: the envelope must be the one a pass last sent (the
     * same fingerprint and access), so the ledger takes it as a replay. Then the
     * bytes of the smallest attachment: as many as its envelope declares,
     * with the digest of the chunks, and refused under a lower ceiling.
     */
    private void fetch(PlatformStack platform, PassRecorder recorder, String connectionId,
            Collection<Entity> passed) {
        Map<String, Entity> picked = new LinkedHashMap<>();
        for (String kind : List.of("space", "page", "blog_post", "footer comment", "inline comment",
                "attachment", "whiteboard", "database", "folder", "smart_link")) {
            picked.put(kind, null);
        }
        for (Entity entity : passed) {
            String kind = entity.getRef().getKind();
            if (kind.equals("comment")) {
                kind = commentLabel(entity);
            }
            if (!picked.containsKey(kind)) {
                continue;
            }
            Entity held = picked.get(kind);
            // The smallest attachment that has bytes: the content step downloads it.
            boolean smaller = kind.equals("attachment") && held != null && entity.getContent().getSizeBytes() > 0
                    && (held.getContent().getSizeBytes() == 0
                            || entity.getContent().getSizeBytes() < held.getContent().getSizeBytes());
            if (held == null || smaller) {
                picked.put(kind, entity);
            }
        }
        var connector = platform.connector().withDeadlineAfter(PASS_DEADLINE_MINUTES, TimeUnit.MINUTES);
        fetchLines.add("One entity of each kind, by id, against what the passes sent:");
        picked.forEach((kind, sent) -> {
            String label = "ConnectorService.Fetch [" + kind + " by id is the envelope the pass sent]";
            if (sent == null) {
                skip("Fetch", label, "the pass sent no " + kind);
                fetchLines.add("- " + kind + ": none in the space");
                return;
            }
            try {
                List<String> problems = FetchCheck.problems(platform, recorder, sent, PASS_DEADLINE_MINUTES);
                row("Fetch", label, problems, "a replay in the ledger");
                fetchLines.add("- " + kind + ": " + (problems.isEmpty() ? "the same envelope, a replay" : problems));
            } catch (Throwable t) {
                failed("Fetch", label, t);
            }
        });

        String bytes = "ConnectorService.Fetch [attachment bytes with their size and digest]";
        String ceiling = "ConnectorService.Fetch [attachment above max_bytes is refused as CONTENT_TOO_LARGE]";
        Entity attachment = picked.get("attachment");
        if (attachment == null || attachment.getContent().getSizeBytes() == 0) {
            skip("Fetch", bytes, "the pass sent no attachment with bytes");
            skip("Fetch", ceiling, "the pass sent no attachment with bytes");
            return;
        }
        FetchRequest content = FetchRequest.newBuilder().setConnection(platform.context(connectionId))
                .setRef(attachment.getRef()).setIncludeContent(true).build();
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            long read = 0;
            FetchCompleted completed = null;
            Iterator<FetchResponse> frames = connector.fetch(content);
            while (frames.hasNext()) {
                FetchFrame frame = frames.next().getFrame();
                if (frame.hasContentChunk()) {
                    read += frame.getContentChunk().size();
                    digest.update(frame.getContentChunk().asReadOnlyByteBuffer());
                } else if (frame.hasCompleted()) {
                    completed = frame.getCompleted();
                }
            }
            List<String> problems = new ArrayList<>();
            if (completed == null || completed.getContentBytes() != read) {
                problems.add("COUNT");
            } else if (!completed.getSha256().equals(HexFormat.of().formatHex(digest.digest()))) {
                problems.add("DIGEST");
            }
            if (read != attachment.getContent().getSizeBytes()) {
                problems.add("SIZE");
            }
            row("Fetch", bytes, problems, read + " bytes");
            fetchLines.add("");
            fetchLines.add("Attachment bytes: " + read + " streamed, " + attachment.getContent().getSizeBytes()
                    + " declared.");
        } catch (Throwable t) {
            failed("Fetch", bytes, t);
        }
        try {
            connector.fetch(content.toBuilder().setMaxBytes(attachment.getContent().getSizeBytes() - 1).build())
                    .forEachRemaining(frame -> {
                    });
            row("Fetch", ceiling, List.of("NOT_REFUSED"), "");
        } catch (StatusRuntimeException e) {
            List<String> problems = new ArrayList<>();
            if (e.getStatus().getCode() != Status.Code.FAILED_PRECONDITION) {
                problems.add(e.getStatus().getCode().name());
            }
            try {
                if (!ConnectorErrorsTest.reasons(e).equals(List.of("CONTENT_TOO_LARGE"))) {
                    problems.add("REASON");
                }
            } catch (Exception unreadable) {
                problems.add("REASON");
            }
            row("Fetch", ceiling, problems, "FAILED_PRECONDITION");
        }
    }

    /** Whether a comment entity is a footer or an inline comment, as a label. */
    private static String commentLabel(Entity entity) {
        try {
            return entity.getPayload().unpack(Comment.class).getKind() == CommentKind.COMMENT_KIND_INLINE
                    ? "inline comment" : "footer comment";
        } catch (InvalidProtocolBufferException e) {
            return "comment";
        }
    }

    /** The kinds a pass that should have changed nothing wrote or deleted rows of. */
    private static List<String> ledgerProblems(PassRecorder.Pass pass) {
        List<String> problems = new ArrayList<>();
        if (!pass.wrote().isEmpty()) {
            problems.add("REWRITES " + pass.wrote().stream().map(EntityRef::getKind).distinct().sorted().toList());
        }
        if (!pass.deleted().isEmpty()) {
            problems.add("DELETES " + pass.deleted().stream().map(EntityRef::getKind).distinct().sorted().toList());
        }
        return problems;
    }

    /**
     * Every call the run made of a rpc that is a custom action that reads, made again
     * through InvokeAction of a connector on the same site: each must end
     * with the status the rpc ended with and answer as many frames of the
     * rpc's response type; a 401 of Confluence is the action's
     * UNAUTHENTICATED. An answer with another content passes and names the
     * fields that differed.
     */
    void actions(ActionShadow shadow) {
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setApiBaseUrl(ConfluenceLiveCoverageIT.API_BASE_URL)
                    .setEmail(email).setPageSize(PROBE_PAGE_SIZE).build(), token).getConnectionId();
            Map<String, Integer> counts = shadow.counts();
            // The connection names no Forge app, so the actions Confluence serves to an app only are refused.
            Map<String, String> outcomes = shadow.replay(platform.connector(), platform.context(connectionId),
                    Map.of("list_app_properties", Status.Code.FAILED_PRECONDITION,
                            "get_app_property", Status.Code.FAILED_PRECONDITION));
            for (CustomAction action : ConfluenceActions.declared()) {
                if (action.getMutating()) {
                    // This run changes nothing; the live write run proves the actions that do.
                    continue;
                }
                String id = action.getCustomActionId();
                String label = "ConnectorService.InvokeAction [" + id + "]";
                String outcome = outcomes.get(id);
                if (outcome == null) {
                    skip("InvokeAction", label, "the run made no call of the rpc");
                } else {
                    rows.add(new Row("InvokeAction", label, outcome, counts.get(id) + " calls made again",
                            !ActionShadow.passed(outcome)));
                }
            }
        } catch (Throwable t) {
            error("InvokeAction", "ConnectorService.InvokeAction [every read of the run again]", t);
        }
    }

    /** The payload of {@code entity} as the {@link ConfluenceEntity} variant it packs. */
    private static Message payload(Entity entity) throws InvalidProtocolBufferException {
        String url = entity.getPayload().getTypeUrl();
        String type = url.substring(url.lastIndexOf('/') + 1);
        for (Descriptors.FieldDescriptor field : ConfluenceEntity.getDescriptor().getFields()) {
            if (field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE
                    && field.getMessageType().getFullName().equals(type)) {
                return ConfluenceEntity.newBuilder().newBuilderForField(field)
                        .mergeFrom(entity.getPayload().getValue()).build();
            }
        }
        throw new InvalidProtocolBufferException("no ConfluenceEntity variant of type " + type);
    }
}
