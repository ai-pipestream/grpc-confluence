package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * The live check of one Fetch against what a pass sent: the entity is
 * fetched by id with security and must be the envelope the pass sent (the
 * same fingerprint and access), so the platform's ledger takes it as a
 * replay.
 */
final class FetchCheck {

    private FetchCheck() {
    }

    /**
     * Fetches the entity a pass sent and records it in the ledger.
     *
     * @param platform the platform the pass was recorded in
     * @param recorder the recorder of that pass
     * @param sent the envelope the pass last sent for the entity
     * @param deadlineMinutes the deadline of the call
     * @return the problems, as outcome codes that name fields and never a value of the site; empty when none
     * @throws io.grpc.StatusRuntimeException when the fetch fails
     */
    static List<String> problems(PlatformStack platform, PassRecorder recorder, Entity sent, long deadlineMinutes) {
        Entity fetched = null;
        List<FetchFrame.FrameCase> order = new ArrayList<>();
        Iterator<FetchResponse> frames = platform.connector().withDeadlineAfter(deadlineMinutes, TimeUnit.MINUTES)
                .fetch(FetchRequest.newBuilder()
                        .setConnection(platform.context(sent.getRef().getConnectionId())).setRef(sent.getRef())
                        .setIncludeSecurity(true).build());
        while (frames.hasNext()) {
            FetchFrame frame = frames.next().getFrame();
            order.add(frame.getFrameCase());
            if (frame.hasEntity()) {
                fetched = frame.getEntity();
            }
        }
        List<String> problems = new ArrayList<>();
        if (fetched == null || !order.equals(List.of(FetchFrame.FrameCase.ENTITY, FetchFrame.FrameCase.COMPLETED))) {
            problems.add("FRAMES");
            return problems;
        }
        if (!PassRecorder.fingerprint(fetched).equals(PassRecorder.fingerprint(sent))) {
            problems.add("FINGERPRINT" + differing(sent, fetched));
        }
        if (!fetched.getAccess().equals(sent.getAccess())) {
            problems.add("ACCESS");
        }
        if (recorder.recordOne(fetched).getWritten()) {
            problems.add("REWRITE");
        }
        return problems;
    }

    /**
     * The envelope fields and top-level payload fields in which two
     * envelopes of one entity differ, as a suffix of an outcome code.
     */
    private static String differing(Entity sent, Entity fetched) {
        List<String> names = new ArrayList<>();
        Entity.Builder a = sent.toBuilder().clearObservedAt().clearAccess().clearPayload();
        Entity.Builder b = fetched.toBuilder().clearObservedAt().clearAccess().clearPayload();
        for (FieldDescriptor field : Entity.getDescriptor().getFields()) {
            if (!a.getField(field).equals(b.getField(field))) {
                names.add(field.getName());
            }
        }
        if (!sent.getPayload().equals(fetched.getPayload())) {
            FieldDescriptor variant = ConfluenceEntity.getDescriptor().findFieldByName(sent.getRef().getKind());
            if (variant == null || !sent.getPayload().getTypeUrl().equals(fetched.getPayload().getTypeUrl())) {
                names.add("payload");
            } else {
                try {
                    Message one = DynamicMessage.parseFrom(variant.getMessageType(), sent.getPayload().getValue());
                    Message other = DynamicMessage.parseFrom(variant.getMessageType(),
                            fetched.getPayload().getValue());
                    for (FieldDescriptor field : variant.getMessageType().getFields()) {
                        if (!one.getField(field).equals(other.getField(field))) {
                            names.add("payload." + field.getName());
                        }
                    }
                } catch (InvalidProtocolBufferException e) {
                    names.add("payload");
                }
            }
        }
        return names.isEmpty() ? "" : " " + names;
    }
}
