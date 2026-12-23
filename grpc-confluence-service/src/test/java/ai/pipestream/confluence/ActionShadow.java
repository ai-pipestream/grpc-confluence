package ai.pipestream.confluence;

import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.Context;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import opennlp.tools.util.StringUtil;

/**
 * Keeps every call a {@code ConfluenceService} stub makes and makes each
 * again as a custom action of the connector platform, so the answers of the
 * two paths can be compared.
 */
final class ActionShadow implements ClientInterceptor {

    /** The outcome of an action whose every call answered as the rpc did. */
    static final String OK = "OK";
    /** The outcome of an action that answered the rpc's status and frames with another content. */
    static final String DIFFERENT_ANSWER = "OK_DIFFERENT_ANSWER";

    /**
     * One call of the stub.
     *
     * @param method the rpc
     * @param request its request
     * @param responses the responses the caller received
     * @param status how the call ended; CANCELLED when the caller stopped reading
     */
    record Direct(MethodDescriptor<?, ?> method, Message request, List<Message> responses, Status status) {

        /** The code the call ended with. */
        Status.Code code() {
            return status.getCode();
        }

        /**
         * The code the action of this call ends with: the rpc's, and
         * UNAUTHENTICATED where the rpc answers PERMISSION_DENIED to a 401
         * of Confluence that is not a scope the token lacks.
         */
        Status.Code actionCode() {
            String description = status.getDescription() == null ? "" : status.getDescription();
            return code() == Status.Code.PERMISSION_DENIED && description.contains("Confluence 401")
                    && !description.contains("scope does not match")
                    ? Status.Code.UNAUTHENTICATED : code();
        }
    }

    private final List<Direct> calls = new CopyOnWriteArrayList<>();

    @Override
    public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions options, Channel next) {
        List<Message> responses = new CopyOnWriteArrayList<>();
        Message[] request = new Message[1];
        return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, options)) {
            @Override
            public void start(Listener<R> listener, Metadata headers) {
                super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(listener) {
                    @Override
                    public void onMessage(R message) {
                        responses.add((Message) message);
                        super.onMessage(message);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        if (request[0] != null) {
                            calls.add(new Direct(method, request[0], List.copyOf(responses), status));
                        }
                        super.onClose(status, trailers);
                    }
                }, headers);
            }

            @Override
            public void sendMessage(Q message) {
                request[0] = (Message) message;
                super.sendMessage(message);
            }
        };
    }

    /** The calls kept so far, in the order they ended. */
    List<Direct> calls() {
        return List.copyOf(calls);
    }

    /**
     * Makes every kept call of a declared action that reads again through InvokeAction.
     *
     * @param connector the connector
     * @param connection the connection the actions run under
     * @param refused the actions the connection cannot run, by action id, with the code each must end with
     * @return the outcome of each action that had a call, by action id: {@link #OK},
     *         {@link #DIFFERENT_ANSWER} with the names of the fields that differed in
     *         brackets, {@code REFUSED_} with the code of an action of {@code refused},
     *         or the codes of what else differed
     */
    Map<String, String> replay(ConnectorServiceGrpc.ConnectorServiceBlockingStub connector,
            ConnectionContext connection, Map<String, Status.Code> refused) {
        Map<String, Set<String>> found = new TreeMap<>();
        Map<String, Set<String>> fields = new TreeMap<>();
        for (Direct direct : calls()) {
            String id = ConfluenceActions.id(direct.method().getBareMethodName());
            if (!reads(id)) {
                continue;
            }
            Set<String> differing = fields.computeIfAbsent(id, key -> new TreeSet<>());
            found.computeIfAbsent(id, key -> new TreeSet<>())
                    .add(again(connector, connection, id, direct, refused.get(id), differing));
        }
        Map<String, String> outcomes = new TreeMap<>();
        found.forEach((id, codes) -> {
            if (codes.size() > 1) {
                codes.remove(OK);
            }
            if (codes.remove(DIFFERENT_ANSWER)) {
                codes.add(DIFFERENT_ANSWER + "[" + String.join(",", fields.get(id)) + "]");
            }
            outcomes.put(id, String.join(" ", codes));
        });
        return outcomes;
    }

    /**
     * Whether an outcome of {@link #replay} holds no code of a status, frame count or type that differed.
     * An action refused with the code it must end with has passed.
     *
     * @param outcome the outcome of one action
     */
    static boolean passed(String outcome) {
        for (String code : StringUtil.split(outcome, ' ')) {
            if (!code.equals(OK) && !code.startsWith(DIFFERENT_ANSWER + "[") && !code.startsWith("REFUSED_")) {
                return false;
            }
        }
        return true;
    }

    /**
     * How many of the kept calls are of each declared action that reads, by action id.
     */
    Map<String, Integer> counts() {
        Map<String, Integer> counts = new TreeMap<>();
        for (Direct direct : calls()) {
            String id = ConfluenceActions.id(direct.method().getBareMethodName());
            if (reads(id)) {
                counts.merge(id, 1, Integer::sum);
            }
        }
        return counts;
    }

    /** Whether an id is a declared action that reads: a call that changes Confluence is never made again. */
    private static boolean reads(String id) {
        MethodDescriptor<?, ?> method = ConfluenceActions.method(id);
        return method != null && !ConfluenceActions.mutating(method);
    }

    private static String again(ConnectorServiceGrpc.ConnectorServiceBlockingStub connector,
            ConnectionContext connection, String id, Direct direct, Status.Code refusal, Set<String> differing) {
        // A caller that stopped reading a stream stopped it; the action is read as far.
        boolean stopped = direct.code() == Status.Code.CANCELLED;
        List<Any> results = new ArrayList<>();
        Status.Code code = Status.Code.OK;
        Context.CancellableContext context = Context.ROOT.withCancellation();
        Context before = context.attach();
        try {
            Iterator<InvokeActionResponse> frames = connector.withDeadlineAfter(5, TimeUnit.MINUTES)
                    .invokeAction(InvokeActionRequest.newBuilder().setConnection(connection)
                            .setCustomActionId(id).setRequest(Any.pack(direct.request())).build());
            while (!(stopped && results.size() >= direct.responses().size()) && frames.hasNext()) {
                InvokeActionResponse frame = frames.next();
                if (!frame.hasResult()) {
                    return "NOT_A_RESULT";
                }
                results.add(frame.getResult());
            }
        } catch (StatusRuntimeException e) {
            code = e.getStatus().getCode();
        } finally {
            context.detach(before);
            context.cancel(null);
        }
        if (refusal != null) {
            return code == refusal ? "REFUSED_" + code : "STATUS_" + code + "_NOT_" + refusal;
        }
        if (!stopped && code != direct.actionCode()) {
            return "STATUS_" + code + "_NOT_" + direct.actionCode();
        }
        if (stopped && code != Status.Code.OK) {
            return "STATUS_" + code;
        }
        if (results.size() != direct.responses().size()) {
            return "FRAMES_" + results.size() + "_NOT_" + direct.responses().size();
        }
        boolean same = true;
        for (int i = 0; i < results.size(); i++) {
            Message expected = direct.responses().get(i);
            if (!results.get(i).getTypeUrl().endsWith("/" + expected.getDescriptorForType().getFullName())) {
                return "RESULT_TYPE";
            }
            if (results.get(i).getValue().equals(Any.pack(expected).getValue())) {
                continue;
            }
            Message result;
            try {
                result = expected.getParserForType().parseFrom(results.get(i).getValue());
            } catch (InvalidProtocolBufferException e) {
                return "RESULT_TYPE";
            }
            int known = differing.size();
            differences("", expected, result, differing);
            same &= differing.size() == known && expected.equals(result);
        }
        return same ? OK : DIFFERENT_ANSWER;
    }

    /** Adds the names of the fields that differ between two messages of one type. */
    static void differences(String path, Message expected, Message result, Set<String> out) {
        for (Descriptors.FieldDescriptor field : expected.getDescriptorForType().getFields()) {
            String name = path.isEmpty() ? field.getName() : path + "." + field.getName();
            if (!field.isRepeated()) {
                if (field.hasPresence() && expected.hasField(field) != result.hasField(field)) {
                    out.add(name);
                } else {
                    differences(name, expected.getField(field), result.getField(field), out);
                }
                continue;
            }
            int count = expected.getRepeatedFieldCount(field);
            if (count != result.getRepeatedFieldCount(field)) {
                out.add(name + "#");
                continue;
            }
            for (int i = 0; i < count; i++) {
                differences(name, expected.getRepeatedField(field, i), result.getRepeatedField(field, i), out);
            }
        }
    }

    private static void differences(String name, Object expected, Object result, Set<String> out) {
        if (expected.equals(result)) {
            return;
        }
        if (expected instanceof Message message) {
            differences(name, message, (Message) result, out);
        } else {
            out.add(name);
        }
    }
}
