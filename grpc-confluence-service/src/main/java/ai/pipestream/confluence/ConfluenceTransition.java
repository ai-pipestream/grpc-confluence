package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BulkAssignSpaceRolesRequest;
import ai.pipestream.confluence.v1.BulkAssignSpaceRolesResponse;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessRequest;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessResponse;
import ai.pipestream.confluence.v1.BulkTransitionTaskStatusResponse;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import io.grpc.Context;

/**
 * The wait of an action of {@link ConfluenceActions#TRANSITIONS} for the
 * background task its rpc started: the task rewrites the access control of
 * the spaces the request selects, and the action reads those spaces again
 * once it has ended.
 */
final class ConfluenceTransition {

    private static final System.Logger LOG = System.getLogger(ConfluenceTransition.class.getName());

    /** The waits between the reads of a task; the last one repeats. */
    private static final List<Duration> POLLS =
            List.of(Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofSeconds(2));

    private final ConfluenceClient client;
    private final ConfluenceMapper mapper;
    private final Duration wait;

    /**
     * Creates the wait of one connection.
     *
     * @param client the connection's REST client
     * @param mapper the connection's mapper
     * @param wait how long a task may take to end; zero reads the task once
     */
    ConfluenceTransition(ConfluenceClient client, ConfluenceMapper mapper, Duration wait) {
        this.client = client;
        this.mapper = mapper;
        this.wait = wait;
    }

    /**
     * Reads the task an rpc started until it has ended.
     *
     * @param rpc the rpc's name
     * @param request the rpc's request
     * @param result the rpc's response, which holds the task's id
     * @throws IOException when Confluence cannot be read
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException DEADLINE_EXCEEDED for a task
     *         that has not ended in time, ABORTED for one that failed,
     *         CANCELLED when the caller went away
     */
    void await(String rpc, Message request, Any result) throws IOException, InterruptedException {
        String action = ConfluenceActions.id(rpc);
        String taskId = taskId(request, result);
        if (taskId.isBlank()) {
            throw Status.INTERNAL.withDescription("Confluence named no task for " + action
                    + ", so the action cannot tell when its writes are made").asRuntimeException();
        }
        long started = System.nanoTime();
        for (int poll = 0;; poll++) {
            BulkTransitionTaskStatusResponse task = PermissionMapper.toBulkTransitionTaskStatus(
                    client.get("/api/v2/space-permissions/transition/tasks/" + taskId));
            switch (task.getStatus()) {
                case BULK_TRANSITION_TASK_STATUS_COMPLETED -> {
                    LOG.log(System.Logger.Level.INFO, "{0}: task {1} ended after {2} ms", action, taskId,
                            Duration.ofNanos(System.nanoTime() - started).toMillis());
                    return;
                }
                case BULK_TRANSITION_TASK_STATUS_FAILED -> throw Status.ABORTED.withDescription("task "
                        + taskId + " of " + action + " failed (" + task.getErrorMessage()
                        + "): the next pass reads what it wrote before").asRuntimeException();
                default -> {
                    // Still running, or a status this connector does not know: read again.
                }
            }
            Duration time = POLLS.get(Math.min(poll, POLLS.size() - 1));
            if (Context.current().isCancelled()) {
                throw Status.CANCELLED.withDescription("the caller cancelled").asRuntimeException();
            }
            if (System.nanoTime() - started + time.toNanos() > wait.toNanos()) {
                throw Status.DEADLINE_EXCEEDED.withDescription("task " + taskId + " of " + action
                        + " has not ended after " + wait.toSeconds() + " s: it goes on in Confluence, the"
                        + " action sent no receipt and the next pass reads what it writes").asRuntimeException();
            }
            Thread.sleep(time);
        }
    }

    /** The id of the task in the response of an rpc. */
    private static String taskId(Message request, Any result) {
        try {
            return switch (request) {
                case BulkAssignSpaceRolesRequest _ ->
                        result.unpack(BulkAssignSpaceRolesResponse.class).getTask().getTaskId();
                case BulkRemoveSpaceAccessRequest _ ->
                        result.unpack(BulkRemoveSpaceAccessResponse.class).getTask().getTaskId();
                default -> throw new IllegalStateException("no transition task is started by "
                        + request.getDescriptorForType().getName());
            };
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(e);
        }
    }
}
