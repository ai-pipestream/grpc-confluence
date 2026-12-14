package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BulkAssignSpaceRolesRequest;
import ai.pipestream.confluence.v1.BulkAssignSpaceRolesResponse;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessRequest;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessResponse;
import ai.pipestream.confluence.v1.BulkTransitionTaskStatus;
import ai.pipestream.confluence.v1.BulkTransitionTaskStatusResponse;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.io.IOException;
import java.time.Duration;

/**
 * The wait of an action of {@link ConfluenceActions#TRANSITIONS} for the
 * background task its rpc started: the task rewrites the access control of
 * the spaces the request selects, and the action reads those spaces again
 * once it has ended.
 */
final class ConfluenceTransition {

    private static final System.Logger LOG = System.getLogger(ConfluenceTransition.class.getName());

    private final ConfluenceClient client;
    private final ConfluenceMapper mapper;
    private final TaskPoller poller;

    /**
     * Creates the wait of one connection.
     *
     * @param client the connection's REST client
     * @param mapper the connection's mapper
     * @param poller how the task is read until it ends
     */
    ConfluenceTransition(ConfluenceClient client, ConfluenceMapper mapper, TaskPoller poller) {
        this.client = client;
        this.mapper = mapper;
        this.poller = poller;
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
        BulkTransitionTaskStatusResponse task = poller.await(started,
                () -> PermissionMapper.toBulkTransitionTaskStatus(
                        client.get("/api/v2/space-permissions/transition/tasks/" + taskId)),
                read -> read.getStatus() == BulkTransitionTaskStatus.BULK_TRANSITION_TASK_STATUS_COMPLETED
                        || read.getStatus() == BulkTransitionTaskStatus.BULK_TRANSITION_TASK_STATUS_FAILED,
                read -> "task " + taskId + " of " + action + " has not ended after "
                        + poller.taskWait().toSeconds() + " s: it goes on in Confluence, the action sent no"
                        + " receipt and the next pass reads what it writes");
        if (task.getStatus() == BulkTransitionTaskStatus.BULK_TRANSITION_TASK_STATUS_FAILED) {
            throw Status.ABORTED.withDescription("task " + taskId + " of " + action + " failed ("
                    + task.getErrorMessage() + "): the next pass reads what it wrote before")
                    .asRuntimeException();
        }
        LOG.log(System.Logger.Level.INFO, "{0}: task {1} ended after {2} ms", action, taskId,
                Duration.ofNanos(System.nanoTime() - started).toMillis());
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
