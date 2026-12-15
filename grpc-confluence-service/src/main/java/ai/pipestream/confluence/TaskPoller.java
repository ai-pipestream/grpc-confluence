package ai.pipestream.confluence;

import io.grpc.Context;
import io.grpc.Status;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Reads a background task of Confluence until it has ended. The first wait between two reads is
 * {@link ConfluenceLimits#taskPollFirst}; each later one doubles, up to
 * {@link ConfluenceLimits#taskPollMax}.
 */
final class TaskPoller {

    /** One read of a task. */
    @FunctionalInterface
    interface Read<T> {
        /**
         * Reads the task.
         *
         * @return the task as Confluence answers it now
         * @throws IOException when Confluence cannot be read
         * @throws InterruptedException when the calling thread is interrupted
         */
        T read() throws IOException, InterruptedException;
    }

    private final Duration first;
    private final Duration max;
    private final Duration wait;

    /**
     * Creates a poller.
     *
     * @param first the wait before the second read
     * @param max the longest wait between two reads
     * @param wait how long a task may take to end; zero reads the task once
     */
    TaskPoller(Duration first, Duration max, Duration wait) {
        this.first = Objects.requireNonNull(first, "first");
        this.max = Objects.requireNonNull(max, "max");
        this.wait = Objects.requireNonNull(wait, "wait");
    }

    /**
     * A poller with the reads and the wait of {@code limits}.
     *
     * @param limits the limits of the connection
     * @return the poller
     */
    static TaskPoller of(ConfluenceLimits limits) {
        return new TaskPoller(limits.taskPollFirst(), limits.taskPollMax(), limits.actionTaskWait());
    }

    /**
     * How long a task may take to end.
     *
     * @return the wait; zero reads the task once
     */
    Duration taskWait() {
        return wait;
    }

    /**
     * Reads a task until {@code ended} holds for it.
     *
     * @param started the {@link System#nanoTime()} the wait counts from
     * @param read one read of the task
     * @param ended whether a read shows the task ended
     * @param late the description of {@code DEADLINE_EXCEEDED}, from the last read
     * @param <T> what a read answers
     * @return the read that showed the task ended
     * @throws IOException when Confluence cannot be read
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException DEADLINE_EXCEEDED for a task that has not ended in
     *         time, CANCELLED when the caller went away
     */
    <T> T await(long started, Read<T> read, Predicate<T> ended, Function<T, String> late)
            throws IOException, InterruptedException {
        Duration next = first;
        while (true) {
            T task = read.read();
            if (ended.test(task)) {
                return task;
            }
            if (Context.current().isCancelled()) {
                throw Status.CANCELLED.withDescription("the caller cancelled").asRuntimeException();
            }
            if (System.nanoTime() - started + next.toNanos() > wait.toNanos()) {
                throw Status.DEADLINE_EXCEEDED.withDescription(late.apply(task)).asRuntimeException();
            }
            Thread.sleep(next);
            Duration doubled = next.multipliedBy(2);
            next = doubled.compareTo(max) > 0 ? max : doubled;
        }
    }
}
