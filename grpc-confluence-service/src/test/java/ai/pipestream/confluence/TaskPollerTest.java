package ai.pipestream.confluence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class TaskPollerTest {

    @Test
    void readsUntilTheTaskEndsWaitingTwiceAsLongEachTimeUpToTheLongestWait() throws Exception {
        TaskPoller poller = new TaskPoller(Duration.ofMillis(20), Duration.ofMillis(60), Duration.ofSeconds(10));
        List<Long> reads = new ArrayList<>();

        int ended = poller.await(System.nanoTime(), () -> {
            reads.add(System.nanoTime());
            return reads.size();
        }, count -> count == 5, count -> "late");

        assertThat(ended).isEqualTo(5);
        // Waits of 20, 40, 60 and 60 ms.
        long[] least = {20, 40, 60, 60};
        for (int i = 1; i < reads.size(); i++) {
            assertThat(Duration.ofNanos(reads.get(i) - reads.get(i - 1)).toMillis())
                    .isGreaterThanOrEqualTo(least[i - 1]);
        }
    }

    @Test
    void aTaskThatOutlastsTheWaitIsADeadlineExceededWithTheLastRead() {
        TaskPoller poller = new TaskPoller(Duration.ofMillis(10), Duration.ofMillis(10), Duration.ZERO);
        int[] reads = {0};

        assertThatThrownBy(() -> poller.await(System.nanoTime(), () -> ++reads[0], count -> false,
                count -> "still running after read " + count))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
                    assertThat(e.getStatus().getDescription()).isEqualTo("still running after read 1");
                });
        // A zero wait reads the task once.
        assertThat(reads[0]).isEqualTo(1);
    }

    @Test
    void theLimitsGiveThePollerItsWaits() {
        TaskPoller poller = TaskPoller.of(ConfluenceLimits.DEFAULTS.withActionTaskWait(Duration.ofSeconds(7)));

        assertThat(poller.taskWait()).isEqualTo(Duration.ofSeconds(7));
    }
}
