package ai.pipestream.confluence;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The request budget settings: defaults, environment values, and refused values. */
class ConfluenceLimitsTest {

    @Test
    void anEmptyEnvironmentGivesTheDefaults() {
        ConfluenceLimits limits = ConfluenceLimits.fromEnvironment(Map.of());

        assertThat(limits).isEqualTo(ConfluenceLimits.DEFAULTS);
        assertThat(limits.maxInFlight()).isEqualTo(8);
        assertThat(limits.requestsPerSecond()).isEqualTo(10.0);
        assertThat(limits.crawlWorkers()).isEqualTo(16);
    }

    @Test
    void theEnvironmentSetsEachLimit() {
        ConfluenceLimits limits = ConfluenceLimits.fromEnvironment(Map.of(
                ConfluenceLimits.ENV_MAX_IN_FLIGHT, " 3 ",
                ConfluenceLimits.ENV_REQUESTS_PER_SECOND, "2.5",
                ConfluenceLimits.ENV_CRAWL_WORKERS, "4",
                ConfluenceLimits.ENV_ACTION_TASK_WAIT_SECONDS, "30",
                ConfluenceLimits.ENV_TASK_POLL_FIRST_MILLIS, "100",
                ConfluenceLimits.ENV_TASK_POLL_MAX_MILLIS, "800",
                ConfluenceLimits.ENV_REFUSED_RETRY_SECONDS, "7200"));

        assertThat(limits).isEqualTo(new ConfluenceLimits(3, 2.5, 4, Duration.ofSeconds(30), Duration.ofMillis(100),
                Duration.ofMillis(800), Duration.ofHours(2)));
        // 0 reads a background task once.
        assertThat(ConfluenceLimits.fromEnvironment(Map.of(
                ConfluenceLimits.ENV_ACTION_TASK_WAIT_SECONDS, "0")).actionTaskWait()).isZero();
        // A blank value is an unset one; a rate of 0 turns the rate limit off.
        assertThat(ConfluenceLimits.fromEnvironment(Map.of(
                ConfluenceLimits.ENV_MAX_IN_FLIGHT, " ",
                ConfluenceLimits.ENV_REQUESTS_PER_SECOND, "0")))
                .isEqualTo(new ConfluenceLimits(8, 0, 16));
    }

    @Test
    void aValueThatIsNotALimitIsRefusedByName() {
        for (String name : new String[] {ConfluenceLimits.ENV_MAX_IN_FLIGHT,
                ConfluenceLimits.ENV_REQUESTS_PER_SECOND, ConfluenceLimits.ENV_CRAWL_WORKERS,
                ConfluenceLimits.ENV_ACTION_TASK_WAIT_SECONDS,
                ConfluenceLimits.ENV_TASK_POLL_FIRST_MILLIS, ConfluenceLimits.ENV_TASK_POLL_MAX_MILLIS,
                ConfluenceLimits.ENV_REFUSED_RETRY_SECONDS}) {
            assertThatThrownBy(() -> ConfluenceLimits.fromEnvironment(Map.of(name, "many")))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(name);
            assertThatThrownBy(() -> ConfluenceLimits.fromEnvironment(Map.of(name, "-1")))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(name);
        }
        assertThatThrownBy(() -> ConfluenceLimits.fromEnvironment(
                Map.of(ConfluenceLimits.ENV_MAX_IN_FLIGHT, "0")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ConfluenceLimits.fromEnvironment(
                Map.of(ConfluenceLimits.ENV_CRAWL_WORKERS, "0")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ConfluenceLimits.fromEnvironment(
                Map.of(ConfluenceLimits.ENV_REQUESTS_PER_SECOND, "NaN")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ConfluenceLimits.fromEnvironment(
                Map.of(ConfluenceLimits.ENV_TASK_POLL_FIRST_MILLIS, "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ConfluenceLimits.ENV_TASK_POLL_FIRST_MILLIS);
        // The longest wait is never shorter than the first one.
        assertThatThrownBy(() -> ConfluenceLimits.fromEnvironment(Map.of(
                ConfluenceLimits.ENV_TASK_POLL_FIRST_MILLIS, "3000")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ConfluenceLimits.ENV_TASK_POLL_MAX_MILLIS);
    }

    @Test
    void aRequestGapBecomesARate() {
        assertThat(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ofMillis(100)))
                .isEqualTo(new ConfluenceLimits(8, 10.0, 16));
        assertThat(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO).requestsPerSecond())
                .isZero();
    }

    @Test
    void theWaitForABackgroundTaskCanBeReplaced() {
        assertThat(ConfluenceLimits.DEFAULTS.withActionTaskWait(Duration.ofSeconds(5)))
                .isEqualTo(new ConfluenceLimits(8, 10.0, 16, Duration.ofSeconds(5),
                        Duration.ofMillis(500), Duration.ofSeconds(2), Duration.ofDays(1)));
    }

    @Test
    void theWaitBeforeARefusedItemIsReadAgainCanBeReplaced() {
        assertThat(ConfluenceLimits.DEFAULTS.refusedRetry()).isEqualTo(Duration.ofDays(1));
        assertThat(ConfluenceLimits.DEFAULTS.withRefusedRetry(Duration.ZERO).refusedRetry()).isZero();
    }

    @Test
    void theReadsOfABackgroundTaskCanBeReplaced() {
        ConfluenceLimits limits = ConfluenceLimits.DEFAULTS.withTaskPolls(Duration.ofMillis(10),
                Duration.ofMillis(40));

        assertThat(limits.taskPollFirst()).isEqualTo(Duration.ofMillis(10));
        assertThat(limits.taskPollMax()).isEqualTo(Duration.ofMillis(40));
        assertThat(limits.actionTaskWait()).isEqualTo(ConfluenceLimits.DEFAULT_ACTION_TASK_WAIT);
    }
}
