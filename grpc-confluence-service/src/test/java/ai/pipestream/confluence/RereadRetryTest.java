package ai.pipestream.confluence;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The retry settings of failed re-reads: defaults, environment values, waits, refused values. */
class RereadRetryTest {

    @Test
    void anEmptyEnvironmentGivesTheDefaults() {
        RereadRetry retry = RereadRetry.fromEnvironment(Map.of());

        assertThat(retry).isEqualTo(RereadRetry.DEFAULTS);
        assertThat(retry.initialDelay()).isEqualTo(Duration.ofSeconds(15));
        assertThat(retry.maxDelay()).isEqualTo(Duration.ofMinutes(15));
        assertThat(retry.maxAttempts()).isEqualTo(10);
    }

    @Test
    void theEnvironmentSetsEachValue() {
        assertThat(RereadRetry.fromEnvironment(Map.of(
                RereadRetry.ENV_INITIAL_SECONDS, " 5 ",
                RereadRetry.ENV_MAX_DELAY_SECONDS, "60",
                RereadRetry.ENV_MAX_ATTEMPTS, "0")))
                .isEqualTo(new RereadRetry(Duration.ofSeconds(5), Duration.ofSeconds(60), 0));
    }

    @Test
    void theWaitDoublesUpToTheMaximum() {
        assertThat(RereadRetry.DEFAULTS.delay(1)).isEqualTo(Duration.ofSeconds(15));
        assertThat(RereadRetry.DEFAULTS.delay(2)).isEqualTo(Duration.ofSeconds(30));
        assertThat(RereadRetry.DEFAULTS.delay(6)).isEqualTo(Duration.ofSeconds(480));
        assertThat(RereadRetry.DEFAULTS.delay(7)).isEqualTo(Duration.ofMinutes(15));
        assertThat(RereadRetry.DEFAULTS.delay(Integer.MAX_VALUE)).isEqualTo(Duration.ofMinutes(15));
        RereadRetry huge = new RereadRetry(Duration.ofSeconds(1), Duration.ofSeconds(Long.MAX_VALUE), 0);
        assertThat(huge.delay(Integer.MAX_VALUE)).isEqualTo(Duration.ofSeconds(Long.MAX_VALUE));
    }

    @Test
    void theLastAttemptExhaustsTheEventUnlessThereIsNoLimit() {
        assertThat(RereadRetry.DEFAULTS.exhausted(9)).isFalse();
        assertThat(RereadRetry.DEFAULTS.exhausted(10)).isTrue();
        assertThat(new RereadRetry(Duration.ofSeconds(1), Duration.ofSeconds(1), 0)
                .exhausted(Integer.MAX_VALUE)).isFalse();
    }

    @Test
    void aValueThatIsNotValidIsRefusedByName() {
        for (String name : new String[] {RereadRetry.ENV_INITIAL_SECONDS,
                RereadRetry.ENV_MAX_DELAY_SECONDS, RereadRetry.ENV_MAX_ATTEMPTS}) {
            assertThatThrownBy(() -> RereadRetry.fromEnvironment(Map.of(name, "soon")))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(name);
            assertThatThrownBy(() -> RereadRetry.fromEnvironment(Map.of(name, "-1")))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(name);
        }
        assertThatThrownBy(() -> RereadRetry.fromEnvironment(
                Map.of(RereadRetry.ENV_INITIAL_SECONDS, "0")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RereadRetry.fromEnvironment(
                Map.of(RereadRetry.ENV_MAX_ATTEMPTS, "99999999999")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(RereadRetry.ENV_MAX_ATTEMPTS);
        assertThatThrownBy(() -> RereadRetry.fromEnvironment(Map.of(
                RereadRetry.ENV_INITIAL_SECONDS, "60", RereadRetry.ENV_MAX_DELAY_SECONDS, "30")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(RereadRetry.ENV_MAX_DELAY_SECONDS);
    }
}
