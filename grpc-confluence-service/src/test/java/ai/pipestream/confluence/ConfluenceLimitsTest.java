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
        assertThat(limits.catalogCache()).isEqualTo(Duration.ofMinutes(15));
    }

    @Test
    void theEnvironmentSetsEachLimit() {
        ConfluenceLimits limits = ConfluenceLimits.fromEnvironment(Map.of(
                ConfluenceLimits.ENV_MAX_IN_FLIGHT, " 3 ",
                ConfluenceLimits.ENV_REQUESTS_PER_SECOND, "2.5",
                ConfluenceLimits.ENV_CRAWL_WORKERS, "4",
                ConfluenceLimits.ENV_CATALOG_CACHE_SECONDS, "60",
                ConfluenceLimits.ENV_ACTION_TASK_WAIT_SECONDS, "30"));

        assertThat(limits).isEqualTo(new ConfluenceLimits(3, 2.5, 4, Duration.ofSeconds(60),
                Duration.ofSeconds(30)));
        // 0 reads a background task once.
        assertThat(ConfluenceLimits.fromEnvironment(Map.of(
                ConfluenceLimits.ENV_ACTION_TASK_WAIT_SECONDS, "0")).actionTaskWait()).isZero();
        // 0 reads the catalog on every rpc.
        assertThat(ConfluenceLimits.fromEnvironment(Map.of(
                ConfluenceLimits.ENV_CATALOG_CACHE_SECONDS, "0")).catalogCache()).isZero();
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
                ConfluenceLimits.ENV_CATALOG_CACHE_SECONDS, ConfluenceLimits.ENV_ACTION_TASK_WAIT_SECONDS}) {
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
    }

    @Test
    void aRequestGapBecomesARate() {
        assertThat(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ofMillis(100)))
                .isEqualTo(new ConfluenceLimits(8, 10.0, 16));
        assertThat(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO).requestsPerSecond())
                .isZero();
    }

    @Test
    void theCatalogCacheCanBeReplaced() {
        assertThat(ConfluenceLimits.DEFAULTS.withCatalogCache(Duration.ofSeconds(5)))
                .isEqualTo(new ConfluenceLimits(8, 10.0, 16, Duration.ofSeconds(5)));
    }

    @Test
    void theWaitForABackgroundTaskCanBeReplaced() {
        assertThat(ConfluenceLimits.DEFAULTS.withActionTaskWait(Duration.ofSeconds(5)))
                .isEqualTo(new ConfluenceLimits(8, 10.0, 16, Duration.ofMinutes(15), Duration.ofSeconds(5)));
    }
}
