package ai.pipestream.confluence;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** How a 429 lowers the request rate and how it grows back, on a clock of the test's own. */
class RequestRateTest {

    private static final long SECOND = Duration.ofSeconds(1).toNanos();

    private long now = -SECOND;

    /** How many requests start in {@code seconds} when every token is taken as soon as it is there. */
    private int startedIn(RequestRate rate, long seconds) {
        long end = now + seconds * SECOND;
        int started = 0;
        while (true) {
            long wait = rate.take(now);
            if (wait == 0) {
                started++;
            } else if (now + wait > end) {
                now = end;
                return started;
            } else {
                now += wait;
            }
        }
    }

    @Test
    void aBurstIsOneSecondsWorthAndTheRestKeepsToTheRate() {
        RequestRate rate = new RequestRate(40, now);

        assertThat(startedIn(rate, 10)).isBetween(438, 441);
        assertThat(rate.perSecond()).isEqualTo(40);
    }

    @Test
    void a429HalvesTheRateOnceForTheRequestsInFlightTogether() {
        RequestRate rate = new RequestRate(40, now);
        long sentAfter = rate.slowdowns();

        assertThat(rate.slowDown(sentAfter, now + SECOND)).isTrue();
        assertThat(rate.slowDown(sentAfter, now + 2 * SECOND)).isFalse();
        assertThat(rate.perSecond()).isEqualTo(20);
        assertThat(rate.take(now + SECOND)).as("the later pause counts").isGreaterThan(SECOND);

        assertThat(rate.slowDown(rate.slowdowns(), now)).isTrue();
        assertThat(rate.perSecond()).isEqualTo(10);
    }

    @Test
    void theRateGrowsBackToTheConfiguredOneAndNotBeyond() {
        RequestRate rate = new RequestRate(40, now);
        rate.slowDown(rate.slowdowns(), now);

        int firstSeconds = startedIn(rate, 10);
        startedIn(rate, RequestRate.RECOVERY.toSeconds() / 2);

        assertThat(firstSeconds).isBetween(195, 215);
        assertThat(rate.perSecond()).isEqualTo(40);
    }

    @Test
    void theRateStaysAtOneRequestASecondOrAtALowerConfiguredOne() {
        RequestRate rate = new RequestRate(3, now);
        RequestRate slow = new RequestRate(0.5, now);
        for (int refused = 0; refused < 5; refused++) {
            rate.slowDown(rate.slowdowns(), now);
            slow.slowDown(slow.slowdowns(), now);
        }

        assertThat(rate.perSecond()).isEqualTo(1);
        assertThat(slow.perSecond()).isEqualTo(0.5);
    }

    /** A site that takes fewer requests than configured: most requests pass, and few are refused. */
    @Test
    void aSiteWithALowerLimitRefusesFewRequests() {
        RequestRate rate = new RequestRate(40, now);
        int limit = 15;
        int sent = 0;
        int refused = 0;
        for (int second = 0; second < 1800; second++) {
            int started = startedIn(rate, 1);
            sent += started;
            if (started > limit) {
                refused += started - limit;
                rate.slowDown(rate.slowdowns(), now + SECOND);
                now += SECOND;
                second++;
            }
        }

        assertThat(sent - refused).as("requests served in 30 minutes").isGreaterThan(1800 * limit / 2);
        assertThat(refused).as("requests refused").isLessThan(sent / 20);
    }
}
