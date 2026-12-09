package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.junit.jupiter.api.Test;

class CronMisfiresTest {

    /** Hourly on the hour; local truncation makes the expectation zone-independent. */
    private static final String HOURLY = "0 0 * * * *";

    @Test
    void theLastFiringInsideTheWindowIsReturned() {
        Instant now = Instant.now();
        Instant expected = now.truncatedTo(ChronoUnit.HOURS);

        assertThat(CronMisfires.lastFireBefore(HOURLY, now, Duration.ofHours(3)))
                .contains(expected);
    }

    @Test
    void aWindowThatHoldsNoFiringIsEmpty() {
        // 10 minutes back from an hourly schedule: the last firing is up to 59 minutes ago.
        Instant now = Instant.now().truncatedTo(ChronoUnit.HOURS)
                .plus(Duration.ofMinutes(30));

        assertThat(CronMisfires.lastFireBefore(HOURLY, now, Duration.ofMinutes(10)))
                .isEmpty();
    }

    @Test
    void invalidExpressionsAndNonPositiveWindowsAreEmpty() {
        Instant now = Instant.now();

        assertThat(CronMisfires.lastFireBefore("not a cron", now, Duration.ofHours(1)))
                .isEmpty();
        assertThat(CronMisfires.lastFireBefore(null, now, Duration.ofHours(1))).isEmpty();
        assertThat(CronMisfires.lastFireBefore("  ", now, Duration.ofHours(1))).isEmpty();
        assertThat(CronMisfires.lastFireBefore(HOURLY, now, Duration.ZERO)).isEmpty();
        assertThat(CronMisfires.lastFireBefore(HOURLY, now, Duration.ofHours(-1)))
                .isEmpty();
    }

    @Test
    void aFiringAfterTheLastRunCountsAsMissed() {
        Instant now = Instant.now();

        // Last run two hours ago; the hourly firing of this hour passed since then.
        assertThat(CronMisfires.missedFire(HOURLY, now.minus(Duration.ofHours(2)), now,
                Duration.ofHours(24))).isTrue();
    }

    @Test
    void aRunNewerThanTheLastFiringIsNotBehind() {
        Instant now = Instant.now();

        assertThat(CronMisfires.missedFire(HOURLY, now, now, Duration.ofHours(24)))
                .isFalse();
    }

    @Test
    void aScheduleThatNeverRanIsNeverBehind() {
        // A task enabled at 10:00 with a 09:00 daily cron must not fire the moment the
        // instance boots; its first firing is the next real one.
        assertThat(CronMisfires.missedFire(HOURLY, null, Instant.now(),
                Duration.ofHours(24))).isFalse();
    }
}
