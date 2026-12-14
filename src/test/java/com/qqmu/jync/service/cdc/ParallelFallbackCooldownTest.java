package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

class ParallelFallbackCooldownTest {

    @Test
    void pausesAfterConsecutiveFallbacksAndRetriesAfterTheWindow() {
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        ParallelFallbackCooldown cooldown =
                new ParallelFallbackCooldown(1_000L, clock::get);

        assertThat(cooldown.allowParallel()).isTrue();
        assertThat(cooldown.recordFallback()).isFalse();
        assertThat(cooldown.allowParallel()).isTrue();
        assertThat(cooldown.recordFallback()).isTrue();
        assertThat(cooldown.allowParallel()).isFalse();

        clock.addAndGet(999_000_000L);
        assertThat(cooldown.allowParallel()).isFalse();
        clock.addAndGet(1_000_000L);
        assertThat(cooldown.allowParallel()).isTrue();

        // After the window the counter starts fresh: one fallback does not re-pause.
        assertThat(cooldown.recordFallback()).isFalse();
        assertThat(cooldown.allowParallel()).isTrue();
    }

    @Test
    void successResetsTheConsecutiveFallbackCount() {
        AtomicLong clock = new AtomicLong();
        ParallelFallbackCooldown cooldown =
                new ParallelFallbackCooldown(1_000L, clock::get);

        assertThat(cooldown.recordFallback()).isFalse();
        cooldown.recordSuccess();
        assertThat(cooldown.recordFallback()).isFalse();
        assertThat(cooldown.allowParallel()).isTrue();
        assertThat(cooldown.recordFallback()).isTrue();
        assertThat(cooldown.allowParallel()).isFalse();
    }

    @Test
    void zeroCooldownDisablesPausing() {
        AtomicLong clock = new AtomicLong();
        ParallelFallbackCooldown cooldown =
                new ParallelFallbackCooldown(0L, clock::get);
        for (int i = 0; i < 10; i++) {
            assertThat(cooldown.recordFallback()).isFalse();
        }
        assertThat(cooldown.allowParallel()).isTrue();
        assertThat(cooldown.cooldownMillis()).isZero();
    }
}
