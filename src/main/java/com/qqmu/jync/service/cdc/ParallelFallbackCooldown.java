package com.qqmu.jync.service.cdc;

import java.util.function.LongSupplier;

/**
 * Small state machine that pauses per-table parallel CDC apply after consecutive failed
 * parallel attempts. Correctness never depends on it — the sequential path is the baseline
 * behavior — it only stops a persistently failing parallel layout (missing pool seats,
 * trigger/lock conflicts, ...) from paying a failed fan-out before every transaction.
 */
final class ParallelFallbackCooldown {

    /** Consecutive fallbacks before the parallel layout is paused. */
    static final int DEFAULT_THRESHOLD = 2;

    private final int threshold;
    private final long cooldownNanos;
    private final LongSupplier nanoClock;
    private int consecutiveFallbacks;
    private long coolingUntilNanos;

    ParallelFallbackCooldown(long cooldownMillis, LongSupplier nanoClock) {
        this(DEFAULT_THRESHOLD, cooldownMillis, nanoClock);
    }

    ParallelFallbackCooldown(int threshold, long cooldownMillis, LongSupplier nanoClock) {
        this.threshold = Math.max(1, threshold);
        this.cooldownNanos = Math.max(0L, cooldownMillis) * 1_000_000L;
        this.nanoClock = nanoClock == null ? System::nanoTime : nanoClock;
    }

    /** Whether a transaction may attempt the parallel layout right now. */
    boolean allowParallel() {
        return cooldownNanos <= 0L || nanoClock.getAsLong() >= coolingUntilNanos;
    }

    /**
     * Records one sequential fallback. Returns true when this fallback entered (or
     * re-entered) the cooldown window.
     */
    boolean recordFallback() {
        if (cooldownNanos <= 0L) {
            return false;
        }
        long now = nanoClock.getAsLong();
        if (now < coolingUntilNanos) {
            return false; // already cooling; this fallback was from an in-flight attempt
        }
        consecutiveFallbacks++;
        if (consecutiveFallbacks < threshold) {
            return false;
        }
        consecutiveFallbacks = 0;
        coolingUntilNanos = now + cooldownNanos;
        return true;
    }

    /** A parallel batch succeeded: forget earlier consecutive fallbacks. */
    void recordSuccess() {
        consecutiveFallbacks = 0;
    }

    long cooldownMillis() {
        return cooldownNanos / 1_000_000L;
    }
}
