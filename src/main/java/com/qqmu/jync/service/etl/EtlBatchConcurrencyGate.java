package com.qqmu.jync.service.etl;

/**
 * Adaptive concurrency gate for one parallel batch run.
 *
 * <p>The member pool never grows beyond the configured worker count; the gate decides how
 * many of those workers may be active at once. A member failure halves the active limit
 * (down to 1) so a struggling source/target is not hammered by the remaining queued members;
 * two consecutive successes raise it by one again, up to the configured maximum. This gives
 * the parallel batch a simple backpressure/recovery loop without reconfiguring the pool.
 */
final class EtlBatchConcurrencyGate {

    private final int max;
    private int limit;
    private int active;
    private int consecutiveSuccess;

    EtlBatchConcurrencyGate(int max) {
        this.max = Math.max(1, max);
        this.limit = this.max;
    }

    synchronized void acquire() throws InterruptedException {
        while (active >= limit) {
            wait();
        }
        active++;
    }

    /**
     * Releases one slot. {@code failure == null} is neutral (skipped/canceled/queued cancel);
     * {@code true} degrades the limit, {@code false} (success) gradually restores it.
     */
    synchronized void release(Boolean failure) {
        active = Math.max(0, active - 1);
        if (failure == null) {
            notifyAll();
            return;
        }
        if (failure) {
            consecutiveSuccess = 0;
            if (limit > 1) {
                limit = Math.max(1, limit / 2);
            }
        } else if (limit < max) {
            if (++consecutiveSuccess >= 2) {
                limit++;
                consecutiveSuccess = 0;
            }
        }
        notifyAll();
    }

    synchronized int limit() {
        return limit;
    }

    synchronized int max() {
        return max;
    }
}
