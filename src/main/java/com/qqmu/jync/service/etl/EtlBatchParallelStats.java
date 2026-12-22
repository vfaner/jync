package com.qqmu.jync.service.etl;

import java.util.concurrent.atomic.LongAdder;

/**
 * Process-local counters for ETL batch members that actually ran through the opt-in
 * parallel pool. Members are submitted together to a fixed pool, so the elapsed time from
 * submit to worker entry is the queue wait the operator needs to size
 * {@code sync.etl.batch-parallelism}: long waits mean the members are not independent
 * enough to benefit from more workers.
 */
public final class EtlBatchParallelStats {

    private static final LongAdder RUNS = new LongAdder();
    private static final LongAdder MEMBERS = new LongAdder();
    private static final LongAdder QUEUE_WAIT_NANOS = new LongAdder();

    private EtlBatchParallelStats() {
    }

    public record Totals(long runs, long members, long queueWaitNanos) {
    }

    public static void recordRun() {
        RUNS.increment();
    }

    public static void recordMemberQueueWait(long nanos) {
        MEMBERS.increment();
        QUEUE_WAIT_NANOS.add(Math.max(0L, nanos));
    }

    public static Totals totals() {
        return new Totals(RUNS.sum(), MEMBERS.sum(), QUEUE_WAIT_NANOS.sum());
    }

    public static void clear() {
        RUNS.reset();
        MEMBERS.reset();
        QUEUE_WAIT_NANOS.reset();
    }
}
