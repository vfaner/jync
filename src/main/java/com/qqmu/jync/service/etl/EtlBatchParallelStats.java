package com.qqmu.jync.service.etl;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Process-local counters for ETL batch members that actually ran through the opt-in
 * parallel pool. Members flow through a bounded in-flight window into the fixed worker
 * pool, so the elapsed time from submit to worker entry is the queue wait the operator
 * needs to size {@code sync.etl.batch-parallelism}: long waits mean the members are not
 * independent enough to benefit from more workers. Per-batch snapshots feed the batch
 * detail page; process-wide totals feed Prometheus.
 */
public final class EtlBatchParallelStats {

    private static final LongAdder RUNS = new LongAdder();
    private static final LongAdder MEMBERS = new LongAdder();
    private static final LongAdder QUEUE_WAIT_NANOS = new LongAdder();
    private static final ConcurrentHashMap<Long, BatchCounter> BY_BATCH =
            new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<Integer, LongAdder> PARALLELISM_RUNS =
            new ConcurrentHashMap<>();

    private EtlBatchParallelStats() {
    }

    public record Totals(long runs, long members, long queueWaitNanos) {
        public long averageQueueWaitNanos() {
            return members <= 0 ? 0L : queueWaitNanos / members;
        }
    }

    private static final class BatchCounter {
        final LongAdder runs = new LongAdder();
        final LongAdder members = new LongAdder();
        final LongAdder queueWaitNanos = new LongAdder();

        Totals totals() {
            return new Totals(runs.sum(), members.sum(), queueWaitNanos.sum());
        }
    }

    public static void recordRun() {
        recordRun(null);
    }

    public static void recordRun(Long batchId) {
        recordRun(batchId, 0);
    }

    /** Records a parallel run and the configured member worker count it used. */
    public static void recordRun(Long batchId, int parallelism) {
        RUNS.increment();
        if (parallelism > 1) {
            PARALLELISM_RUNS.computeIfAbsent(parallelism,
                    ignored -> new LongAdder()).increment();
        }
        if (batchId != null) {
            BY_BATCH.computeIfAbsent(batchId, ignored -> new BatchCounter()).runs.increment();
        }
    }

    public static void recordMemberQueueWait(long nanos) {
        recordMemberQueueWait(null, nanos);
    }

    public static void recordMemberQueueWait(Long batchId, long nanos) {
        long wait = Math.max(0L, nanos);
        MEMBERS.increment();
        QUEUE_WAIT_NANOS.add(wait);
        if (batchId != null) {
            BatchCounter counter = BY_BATCH.computeIfAbsent(batchId,
                    ignored -> new BatchCounter());
            counter.members.increment();
            counter.queueWaitNanos.add(wait);
        }
    }

    public static Totals totals() {
        return new Totals(RUNS.sum(), MEMBERS.sum(), QUEUE_WAIT_NANOS.sum());
    }

    public static Totals snapshot(Long batchId) {
        if (batchId == null) {
            return new Totals(0L, 0L, 0L);
        }
        BatchCounter counter = BY_BATCH.get(batchId);
        return counter == null ? new Totals(0L, 0L, 0L) : counter.totals();
    }

    /** Parallel runs by configured worker count, sorted ascending. */
    public static Map<Integer, Long> parallelismRunCounts() {
        Map<Integer, Long> out = new TreeMap<>();
        PARALLELISM_RUNS.forEach((workers, count) -> out.put(workers, count.sum()));
        return Collections.unmodifiableMap(out);
    }

    public static void evictBatch(Long batchId) {
        if (batchId != null) {
            BY_BATCH.remove(batchId);
        }
    }

    public static void clear() {
        RUNS.reset();
        MEMBERS.reset();
        QUEUE_WAIT_NANOS.reset();
        BY_BATCH.clear();
        PARALLELISM_RUNS.clear();
    }
}
