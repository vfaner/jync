package com.qqmu.jync.service.migration;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;

import com.qqmu.jync.service.etl.EtlExecutionGuard;

/**
 * One slot per migration task: the shared cross-node lease (the same store ETL tasks, batches
 * and workflows use) plus the in-process cancellation token belonging to the local run.
 *
 * <p>Before v2.7.1 the slot was in-memory only — on a multi-instance deployment two nodes
 * could run the same task at the same time and write the same target. The lease closes that;
 * a draining node also refuses new migration runs, exactly like new ETL runs.
 *
 * <p>The cancellation token stays local: {@link #cancel} stops a run on the node executing
 * it. Crashes are covered by the lease TTL plus {@code MigrationRunRecovery}, which closes
 * orphaned RUNNING rows on startup.
 */
@Component
public class MigrationExecutionGuard {

    /** Key namespace inside the shared lease table, matching "batch:" and "workflow:". */
    static String migrationKey(Long taskId) {
        return "migration:" + taskId;
    }

    private final EtlExecutionGuard leases;
    private final Map<Long, MigrationCancellation> running = new ConcurrentHashMap<>();

    public MigrationExecutionGuard(EtlExecutionGuard leases) {
        this.leases = leases;
    }

    /** Claims the task's slot locally and across the cluster, and creates its cancel token. */
    public boolean tryAcquire(Long taskId) {
        if (running.putIfAbsent(taskId, new MigrationCancellation()) != null) {
            return false;
        }
        if (!leases.tryAcquire(migrationKey(taskId))) {
            // Another node holds the lease (or this one is draining): give the local slot
            // back so a later attempt starts clean.
            running.remove(taskId);
            return false;
        }
        return true;
    }

    public void release(Long taskId) {
        running.remove(taskId);
        leases.release(migrationKey(taskId));
    }

    /** A local run, or a live lease on another node (one indexed read when none is local). */
    public boolean isRunning(Long taskId) {
        return running.containsKey(taskId) || leases.isLeased(migrationKey(taskId));
    }

    /**
     * The running subset of {@code taskIds} for a list page: local slots plus one batched
     * lease read, instead of a lease SELECT per row.
     */
    public java.util.Set<Long> runningIds(java.util.Collection<Long> taskIds) {
        if (taskIds == null || taskIds.isEmpty()) {
            return java.util.Set.of();
        }
        Map<String, Long> byKey = new java.util.HashMap<>();
        for (Long taskId : taskIds) {
            byKey.put(migrationKey(taskId), taskId);
        }
        java.util.Set<Long> live = new java.util.HashSet<>();
        for (String key : leases.liveKeys(byKey.keySet())) {
            Long taskId = byKey.get(key);
            if (taskId != null) {
                live.add(taskId);
            }
        }
        return live;
    }

    /** Returns the token for a locally running task, or null when this node has no run. */
    public MigrationCancellation cancellation(Long taskId) {
        return running.get(taskId);
    }

    /** Returns false when the task is not running on this node; cancel is node-local. */
    public boolean cancel(Long taskId) {
        MigrationCancellation token = running.get(taskId);
        if (token == null) {
            return false;
        }
        token.cancel();
        return true;
    }
}
