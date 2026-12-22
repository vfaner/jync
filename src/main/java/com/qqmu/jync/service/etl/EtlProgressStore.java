package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.repository.EtlProgressRepository;

/**
 * Best-effort live progress. A progress write is never allowed to fail the data copy: the
 * metadata store may be slow or briefly unavailable, while the target transaction is the work
 * that matters. Rows older than {@link #STALE_AFTER} are ignored by {@link #activeSince} and
 * removed when the next run starts.
 */
@Component
public class EtlProgressStore {

    private static final Logger log = LoggerFactory.getLogger(EtlProgressStore.class);
    public static final java.time.Duration STALE_AFTER = java.time.Duration.ofMinutes(2);

    private final EtlProgressRepository repository;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlExecutionGuard guard;

    public EtlProgressStore(EtlProgressRepository repository) {
        this.repository = repository;
    }

    public void startTask(Long taskId, Long batchId, EtlRunTrigger trigger,
                          String batchRunId, Instant startedAt, String runToken) {
        String key = "task:" + taskId;
        try {
            EtlProgress existing = repository.findById(key).orElse(null);
            if (existing != null && Objects.equals(existing.getRunToken(), runToken)) {
                // A queued row of this run: only advance the phase so a cancel request
                // written meanwhile is not overwritten.
                repository.markStarted(key, "COPY", startedAt, batchRunId);
                return;
            }
        } catch (RuntimeException e) {
            warn("start task " + taskId, e);
            return;
        }
        saveTask(taskId, batchId, trigger, batchRunId, startedAt, runToken, "COPY");
    }

    /**
     * A submit-time row so a queued run is visible to other nodes (and cancelable there)
     * before a worker picks it up. Starting the run overwrites it with phase COPY.
     */
    public void queueTask(Long taskId, Long batchId, EtlRunTrigger trigger,
                          Instant startedAt, String runToken) {
        saveTask(taskId, batchId, trigger, null, startedAt, runToken, "QUEUED");
    }

    private void saveTask(Long taskId, Long batchId, EtlRunTrigger trigger, String batchRunId,
                          Instant startedAt, String runToken, String phase) {
        cleanupStale();
        try {
            EtlProgress progress = new EtlProgress();
            progress.setProgressKey("task:" + taskId);
            progress.setTaskId(taskId);
            progress.setBatchId(batchId);
            progress.setBatchRunId(batchRunId);
            progress.setRunToken(runToken);
            progress.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
            progress.setStartedAt(startedAt);
            progress.setHeartbeatAt(startedAt);
            progress.setPhase(phase);
            progress.setRowsRead(0L);
            progress.setRowsWritten(0L);
            save(progress);
        } catch (RuntimeException e) {
            warn("start task " + taskId, e);
        }
    }

    public void updateTask(Long taskId, long rowsRead, long rowsWritten) {
        try {
            EtlProgress progress = repository.findById("task:" + taskId).orElse(null);
            if (progress == null) {
                return;
            }
            updateTask(taskId, progress.getBatchId(), rowsRead, rowsWritten);
        } catch (RuntimeException e) {
            warn("update task " + taskId, e);
        }
    }

    /**
     * Progress callback where the caller already knows the member's batch id (from the task
     * row it just loaded): skips the findById that otherwise ran on every progress tick.
     */
    public void updateTask(Long taskId, Long batchId, long rowsRead, long rowsWritten) {
        try {
            String key = "task:" + taskId;
            Instant now = Instant.now();
            // Narrow updates: a full-entity merge would overwrite a cancel request written
            // by another node between the read and save.
            int updated = repository.updateTaskCounters(key, rowsRead, rowsWritten, now);
            if (updated > 0 && batchId != null) {
                repository.updateBatchCurrent("batch:" + batchId, taskId,
                        rowsRead, rowsWritten, now);
            }
        } catch (RuntimeException e) {
            warn("update task " + taskId, e);
        }
    }

    /**
     * Writes a shared cancellation request; the owning node observes it on its next poll.
     * The update is scoped to the token read here, so a delayed click for a run that has
     * already finished cannot cancel the same task's next run.
     */
    public boolean requestCancelTask(Long taskId, String reason) {
        String key = "task:" + taskId;
        String reasonText = reason == null || reason.isBlank()
                ? "error.etl.cancelled" : reason;
        try {
            EtlProgress current = repository.findById(key).orElse(null);
            if (current == null) {
                return false;
            }
            String token = current.getRunToken();
            Instant now = Instant.now();
            int updated = token == null || token.isBlank()
                    ? repository.requestCancelTask(key, now, reasonText)
                    : repository.requestCancelTaskForToken(key, token, now, reasonText);
            if (updated > 0) {
                return true;
            }
            EtlProgress after = repository.findById(key).orElse(null);
            return after != null && Objects.equals(after.getRunToken(), token)
                    && (token == null || token.isBlank()
                            || after.getCancelRequestedAt() != null);
        } catch (RuntimeException e) {
            warn("request cancel task " + taskId, e);
            return false;
        }
    }

    public boolean requestCancelBatch(Long batchId, String reason) {
        String key = "batch:" + batchId;
        String reasonText = reason == null || reason.isBlank()
                ? "error.etl.cancelled" : reason;
        try {
            EtlProgress current = repository.findById(key).orElse(null);
            if (current == null) {
                if (repository.requestCancelForBatch(batchId, Instant.now(), reasonText) > 0) {
                    return true;
                }
                return repository.existsByBatchId(batchId);
            }
            String token = current.getRunToken();
            Instant now = Instant.now();
            if (token == null || token.isBlank()) {
                if (repository.requestCancelForBatch(batchId, now, reasonText) > 0) {
                    return true;
                }
                return repository.existsByBatchId(batchId);
            }
            int updated = repository.requestCancelBatchForToken(key, token, now, reasonText);
            if (updated == 0) {
                EtlProgress after = repository.findById(key).orElse(null);
                return after != null && Objects.equals(after.getRunToken(), token)
                        && after.getCancelRequestedAt() != null;
            }
            String batchRunId = current.getBatchRunId();
            if (batchRunId != null && !batchRunId.isBlank()) {
                repository.requestCancelMembersForBatchRun(batchId, batchRunId, now,
                        reasonText);
            }
            return true;
        } catch (RuntimeException e) {
            warn("request cancel batch " + batchId, e);
            return false;
        }
    }

    /**
     * Whether another node has requested cancellation of this task execution. Checked right
     * before a queued run starts so a cancel written while it waited is not missed by the
     * periodic poll.
     */
    public boolean isTaskCancelRequested(Long taskId, String runToken) {
        try {
            EtlProgress task = repository.findById("task:" + taskId).orElse(null);
            return task != null && task.getCancelRequestedAt() != null
                    && Objects.equals(task.getRunToken(), runToken);
        } catch (RuntimeException e) {
            warn("read task cancel " + taskId, e);
            return false;
        }
    }

    /**
     * Whether another node has requested cancellation of this batch execution. Used by the
     * member loop and each member start so a cancel written before a new member row appeared
     * is still observed instead of being lost in the gap.
     */
    public boolean isBatchCancelRequested(Long batchId, String batchRunId) {
        try {
            EtlProgress batch = repository.findById("batch:" + batchId).orElse(null);
            if (batch == null || batch.getCancelRequestedAt() == null) {
                return false;
            }
            return batchRunId == null || batchRunId.isBlank()
                    || Objects.equals(batchRunId, batch.getBatchRunId());
        } catch (RuntimeException e) {
            warn("read batch cancel " + batchId, e);
            return false;
        }
    }

    public void finishTask(Long taskId) {
        try {
            repository.deleteById("task:" + taskId);
        } catch (RuntimeException e) {
            warn("finish task " + taskId, e);
        }
    }

    /**
     * Finishes only the row carrying this execution's token. A node that lost its lease and
     * exits after another node started the same task must not remove the new owner's row.
     */
    public void finishTask(Long taskId, String runToken) {
        if (runToken == null || runToken.isBlank()) {
            finishTask(taskId);
            return;
        }
        try {
            repository.deleteByKeyAndToken("task:" + taskId, runToken);
        } catch (RuntimeException e) {
            warn("finish task " + taskId, e);
        }
    }

    public void startBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt,
                           String runToken) {
        startBatch(batchId, trigger, members, startedAt, runToken, null);
    }

    public void startBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt,
                           String runToken, String batchRunId) {
        String key = "batch:" + batchId;
        try {
            EtlProgress existing = repository.findById(key).orElse(null);
            if (existing != null && Objects.equals(existing.getRunToken(), runToken)) {
                repository.markStarted(key, "RUNNING", startedAt, batchRunId);
                return;
            }
        } catch (RuntimeException e) {
            warn("start batch " + batchId, e);
            return;
        }
        saveBatch(batchId, trigger, members, startedAt, runToken, "RUNNING", batchRunId);
    }

    /** Submit-time row for a queued batch, so another node can see and cancel it. */
    public void queueBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt,
                           String runToken) {
        saveBatch(batchId, trigger, members, startedAt, runToken, "QUEUED", null);
    }

    private void saveBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt,
                           String runToken, String phase, String batchRunId) {
        cleanupStale();
        try {
            EtlProgress progress = new EtlProgress();
            progress.setProgressKey("batch:" + batchId);
            progress.setBatchId(batchId);
            progress.setRunToken(runToken);
            progress.setBatchRunId(batchRunId);
            progress.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
            progress.setStartedAt(startedAt);
            progress.setHeartbeatAt(startedAt);
            progress.setPhase(phase);
            progress.setRowsRead(0L);
            progress.setRowsWritten(0L);
            progress.setTotalMembers(members);
            progress.setCompletedMembers(0);
            save(progress);
        } catch (RuntimeException e) {
            warn("start batch " + batchId, e);
        }
    }

    public void updateBatch(Long batchId, Long currentTaskId, int completedMembers,
                            long rowsRead, long rowsWritten) {
        try {
            repository.updateBatchBase("batch:" + batchId, currentTaskId, completedMembers,
                    rowsRead, rowsWritten, Instant.now());
        } catch (RuntimeException e) {
            warn("update batch " + batchId, e);
        }
    }

    public void finishBatch(Long batchId) {
        try {
            repository.deleteById("batch:" + batchId);
        } catch (RuntimeException e) {
            warn("finish batch " + batchId, e);
        }
    }

    /** Token-scoped variant: never removes a row a new lease owner has already written. */
    public void finishBatch(Long batchId, String runToken) {
        if (runToken == null || runToken.isBlank()) {
            finishBatch(batchId);
            return;
        }
        try {
            repository.deleteByKeyAndToken("batch:" + batchId, runToken);
        } catch (RuntimeException e) {
            warn("finish batch " + batchId, e);
        }
    }

    public Optional<EtlProgress> task(Long taskId) {
        try {
            return repository.findById("task:" + taskId)
                    .filter(progress -> !stale(progress)
                            || (guard != null && guard.isLeasedOrUnknown("task:" + taskId)));
        } catch (RuntimeException e) {
            warn("read task " + taskId, e);
            return Optional.empty();
        }
    }

    public Optional<EtlProgress> batch(Long batchId) {
        try {
            return repository.findById("batch:" + batchId)
                    .filter(progress -> !stale(progress)
                            || (guard != null && guard.isLeasedOrUnknown("batch:" + batchId)));
        } catch (RuntimeException e) {
            warn("read batch " + batchId, e);
            return Optional.empty();
        }
    }

    /** Cluster-wide housekeeping; startTask/startBatch also clean opportunistically. */
    @Scheduled(initialDelay = 5 * 60_000L, fixedDelay = 10 * 60_000L)
    public void pruneStale() {
        cleanupStale();
    }

    public List<EtlProgress> activeSince(Instant since) {
        try {
            List<EtlProgress> fresh = repository.findByHeartbeatAtAfterOrderByStartedAtAsc(since);
            if (guard == null) {
                return fresh;
            }
            Map<String, EtlProgress> byKey = new LinkedHashMap<>();
            for (EtlProgress progress : fresh) {
                if (progress != null && progress.getProgressKey() != null) {
                    byKey.put(progress.getProgressKey(), progress);
                }
            }
            for (EtlProgress progress : repository.findByHeartbeatAtBefore(since)) {
                if (progress == null || progress.getProgressKey() == null
                        || byKey.containsKey(progress.getProgressKey())) {
                    continue;
                }
                if (guard.isLeasedOrUnknown(progress.getProgressKey())) {
                    byKey.put(progress.getProgressKey(), progress);
                }
            }
            List<EtlProgress> merged = new ArrayList<>(byKey.values());
            merged.sort(java.util.Comparator.comparing(EtlProgress::getStartedAt,
                    java.util.Comparator.nullsLast(java.util.Comparator.naturalOrder())));
            return merged;
        } catch (RuntimeException e) {
            warn("read active progress", e);
            return List.of();
        }
    }

    private void save(EtlProgress progress) {
        repository.save(progress);
    }

    private void cleanupStale() {
        try {
            Instant cutoff = Instant.now().minus(STALE_AFTER);
            for (EtlProgress progress : repository.findByHeartbeatAtBefore(cutoff)) {
                if (progress == null || progress.getProgressKey() == null) {
                    continue;
                }
                if (guard != null && guard.isLeasedOrUnknown(progress.getProgressKey())) {
                    continue;
                }
                String token = progress.getRunToken();
                if (token != null && !token.isBlank()) {
                    repository.deleteByKeyAndToken(progress.getProgressKey(), token);
                } else {
                    repository.deleteById(progress.getProgressKey());
                }
            }
        } catch (RuntimeException e) {
            warn("clean stale", e);
        }
    }

    private static boolean stale(EtlProgress progress) {
        return progress.getHeartbeatAt() == null
                || progress.getHeartbeatAt().isBefore(Instant.now().minus(STALE_AFTER));
    }

    private void warn(String action, RuntimeException e) {
        log.warn("Could not {} ETL progress: {}", action, e.toString());
    }
}
