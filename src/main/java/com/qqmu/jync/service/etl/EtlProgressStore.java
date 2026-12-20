package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.List;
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
    public static final java.time.Duration STALE_AFTER = java.time.Duration.ofMinutes(30);

    private final EtlProgressRepository repository;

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

    /** Writes a shared cancellation request; the owning node observes it on its next poll. */
    public boolean requestCancelTask(Long taskId, String reason) {
        String key = "task:" + taskId;
        try {
            if (repository.requestCancelTask(key, Instant.now(),
                    reason == null || reason.isBlank() ? "error.etl.cancelled" : reason) > 0) {
                return true;
            }
            // A second click after the first request already set the flag is still a live
            // cancellation, not "not running".
            return repository.existsById(key);
        } catch (RuntimeException e) {
            warn("request cancel task " + taskId, e);
            return false;
        }
    }

    public boolean requestCancelBatch(Long batchId, String reason) {
        try {
            if (repository.requestCancelForBatch(batchId, Instant.now(),
                    reason == null || reason.isBlank() ? "error.etl.cancelled" : reason) > 0) {
                return true;
            }
            return repository.existsByBatchId(batchId);
        } catch (RuntimeException e) {
            warn("request cancel batch " + batchId, e);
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
        String key = "batch:" + batchId;
        try {
            EtlProgress existing = repository.findById(key).orElse(null);
            if (existing != null && Objects.equals(existing.getRunToken(), runToken)) {
                repository.markStarted(key, "RUNNING", startedAt, null);
                return;
            }
        } catch (RuntimeException e) {
            warn("start batch " + batchId, e);
            return;
        }
        saveBatch(batchId, trigger, members, startedAt, runToken, "RUNNING");
    }

    /** Submit-time row for a queued batch, so another node can see and cancel it. */
    public void queueBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt,
                           String runToken) {
        saveBatch(batchId, trigger, members, startedAt, runToken, "QUEUED");
    }

    private void saveBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt,
                           String runToken, String phase) {
        cleanupStale();
        try {
            EtlProgress progress = new EtlProgress();
            progress.setProgressKey("batch:" + batchId);
            progress.setBatchId(batchId);
            progress.setRunToken(runToken);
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
                    .filter(progress -> !stale(progress));
        } catch (RuntimeException e) {
            warn("read task " + taskId, e);
            return Optional.empty();
        }
    }

    public Optional<EtlProgress> batch(Long batchId) {
        try {
            return repository.findById("batch:" + batchId)
                    .filter(progress -> !stale(progress));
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
            return repository.findByHeartbeatAtAfterOrderByStartedAtAsc(since);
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
            repository.deleteByHeartbeatAtBefore(Instant.now().minus(STALE_AFTER));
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
