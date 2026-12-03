package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.List;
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
                          String batchRunId, Instant startedAt) {
        startTask(taskId, batchId, trigger, batchRunId, startedAt, null);
    }

    public void startTask(Long taskId, Long batchId, EtlRunTrigger trigger,
                          String batchRunId, Instant startedAt, String runToken) {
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
            progress.setPhase("COPY");
            progress.setRowsRead(0L);
            progress.setRowsWritten(0L);
            save(progress);
        } catch (RuntimeException e) {
            warn("start task " + taskId, e);
        }
    }

    public void updateTask(Long taskId, long rowsRead, long rowsWritten) {
        try {
            repository.findById("task:" + taskId).ifPresent(progress -> {
                progress.setRowsRead(rowsRead);
                progress.setRowsWritten(rowsWritten);
                progress.setHeartbeatAt(Instant.now());
                save(progress);
                if (progress.getBatchId() != null) {
                    // Keep the batch aggregate live while its current member is copying:
                    // completed members are the base, this member's rows are the increment.
                    repository.findById("batch:" + progress.getBatchId()).ifPresent(batch -> {
                        batch.setCurrentTaskId(taskId);
                        batch.setRowsRead((batch.getBaseRowsRead() == null ? 0L
                                : batch.getBaseRowsRead()) + rowsRead);
                        batch.setRowsWritten((batch.getBaseRowsWritten() == null ? 0L
                                : batch.getBaseRowsWritten()) + rowsWritten);
                        batch.setHeartbeatAt(Instant.now());
                        save(batch);
                    });
                }
            });
        } catch (RuntimeException e) {
            warn("update task " + taskId, e);
        }
    }

    /** Writes a shared cancellation request; the owning node observes it on its next poll. */
    public boolean requestCancelTask(Long taskId, String reason) {
        try {
            return repository.findById("task:" + taskId).map(progress -> {
                progress.setCancelRequestedAt(Instant.now());
                progress.setCancelReason(reason == null || reason.isBlank()
                        ? "error.etl.cancelled" : reason);
                save(progress);
                return true;
            }).orElse(false);
        } catch (RuntimeException e) {
            warn("request cancel task " + taskId, e);
            return false;
        }
    }

    public boolean requestCancelBatch(Long batchId, String reason) {
        try {
            return repository.requestCancelForBatch(batchId, Instant.now(),
                    reason == null || reason.isBlank() ? "error.etl.cancelled" : reason) > 0;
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

    public void startBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt) {
        startBatch(batchId, trigger, members, startedAt, null);
    }

    public void startBatch(Long batchId, EtlRunTrigger trigger, int members, Instant startedAt,
                           String runToken) {
        cleanupStale();
        try {
            EtlProgress progress = new EtlProgress();
            progress.setProgressKey("batch:" + batchId);
            progress.setBatchId(batchId);
            progress.setRunToken(runToken);
            progress.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
            progress.setStartedAt(startedAt);
            progress.setHeartbeatAt(startedAt);
            progress.setPhase("RUNNING");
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
            repository.findById("batch:" + batchId).ifPresent(progress -> {
                progress.setCurrentTaskId(currentTaskId);
                progress.setCompletedMembers(completedMembers);
                progress.setBaseRowsRead(rowsRead);
                progress.setBaseRowsWritten(rowsWritten);
                progress.setRowsRead(rowsRead);
                progress.setRowsWritten(rowsWritten);
                progress.setHeartbeatAt(Instant.now());
                save(progress);
            });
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
