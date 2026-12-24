package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;

/**
 * Bounded ETL history. The monitor keeps recent runs for diagnosis; without a pruner the
 * history tables grow forever. Task/batch runs use {@code sync.etl.history-retention-days};
 * workflow runs (and their node rows) use {@code sync.etl.workflow-retention-days}. Both are
 * intentionally generous and can be disabled with 0.
 */
@Service
public class EtlHistoryPruner {

    private static final Logger log = LoggerFactory.getLogger(EtlHistoryPruner.class);

    private final EtlRunRepository runRepository;
    private final EtlBatchRunRepository batchRunRepository;
    private final EtlWorkflowService workflowService;
    private final int retentionDays;
    private final int workflowRetentionDays;

    public EtlHistoryPruner(EtlRunRepository runRepository,
                            EtlBatchRunRepository batchRunRepository,
                            EtlWorkflowService workflowService,
                            SyncProperties properties) {
        this.runRepository = runRepository;
        this.batchRunRepository = batchRunRepository;
        this.workflowService = workflowService;
        this.retentionDays = properties.getEtl().getHistoryRetentionDays();
        this.workflowRetentionDays = properties.getEtl().getWorkflowRetentionDays();
    }

    @Scheduled(initialDelay = 10 * 60_000L, fixedDelay = 24 * 60 * 60_000L)
    public void prune() {
        pruneTaskAndBatchRuns();
        pruneWorkflowRuns();
    }

    /** One failure must not stop the other store from being pruned. */
    private void pruneTaskAndBatchRuns() {
        if (retentionDays <= 0) {
            return;
        }
        Instant cutoff = Instant.now().minus(retentionDays, ChronoUnit.DAYS);
        long tasks = prune(runRepository::deleteExpired, cutoff, "task");
        long batches = prune(batchRunRepository::deleteExpired, cutoff, "batch");
        if (tasks + batches > 0) {
            log.info("Pruned {} ETL task run(s) and {} batch run(s) older than {} days",
                    tasks, batches, retentionDays);
        }
    }

    /** One store failing must not prevent the other store's old rows from being pruned. */
    private long prune(java.util.function.ToIntFunction<Instant> delete, Instant cutoff,
                       String kind) {
        try {
            return delete.applyAsInt(cutoff);
        } catch (RuntimeException e) {
            log.warn("Could not prune ETL {} runs older than {} days: {}",
                    kind, retentionDays, e.getMessage());
            return 0L;
        }
    }

    /**
     * Workflow runs also remove their node rows. The service excludes RUNNING rows and pages
     * the deletes, so a large history does not build one giant IN list.
     */
    private void pruneWorkflowRuns() {
        if (workflowRetentionDays <= 0) {
            return;
        }
        Instant cutoff = Instant.now().minus(workflowRetentionDays, ChronoUnit.DAYS);
        try {
            int deleted = workflowService.purgeRunsBefore(cutoff, null, null);
            if (deleted > 0) {
                log.info("Pruned {} ETL workflow run(s) older than {} days",
                        deleted, workflowRetentionDays);
            }
        } catch (RuntimeException e) {
            log.warn("Could not prune ETL workflow runs older than {} days: {}",
                    workflowRetentionDays, e.getMessage());
        }
    }
}
