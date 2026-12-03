package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;

/**
 * Bounded ETL history. The monitor keeps recent runs for diagnosis; without a pruner the two
 * history tables grow forever. The default is intentionally generous and can be disabled with
 * {@code sync.etl.history-retention-days=0}.
 */
@Service
public class EtlHistoryPruner {

    private static final Logger log = LoggerFactory.getLogger(EtlHistoryPruner.class);

    private final EtlRunRepository runRepository;
    private final EtlBatchRunRepository batchRunRepository;
    private final int retentionDays;

    public EtlHistoryPruner(EtlRunRepository runRepository,
                            EtlBatchRunRepository batchRunRepository,
                            @Value("${sync.etl.history-retention-days:180}") int retentionDays) {
        this.runRepository = runRepository;
        this.batchRunRepository = batchRunRepository;
        this.retentionDays = retentionDays;
    }

    @Scheduled(initialDelay = 10 * 60_000L, fixedDelay = 24 * 60 * 60_000L)
    @Transactional
    public void prune() {
        if (retentionDays <= 0) {
            return;
        }
        Instant cutoff = Instant.now().minus(retentionDays, ChronoUnit.DAYS);
        try {
            long tasks = runRepository.deleteByOccurredAtBefore(cutoff);
            long batches = batchRunRepository.deleteByFinishedAtBefore(cutoff);
            if (tasks + batches > 0) {
                log.info("Pruned {} ETL task run(s) and {} batch run(s) older than {} days",
                        tasks, batches, retentionDays);
            }
        } catch (RuntimeException e) {
            log.warn("Could not prune ETL history older than {} days: {}",
                    retentionDays, e.getMessage());
        }
    }
}
