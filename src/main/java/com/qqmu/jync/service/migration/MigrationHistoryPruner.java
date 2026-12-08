package com.qqmu.jync.service.migration;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import lombok.extern.slf4j.Slf4j;

/**
 * Bounded dedicated-migration history, mirroring {@code EtlHistoryPruner}. Without it the
 * run and per-index evidence tables grow forever. Retention comes from
 * {@code sync.migration.history-retention-days}; zero or less disables the cleanup. RUNNING
 * rows are never removed (the store's purge excludes them).
 *
 * <p>Daily, with a first run delayed past startup like the other pruners; a failure is
 * logged and swallowed so one bad run cannot cancel the schedule.
 */
@Service
@Slf4j
public class MigrationHistoryPruner {

    private final MigrationRunStore store;
    private final int retentionDays;

    public MigrationHistoryPruner(MigrationRunStore store,
                                  @Value("${sync.migration.history-retention-days:180}")
                                  int retentionDays) {
        this.store = store;
        this.retentionDays = retentionDays;
    }

    @Scheduled(initialDelay = 12 * 60_000L, fixedDelay = 24 * 60 * 60_000L)
    public void prune() {
        if (retentionDays <= 0) {
            return;
        }
        try {
            int deleted = store.purgeBefore(
                    Instant.now().minus(retentionDays, ChronoUnit.DAYS), null);
            if (deleted > 0) {
                log.info("Pruned {} migration run(s) older than {} day(s)",
                        deleted, retentionDays);
            }
        } catch (RuntimeException e) {
            log.warn("Could not prune migration history older than {} days: {}",
                    retentionDays, e.getMessage());
        }
    }
}
