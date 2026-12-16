package com.qqmu.jync.service.cdc;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import jakarta.annotation.PreDestroy;

import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import com.qqmu.jync.service.sync.SkippedDdlEvent;

import lombok.extern.slf4j.Slf4j;

/**
 * Applies the safe subset of CDC DDL automatically: only ALTER TABLE ... ADD COLUMN
 * statements whose columns are nullable and carry no key/identity/generated clause, and
 * only for single-target projects with the project switch enabled. Everything else keeps
 * the normal pending DDL task for human review.
 */
@Slf4j
@Component
public class CdcDdlAutoExecutor {

    private final CdcDdlTaskService tasks;

    /** Daemon executor: target ALTER TABLE must not block the CDC consumer's own thread. */
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "jync-cdc-ddl-auto");
        t.setDaemon(true);
        return t;
    });

    /**
     * Per-project pending DDL future. Consumers await this before opening the next target
     * transaction, so rows after the DDL cannot race the ALTER while the consumer itself
     * keeps reading/buffering. A single project's DDLs run in event order; different
     * projects share the small daemon executor (auto-DDL is rare).
     */
    private static final Map<Long, CompletableFuture<Void>> PENDING = new ConcurrentHashMap<>();

    /** Blocks the target-open path until the project's queued auto-DDL has finished. */
    static void awaitPending(Long projectId) {
        if (projectId == null) {
            return;
        }
        CompletableFuture<Void> pending = PENDING.get(projectId);
        if (pending == null) {
            return;
        }
        try {
            pending.get(30, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            // Do not hang the whole CDC stream on a metadata-lock-bound ALTER forever; the
            // projection path keeps rows flowing and the pending task stays visible.
            log.warn("Automatic CDC ADD COLUMN for project {} has not completed within 30s;"
                    + " continuing with column projection (task remains pending)", projectId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException ignored) {
            // runAuto logs its own failure; the task row remains pending for the operator.
        }
    }

    public CdcDdlAutoExecutor(CdcDdlTaskService tasks) {
        this.tasks = tasks;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onSkippedDdl(SkippedDdlEvent event) {
        Long projectId = event.projectId();
        if (projectId == null) {
            runAuto(event);
            return;
        }
        CompletableFuture<Void> next = new CompletableFuture<>();
        CompletableFuture<Void> previous = PENDING.put(projectId, next);
        Runnable work = () -> {
            try {
                runAuto(event);
            } finally {
                next.complete(null);
                PENDING.remove(projectId, next);
            }
        };
        try {
            if (previous == null) {
                executor.execute(work);
            } else {
                previous.whenComplete((ignored, failure) -> {
                    try {
                        executor.execute(work);
                    } catch (RejectedExecutionException rejected) {
                        doneQuietly(projectId, next, work, rejected);
                    }
                });
            }
        } catch (RejectedExecutionException rejected) {
            doneQuietly(projectId, next, work, rejected);
        }
    }

    private void doneQuietly(Long projectId, CompletableFuture<Void> next, Runnable work,
                             RejectedExecutionException rejected) {
        next.complete(null);
        PENDING.remove(projectId, next);
        log.warn("Automatic CDC DDL executor refused the task; applying inline: {}",
                rejected.toString());
        work.run();
    }

    private void runAuto(SkippedDdlEvent event) {
        try {
            tasks.tryAutoAddColumn(event.logId(), event.sql());
        } catch (RuntimeException e) {
            // Never turn an auto-apply failure into a consumer failure: the task stays
            // pending and the administrator can run it manually.
            log.warn("Automatic CDC ADD COLUMN failed for change-log entry {}: {}",
                    event.logId(), e.toString());
        }
    }

    @PreDestroy
    void shutdown() {
        executor.shutdownNow();
    }
}
