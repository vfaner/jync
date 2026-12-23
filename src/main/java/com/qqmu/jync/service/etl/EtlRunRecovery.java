package com.qqmu.jync.service.etl;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.repository.EtlProgressRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * 补记进程被强杀时丢失的任务/批次终态。
 *
 * <p>扫描、批次成员、批次汇总都只在正常结束时写 {@code etl_run}/{@code etl_batch_run}；
 * kill -9、容器被驱逐或 OOM 时进度行留着心跳，但历史里没有失败记录，页面继续显示上一次
 * SUCCESS。启动时把心跳超过 {@link #STALE_AFTER} 的进度行补记为失败，与工作流的
 * {@code recoverInterruptedRuns} 对齐；2 分钟阈值避免误伤同集群仍在运行的节点。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EtlRunRecovery {

    /** 心跳超过这个时长才视为“上一个进程留下的”；运行中的节点每 30 秒刷新一次。 */
    static final Duration STALE_AFTER = EtlProgressStore.STALE_AFTER;

    private static final String DETAIL = "error.etl.run.interruptedByRestart";

    private final EtlProgressRepository progressRepository;
    private final EtlTaskService taskService;
    private final EtlBatchService batchService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlExecutionGuard guard;

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        recover();
    }

    /** 启动时补扫一次，并在进程常驻期间周期补记其他节点崩溃留下的陈旧进度。 */
    @Scheduled(initialDelay = 60_000L, fixedDelay = 60_000L)
    public synchronized void recover() {
        Instant cutoff = Instant.now().minus(STALE_AFTER);
        List<EtlProgress> rows;
        try {
            rows = progressRepository.findAll();
        } catch (RuntimeException e) {
            log.warn("Could not scan stale ETL progress rows: {}", e.toString());
            return;
        }
        for (EtlProgress progress : rows) {
            if (progress.getHeartbeatAt() != null && progress.getHeartbeatAt().isAfter(cutoff)) {
                continue;   // 可能是同集群另一个节点在跑
            }
            try {
                recoverOne(progress, rows, cutoff);
            } catch (RuntimeException e) {
                log.warn("Could not recover interrupted ETL progress {}: {}",
                        progress.getProgressKey(), e.toString());
            }
        }
    }

    private void recoverOne(EtlProgress progress, List<EtlProgress> rows, Instant cutoff) {
        EtlRunTrigger trigger = parseTrigger(progress.getTriggerType());
        String key = progress.getProgressKey() == null ? "" : progress.getProgressKey();
        if (key.isBlank()) {
            return;
        }
        if (guard != null && guard.isLeasedOrUnknown(key)) {
            // A live lease wins over a stale heartbeat: the metadata might have been briefly
            // unavailable while the run continued.
            log.debug("Keeping stale-heartbeat ETL progress {} because its execution lease is live",
                    key);
            return;
        }
        // Claim the stale row atomically (refresh its heartbeat) instead of deleting it
        // first: a metadata-store failure while recording would otherwise drop the only
        // evidence of the crash. A row replaced by a new run has a new token or fresh
        // heartbeat, so the claim loses that race and returns 0.
        String runToken = progress.getRunToken();
        boolean hasToken = runToken != null && !runToken.isBlank();
        Instant claimedAt = Instant.now();
        int claimed = hasToken
                ? progressRepository.claimStaleWithToken(key, runToken, cutoff, claimedAt)
                : progressRepository.claimStaleWithoutToken(key, cutoff, claimedAt);
        if (claimed == 0) {
            return;
        }
        boolean batchAggregate = key.startsWith("batch:") && progress.getBatchId() != null;
        boolean recorded = true;
        if (batchAggregate) {
            // The killed process assigned a run id to its member progress rows but never
            // wrote the EtlBatchRun row (that happens at the end). Reuse that id for the
            // recovered run so the members' history links to it instead of a phantom.
            recorded = batchService.recordCrash(progress.getBatchId(), DETAIL, trigger,
                    interruptedRunId(progress.getBatchId(), rows, cutoff));
        } else if (progress.getTaskId() != null) {
            // 批次成员的进度行也走这里：成员自己的历史同样需要一条失败记录。
            recorded = taskService.recordFailure(progress.getTaskId(), DETAIL, trigger,
                    progress.getBatchRunId());
        }
        if (!recorded) {
            // Keep the row: its refreshed heartbeat makes it stale again after STALE_AFTER,
            // so the next sweep retries instead of losing the crashed run silently.
            log.warn("Could not record interrupted ETL {} ({}) as FAILED; keeping progress"
                    + " row for retry", batchAggregate ? "batch " + progress.getBatchId()
                    : "progress " + key, key);
            return;
        }
        if (hasToken) {
            progressRepository.deleteByKeyAndToken(key, runToken);
        } else {
            progressRepository.deleteById(key);
        }
        log.warn("Recovered interrupted ETL {} ({}) as FAILED",
                batchAggregate ? "batch " + progress.getBatchId() : "task " + progress.getTaskId(),
                key);
    }

    /**
     * The run id the interrupted batch had assigned to its member progress rows, if any.
     *
     * <p>Only STALE rows count: on a multi-instance deployment another node may already have
     * started a new run of the same batch, and adopting that run's id would collide with the
     * live run while this node's member records keep pointing at the crashed one. The rows
     * are the ones {@link #recover()} already loaded — no second table scan.
     */
    private static String interruptedRunId(Long batchId, List<EtlProgress> rows,
                                           Instant cutoff) {
        for (EtlProgress other : rows) {
            if (!batchId.equals(other.getBatchId()) || other.getBatchRunId() == null
                    || other.getBatchRunId().isBlank()) {
                continue;
            }
            if (other.getHeartbeatAt() == null || !other.getHeartbeatAt().isAfter(cutoff)) {
                return other.getBatchRunId();
            }
        }
        return null;
    }

    private static EtlRunTrigger parseTrigger(String value) {
        if (value == null || value.isBlank()) {
            return EtlRunTrigger.MANUAL;
        }
        try {
            return EtlRunTrigger.valueOf(value);
        } catch (IllegalArgumentException e) {
            return EtlRunTrigger.MANUAL;
        }
    }
}
