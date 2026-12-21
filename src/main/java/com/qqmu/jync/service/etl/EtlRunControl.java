package com.qqmu.jync.service.etl;

import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.repository.EtlProgressRepository;

/**
 * Cooperative cancellation for running ETL work.
 *
 * <p>A task thread checks the handle between rows and commits, and the cancel request also
 * calls {@link Statement#cancel()} on the registered source statement. That covers a driver
 * blocked in {@code next()} on the common JDBC sources; the cooperative flag is the fallback
 * for a driver that ignores cancellation.
 */
@Component
public class EtlRunControl {

    private static final Logger log = LoggerFactory.getLogger(EtlRunControl.class);

    private final Map<String, Handle> handles = new ConcurrentHashMap<>();
    private final EtlProgressRepository progressRepository;
    private final long timeoutSeconds;

    /** Test/hand-built constructor: no shared cancellation feedback loop. */
    public EtlRunControl(long timeoutSeconds) {
        this(null, timeoutSeconds);
    }

    @Autowired
    public EtlRunControl(EtlProgressRepository progressRepository,
                         @Value("${sync.etl.run-timeout-seconds:0}") long timeoutSeconds) {
        this.progressRepository = progressRepository;
        this.timeoutSeconds = Math.max(0L, timeoutSeconds);
    }

    public Handle registerTask(Long taskId, Long batchId) {
        Handle handle = new Handle("task:" + taskId, batchId,
                UUID.randomUUID().toString());
        handles.put(handle.key(), handle);
        return handle;
    }

    public Handle registerBatch(Long batchId) {
        Handle handle = new Handle("batch:" + batchId, batchId,
                UUID.randomUUID().toString());
        handles.put(handle.key(), handle);
        return handle;
    }

    /** Returns true when a live handle accepted the request. */
    public boolean cancelTask(Long taskId) {
        Handle handle = handles.get("task:" + taskId);
        if (handle == null) {
            return false;
        }
        handle.cancel();
        return true;
    }

    /** Cancels the batch and every member currently registered under it. */
    public boolean cancelBatch(Long batchId) {
        boolean found = false;
        for (Handle handle : handles.values()) {
            if (batchId.equals(handle.batchId())) {
                handle.cancel();
                found = true;
            }
        }
        return found;
    }

    void release(Handle handle) {
        handles.remove(handle.key(), handle);
    }

    /** Reads cancel requests written by another node; token matching ignores stale requests. */
    @Scheduled(fixedDelay = 2_000L)
    public void observeSharedCancellations() {
        if (progressRepository == null || handles.isEmpty()) {
            return;
        }
        Set<String> keySet = new LinkedHashSet<>();
        for (Handle handle : handles.values()) {
            keySet.add(handle.key());
            // A batch member also has to observe cancel requests written on the batch row:
            // the request may have arrived after the member row was written, or before the
            // member row existed at all (only the batch row was there to carry the flag).
            if (handle.key().startsWith("task:") && handle.batchId() != null) {
                keySet.add("batch:" + handle.batchId());
            }
        }
        List<String> keys = new ArrayList<>(keySet);
        if (keys.isEmpty()) {
            return;
        }
        Map<String, EtlProgress> rows = new HashMap<>();
        try {
            for (EtlProgress progress : progressRepository.findAllById(keys)) {
                if (progress != null && progress.getProgressKey() != null) {
                    rows.put(progress.getProgressKey(), progress);
                }
            }
        } catch (RuntimeException e) {
            log.debug("Cannot read shared cancellations for {} handle(s): {}",
                    keys.size(), e.toString());
            return;
        }
        for (Handle handle : handles.values()) {
            EtlProgress progress = rows.get(handle.key());
            if (progress != null && progress.getCancelRequestedAt() != null
                    && Objects.equals(progress.getRunToken(), handle.runToken())) {
                handle.cancel(progress.getCancelReason());
                continue;
            }
            if (handle.key().startsWith("task:") && handle.batchId() != null) {
                EtlProgress batch = rows.get("batch:" + handle.batchId());
                if (batch != null && batch.getCancelRequestedAt() != null
                        && progress != null && progress.getBatchRunId() != null
                        && Objects.equals(progress.getBatchRunId(), batch.getBatchRunId())) {
                    handle.cancel(batch.getCancelReason());
                }
            }
        }
    }

    /** Keeps long pre-SQL/first-fetch runs visible even when no target batch committed. */
    @Scheduled(fixedDelay = 30_000L)
    public void heartbeatLocalRuns() {
        if (progressRepository == null || handles.isEmpty()) {
            return;
        }
        Instant now = Instant.now();
        for (Handle handle : handles.values()) {
            try {
                progressRepository.touchHeartbeat(handle.key(), now);
            } catch (RuntimeException e) {
                log.debug("Cannot heartbeat ETL progress for {}: {}", handle.key(), e.toString());
            }
        }
    }

    /** Optional wall-clock ceiling; 0 keeps the pre-existing "manual stop only" behavior. */
    @Scheduled(fixedDelay = 5_000L)
    public void cancelTimedOutRuns() {
        if (timeoutSeconds <= 0L) {
            return;
        }
        Instant cutoff = Instant.now().minusSeconds(timeoutSeconds);
        for (Handle handle : handles.values()) {
            if (handle.startedAt().isBefore(cutoff)
                    && handle.cancel("error.etl.timeout")) {
                log.warn("ETL run {} exceeded the {}s run-timeout; cancellation requested",
                        handle.key(), timeoutSeconds);
            }
        }
    }

    /** One task or batch execution's cancellation state. */
    public static final class Handle {
        private final String key;
        private final Long batchId;
        private final String runToken;
        private final Instant startedAt = Instant.now();
        private final AtomicBoolean canceled = new AtomicBoolean();
        private final AtomicReference<String> cancelReason = new AtomicReference<>("error.etl.cancelled");
        private final AtomicReference<Statement> statement = new AtomicReference<>();
        private final AtomicReference<EtlSourceCursor> cursor = new AtomicReference<>();

        private Handle(String key, Long batchId, String runToken) {
            this.key = key;
            this.batchId = batchId;
            this.runToken = runToken;
        }

        public String key() {
            return key;
        }

        public Long batchId() {
            return batchId;
        }

        public Instant startedAt() {
            return startedAt;
        }

        public String runToken() {
            return runToken;
        }

        public boolean isCancelled() {
            return canceled.get();
        }

        public String cancelReason() {
            return cancelReason.get();
        }

        public void attach(Statement activeStatement) {
            statement.set(activeStatement);
            if (canceled.get()) {
                cancelStatement(activeStatement);
            }
        }

        public void attach(EtlSourceCursor activeCursor) {
            cursor.set(activeCursor);
            if (canceled.get()) {
                cancelCursor(activeCursor);
            }
        }

        public void detach(Statement activeStatement) {
            statement.compareAndSet(activeStatement, null);
        }

        public void detach(EtlSourceCursor activeCursor) {
            cursor.compareAndSet(activeCursor, null);
        }

        private boolean cancel() {
            return cancel("error.etl.cancelled");
        }

        private synchronized boolean cancel(String reason) {
            if (canceled.get()) {
                // A later timeout/peer request must not rewrite the reason that already
                // stopped the run (for example, an operator cancel followed by a timeout).
                return false;
            }
            cancelReason.set(reason == null || reason.isBlank()
                    ? "error.etl.cancelled" : reason);
            canceled.set(true);
            cancelStatement(statement.get());
            cancelCursor(cursor.get());
            return true;
        }

        private static void cancelStatement(Statement active) {
            if (active == null) {
                return;
            }
            try {
                active.cancel();
            } catch (Exception e) {
                log.debug("ETL statement cancel failed: {}", e.toString());
            }
        }

        private static void cancelCursor(EtlSourceCursor active) {
            if (active == null) {
                return;
            }
            try {
                active.cancel();
            } catch (Exception e) {
                log.debug("ETL source cursor cancel failed: {}", e.toString());
            }
        }
    }
}
