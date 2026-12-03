package com.qqmu.jync.service.etl;

import java.sql.Statement;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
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
        Handle handle = new Handle("task:" + taskId, taskId, batchId,
                UUID.randomUUID().toString());
        handles.put(handle.key(), handle);
        return handle;
    }

    public Handle registerBatch(Long batchId) {
        Handle handle = new Handle("batch:" + batchId, null, batchId,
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

    public boolean isRunning(Long taskId) {
        return handles.containsKey("task:" + taskId);
    }

    public boolean isBatchRunning(Long batchId) {
        return handles.containsKey("batch:" + batchId);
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
        for (Handle handle : handles.values()) {
            try {
                progressRepository.findById(handle.key()).ifPresent(progress -> {
                    if (progress.getCancelRequestedAt() != null
                            && Objects.equals(progress.getRunToken(), handle.runToken())) {
                        handle.cancel(progress.getCancelReason());
                    }
                });
            } catch (RuntimeException e) {
                log.debug("Cannot read shared cancellation for {}: {}",
                        handle.key(), e.toString());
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
        private final Long taskId;
        private final Long batchId;
        private final String runToken;
        private final Instant startedAt = Instant.now();
        private final AtomicBoolean canceled = new AtomicBoolean();
        private final AtomicReference<String> cancelReason = new AtomicReference<>("error.etl.cancelled");
        private final AtomicReference<Statement> statement = new AtomicReference<>();
        private final AtomicReference<EtlSourceCursor> cursor = new AtomicReference<>();

        private Handle(String key, Long taskId, Long batchId, String runToken) {
            this.key = key;
            this.taskId = taskId;
            this.batchId = batchId;
            this.runToken = runToken;
        }

        public String key() {
            return key;
        }

        public Long taskId() {
            return taskId;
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

        private boolean cancel(String reason) {
            cancelReason.set(reason == null || reason.isBlank()
                    ? "error.etl.cancelled" : reason);
            if (!canceled.compareAndSet(false, true)) {
                return false;
            }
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
