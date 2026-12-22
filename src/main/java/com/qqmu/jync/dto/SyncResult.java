package com.qqmu.jync.dto;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.util.DurationFormat;

/** Aggregate outcome of one sync run, summarized into the task's last result. */
@Getter
@Setter
public class SyncResult {

    private boolean success = true;

    /**
     * Whether the run was aborted by the user's 「停止同步」 request rather than failing.
     *
     * <p>The abort is carried as an error entry (that is how {@code SyncEngine} folds it), so
     * {@code success} is false and everything that only looks at it — the failure ladder, the
     * manual-sync toast — would report a deliberate stop as a fault. This flag is the
     * difference: the runner records such a round as STOPPED, and the HTTP layer answers
     * 「已停止」 instead of 「有失败项」.
     */
    private boolean stopped;

    /**
     * Whether the run gave up its turn because another task's workers held the shared
     * connection pool. Nothing was attempted, so this is neither a success nor a failure:
     * the task row keeps its previous state and the next scheduled fire tries again.
     */
    private boolean deferred;

    /**
     * Whether the run aborted because its lease was lost mid-cycle (expired, or reclaimed by
     * another instance).
     *
     * <p>The task row no longer belongs to this run: whoever took the lease is writing it. So
     * this is neither a success nor a failure to record — the runner skips the outcome entirely.
     * Recording it climbed the failure ladder, and enough lease losses flipped the task to
     * ERROR, which for CDC parks the consumer until someone rebuilds the baseline by hand.
     */
    private boolean lockLost;

    private int structureChanges;

    // long, not int: a full baseline of one table can exceed 2^31 rows, and an int counter
    // wrapped negative — the task list then showed "rows +-1294967296" and hasChanges() lied.
    private long rowsInserted;

    /** Rows inserted per source table, for per-table reporting such as CDC repair logs. */
    @Getter(AccessLevel.NONE)
    private final Map<String, Long> rowsInsertedByTable = new LinkedHashMap<>();

    private long rowsUpdated;

    private long rowsDeleted;

    /**
     * Rows handed to the target by an initial full load, including rows whose upsert found
     * identical values and therefore reported zero changed rows. Used to stamp "last sync"
     * even when the target already held the same data.
     */
    private long rowsCopied;

    private int tablesProcessed;

    private long durationMs;

    private List<String> errors = new ArrayList<>();

    /** Tables that moved no rows this cycle and why; a skip is not a failure. */
    private List<SkippedTable> skippedTables = new ArrayList<>();

    /** A table skipped by the engine with the reason, surfaced in the run summary. */
    public record SkippedTable(String table, String reason) {
    }

    public void addError(String message) {
        this.success = false;
        this.errors.add(message);
    }

    /** Records how many rows were inserted for one source table. */
    public synchronized void addRowsInserted(String table, long rows) {
        if (table != null && !table.isBlank() && rows > 0) {
            rowsInsertedByTable.merge(table, rows, Long::sum);
        }
    }

    /** Rows inserted for one source table in this result (0 when none/unknown). */
    public synchronized long rowsInsertedFor(String table) {
        if (table == null) {
            return 0L;
        }
        long total = 0L;
        for (Map.Entry<String, Long> entry : rowsInsertedByTable.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(table)) {
                total += entry.getValue();
            }
        }
        return total;
    }

    public void addSkipped(String table, String reason) {
        this.skippedTables.add(new SkippedTable(table, reason));
    }

    /**
     * Folds a worker's per-table result into the cycle summary. The data phase may run
     * independent tables in parallel (opt-in); the aggregate stays single-threaded at the
     * coordinator, so counters and error lists need no concurrent collection.
     */
    public synchronized void mergeFrom(SyncResult other) {
        if (other == null) {
            return;
        }
        structureChanges += other.structureChanges;
        rowsInserted += other.rowsInserted;
        synchronized (other) {
            other.rowsInsertedByTable.forEach((table, rows) ->
                    rowsInsertedByTable.merge(table, rows, Long::sum));
        }
        rowsUpdated += other.rowsUpdated;
        rowsDeleted += other.rowsDeleted;
        rowsCopied += other.rowsCopied;
        tablesProcessed += other.tablesProcessed;
        errors.addAll(other.errors);
        skippedTables.addAll(other.skippedTables);
        success = success && other.success;
        stopped = stopped || other.stopped;
        deferred = deferred || other.deferred;
        lockLost = lockLost || other.lockLost;
    }

    public long totalRows() {
        return rowsInserted + rowsUpdated + rowsDeleted;
    }

    public boolean hasChanges() {
        return structureChanges > 0 || totalRows() > 0;
    }

    /** Whether a run delivered rows (including an initial load over an identical target). */
    public boolean hasLandedRows() {
        return hasChanges() || rowsCopied > 0;
    }

    public String summary() {
        if (stopped) {
            // A stop is not a failure: the same sentence the task row gets, so a scheduled
            // fire's log line does not read as "FAILED" for the user's own button press.
            return "Stopped before finishing";
        }
        if (deferred) {
            // Not "No changes": the data was never read, and the next fire will read it.
            return "Deferred: connection is at its concurrency limit, will retry";
        }
        if (!success) {
            // 只给一句人话:失败了几项、什么原因、哪些表。原文(full DDL)在变更日志里,
            // 这里堆原文会让弹窗和项目列表的 chip 一起变成一屏 SQL,见 ErrorDigest。
            String digest = ErrorDigest.of(errors);
            if (digest == null) {
                return "FAILED: no error detail";
            }
            return "FAILED: " + errors.size() + " error(s) — " + digest;
        }
        if (!hasChanges()) {
            return skippedTables.isEmpty() ? "No changes"
                    : "No changes, skipped " + skippedTables.size() + " table(s)";
        }
        String summary = String.format("DDL=%d, rows +%d ~%d -%d, tables=%d, %s",
                structureChanges, rowsInserted, rowsUpdated, rowsDeleted,
                tablesProcessed, DurationFormat.format(durationMs));
        if (!skippedTables.isEmpty()) {
            summary += ", skipped=" + skippedTables.size();
        }
        return summary;
    }
}
