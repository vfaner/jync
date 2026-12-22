package com.qqmu.jync.service.sync;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.repository.FanoutProgressRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;
import com.qqmu.jync.service.monitor.CursorStrategy;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.DigestUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * Writes sync bookkeeping — cursors and audit entries — to the tool's own store.
 *
 * <p>A separate bean rather than methods on {@link SyncEngine} because Spring's
 * {@code @Transactional} is proxy-based: a self-invocation inside SyncEngine would bypass the
 * proxy and silently run without a transaction. Crossing a bean boundary is what makes the
 * {@code REQUIRES_NEW} semantics real, which matters because these writes must survive
 * independently of whatever else the cycle is doing.
 */
@Service
@Slf4j
public class SyncStateWriter {

    /** Optional: lets the CDC DDL auto-executor run after this task's transaction commits. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private ApplicationEventPublisher events;

    private final SyncProgressRepository progressRepository;
    private final ChangeLogRepository changeLogRepository;
    private final MetadataSnapshotService snapshotService;
    private final ChunkCheckpointRepository checkpointRepository;
    /** Throttles the live project-list timestamp during a long multi-table initial load. */
    private final java.util.concurrent.ConcurrentHashMap<Long, Long> lastTaskSyncMarkAt =
            new java.util.concurrent.ConcurrentHashMap<>();
    private static final long TASK_SYNC_MARK_MIN_INTERVAL_MS = 1_000L;

    /** Optional: keeps the project-list "last sync" live as tables land rows. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SyncTaskStore taskStore;

    /** Optional: per-target fan-out progress rows are cleaned when a table is removed. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private FanoutProgressRepository fanoutProgress;

    public SyncStateWriter(SyncProgressRepository progressRepository,
                           ChangeLogRepository changeLogRepository,
                           MetadataSnapshotService snapshotService,
                           ChunkCheckpointRepository checkpointRepository) {
        this.progressRepository = progressRepository;
        this.changeLogRepository = changeLogRepository;
        this.snapshotService = snapshotService;
        this.checkpointRepository = checkpointRepository;
    }

    /**
     * Advances a table's cursor after its rows have been committed to the target.
     *
     * <p>Called only on success. When the data write failed, the cursor is deliberately left
     * where it was so the same window is re-read next cycle; combined with idempotent upserts
     * that yields no lost and no duplicated rows.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void advanceCursor(SyncProgress progress, DataSyncService.TableSyncResult result,
                              CursorStrategy strategy) {
        if (applyCursor(progress, result, strategy)) {
            progressRepository.save(progress);
        }
    }

    /** One queued advance: re-applied against a fresh row if the batch hits a version clash. */
    private record PendingAdvance(SyncProgress progress,
                                  DataSyncService.TableSyncResult result,
                                  CursorStrategy strategy,
                                  Long expectedVersion) {
    }

    /**
     * Advances batched per cycle on the calling thread: every changed table used to buy its
     * own REQUIRES_NEW commit (one fsync each) on every poll. The rows commit together at
     * the end of the data phase; a crash before the flush simply replays those windows,
     * which is the same at-least-once contract a crash between two per-row commits gave.
     */
    private final ThreadLocal<java.util.List<PendingAdvance>> pendingAdvances =
            ThreadLocal.withInitial(java.util.ArrayList::new);

    /** Queues the advance for the cycle's batch; no-op when nothing changed (idle tables). */
    public void queueAdvance(SyncProgress progress, DataSyncService.TableSyncResult result,
                             CursorStrategy strategy) {
        Long expectedVersion = progress.getOptVersion();
        if (applyCursor(progress, result, strategy)) {
            pendingAdvances.get().add(new PendingAdvance(progress, result, strategy,
                    expectedVersion));
        }
    }

    /** Drops anything a failed earlier cycle left on this thread. */
    public void beginCycle() {
        pendingAdvances.get().clear();
    }

    /** Drops queued advances of a table/cycle that failed before its flush. */
    public void discardPendingAdvances() {
        pendingAdvances.get().clear();
    }

    /**
     * Commits the cycle's queued advances in one transaction. A version clash (a concurrent
     * reset/import rewrote a row) rolls the whole batch back; each row is then retried on
     * its own with a fresh read, exactly the shape the per-row path always had.
     */
    public void flushAdvances() {
        java.util.List<PendingAdvance> batch = pendingAdvances.get();
        if (batch.isEmpty()) {
            return;
        }
        java.util.List<PendingAdvance> drained = new java.util.ArrayList<>(batch);
        batch.clear();
        try {
            progressRepository.saveAll(drained.stream()
                    .map(PendingAdvance::progress).toList());
            for (PendingAdvance advance : drained) {
                FullLoadActivity.removeLive(advance.progress().getProjectId(),
                        advance.progress().getObjectName());
            }
            markProjectLanded(drained);
        } catch (org.springframework.dao.OptimisticLockingFailureException e) {
            log.warn("Batched progress save clashed with a concurrent write ({}); retrying"
                    + " {} row(s) individually", e.getMessage(), drained.size());
            boolean landed = false;
            for (PendingAdvance advance : drained) {
                try {
                    SyncProgress fresh = progressRepository
                            .findById(advance.progress().getId()).orElse(null);
                    Long expected = advance.expectedVersion();
                    if (fresh != null && expected != null && fresh.getOptVersion() != null
                            && !expected.equals(fresh.getOptVersion())) {
                        // A concurrent reset/import/clearCursor rewrote this row while the
                        // cycle ran; its newer cursor state owns the row. Applying our stale
                        // advance would skip the reload that reset requested.
                        log.info("Progress row {} changed concurrently (version {} -> {});"
                                + " dropping the stale cursor advance",
                                advance.progress().getObjectName(), expected,
                                fresh.getOptVersion());
                        FullLoadActivity.removeLive(advance.progress().getProjectId(),
                                advance.progress().getObjectName());
                        continue;
                    }
                    if (fresh != null && applyCursor(fresh, advance.result(), advance.strategy())) {
                        progressRepository.save(fresh);
                    }
                    landed |= initialLoadLanded(advance.result());
                    FullLoadActivity.removeLive(advance.progress().getProjectId(),
                            advance.progress().getObjectName());
                } catch (org.springframework.dao.OptimisticLockingFailureException again) {
                    // Second clash on the same row: the next cycle re-reads it and heals.
                    log.warn("Progress row {} still clashing; next cycle will retry",
                            advance.progress().getObjectName());
                }
            }
            if (landed) {
                markTaskLastSync(drained.get(0).progress().getProjectId());
            }
        }
    }

    private void markProjectLanded(java.util.List<PendingAdvance> advances) {
        for (PendingAdvance advance : advances) {
            if (initialLoadLanded(advance.result())) {
                markTaskLastSync(advance.progress().getProjectId());
                return;
            }
        }
    }

    /**
     * A finished initial full load stamps the project's 上次同步 as soon as its rows commit,
     * rather than waiting for the rest of a long sequential cycle or CDC baseline. Incremental
     * cycles are stamped once by {@code SyncTaskStore.recordOutcome} / the CDC window logger.
     */
    private static boolean initialLoadLanded(DataSyncService.TableSyncResult result) {
        return result != null && result.isInitialLoad()
                && (result.getRowsCopied() > 0 || result.getRowsChanged() > 0
                        || result.getRowsDeleted() > 0);
    }

    private void markTaskLastSync(Long projectId) {
        if (taskStore == null || projectId == null) {
            return;
        }
        long now = System.currentTimeMillis();
        Long previous = lastTaskSyncMarkAt.get(projectId);
        if (previous != null && now - previous < TASK_SYNC_MARK_MIN_INTERVAL_MS) {
            return;
        }
        lastTaskSyncMarkAt.put(projectId, now);
        try {
            // The same stamp the end-of-cycle outcome and CDC window logger use: once a table
            // has committed rows, the project list must not keep saying "never" while the rest
            // of a long cycle or baseline is still running.
            taskStore.markCdcDataApplied(projectId);
        } catch (RuntimeException e) {
            log.warn("Could not advance last-sync for project {} after a table commit: {}",
                    projectId, e.getMessage());
        }
    }

    boolean applyCursor(SyncProgress progress, DataSyncService.TableSyncResult result,
                        CursorStrategy strategy) {
        boolean changed = false;
        if (result.getNewCursorValue() != null
                && !result.getNewCursorValue().equals(progress.getLastSyncValue())) {
            progress.setLastSyncValue(result.getNewCursorValue());
            changed = true;
        }
        if (!Objects.equals(progress.getCursorColumn(), strategy.getColumn())) {
            progress.setCursorColumn(strategy.getColumn());
            changed = true;
        }
        if (!Objects.equals(progress.getCursorStrategy(), strategy.getKind().name())) {
            progress.setCursorStrategy(strategy.getKind().name());
            changed = true;
        }
        // Only full-load cycles decide this; incremental cycles leave the recorded value alone.
        // The reason converges too: an install upgraded from 2.7.1 already has
        // resumableLoad=false with a null reason, and gating only on the boolean would keep
        // the generic "streamed" hint forever. Writing when either differs lets one full-load
        // run replace it with the precise KEYLESS / SMALL_TABLE / STREAMED wording.
        if (result.getResumableLoad() != null
                && (!result.getResumableLoad().equals(progress.getResumableLoad())
                        || !Objects.equals(progress.getResumeUnsupportedReason(),
                                result.getResumeUnsupportedReason()))) {
            progress.setResumableLoad(result.getResumableLoad());
            progress.setResumeUnsupportedReason(result.getResumeUnsupportedReason());
            changed = true;
        }
        if (!Boolean.TRUE.equals(progress.getInitialLoadDone())) {
            progress.setInitialLoadDone(true);
            changed = true;
        }
        if (result.isInitialLoad() && strategy.isIncremental()
                && result.getNewCursorValue() == null
                && progress.getLastSyncValue() != null) {
            // The full load produced no cursor, so no stored value is usable any more — not
            // even the unparseable fingerprint that triggered this reload. Leaving it would
            // hide the "loaded without a cursor" state and re-run the full load every poll.
            progress.setLastSyncValue(null);
            changed = true;
        }
        if (result.isInitialLoad()
                && !Objects.equals(progress.getFullLoadTotalRows(),
                        result.getFullLoadTotalRows())) {
            progress.setFullLoadTotalRows(result.getFullLoadTotalRows());
            changed = true;
        }
        if (result.isInitialLoad()) {
            progress.setFullLoadCompletedAt(Instant.now());
            changed = true;
        }
        if (result.isInitialLoad()) {
            // Record whether this full load produced a cursor. A null one is not "never
            // loaded": it means the cursor column (or the table) had no usable value, and
            // re-running the load every poll is what this flag prevents. Only full-load
            // cycles decide it, so an incremental cycle cannot clear it by accident.
            boolean noCursor = progress.getLastSyncValue() == null;
            if (!Objects.equals(progress.getFullLoadWithoutCursor(), noCursor)) {
                progress.setFullLoadWithoutCursor(noCursor);
                changed = true;
            }
        }
        // This method runs on every successful cycle, idle ones included — carrying the cursor
        // forward is exactly what stops an idle table re-reading the same window, so the
        // timestamp cannot ride along with it. Same rule as the project's 上次同步: it marks the
        // last cycle that delivered a change (deletes included; getRowsChanged() omits them).
        if (result.getRowsChanged() > 0 || result.getRowsDeleted() > 0
                || (result.isInitialLoad() && result.getRowsCopied() > 0)) {
            progress.setLastSyncTime(Instant.now());
            changed = true;
        }
        // A full load reports the rows it actually handed to the target, including a prefix
        // copied by an interrupted earlier attempt. That is the work the user watched, and it
        // stays non-zero even when every upsert found identical values (a reload over an
        // already-populated target). Recurring cycles keep counting changed rows instead: a
        // full-compare table is re-read every poll, and summing its scan size every few
        // seconds would inflate the total by the table's row count forever.
        long addedRows = result.isInitialLoad()
                ? result.getRowsCopied() : result.getRowsChanged();
        if (addedRows > 0) {
            progress.setRowsSyncedTotal((progress.getRowsSyncedTotal() == null ? 0L
                    : progress.getRowsSyncedTotal()) + addedRows);
            changed = true;
        }
        // An idle cycle rewrites an identical row otherwise: one UPDATE per table per poll
        // interval, forever, against what is usually the customer's shared production server.
        return changed;
    }

    /**
     * Clears a table's cursor so the next cycle re-reads it from the beginning.
     *
     * <p>{@code initialLoadDone} is deliberately left set. A null cursor is already enough to
     * make {@link DataSyncService#syncTable} take the full-load path, and clearing the flag as
     * well would additionally re-arm {@code truncateBeforeInitialLoad} — emptying the target
     * before refilling it, which for a repair would throw away exactly the rows the reload is
     * meant to protect.
     *
     * <p>Returns the progress instance to continue with; see the save comment for why the
     * caller's own reference is stale once this method commits.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public SyncProgress clearCursor(SyncProgress progress) {
        // Chunk checkpoints are resume points of the load this reset is meant to replace.
        // Worse, they carry the old cursor column's watermark: a reset triggered by a cursor
        // column change would otherwise resume the PK ranges (fine) and then write the OLD
        // column's watermark back as the new cursor, silently skipping every row below it.
        // A null cursor is the reload signal; deleting the checkpoints makes the reload start
        // from the first chunk instead of resuming a partial load against a stale watermark.
        checkpointRepository.deleteByProjectIdAndTableName(
                progress.getProjectId(), progress.getObjectName());
        progress.setLastSyncValue(null);
        // The null cursor is this method's reload signal; without clearing the marker the
        // "full load produced no cursor" skip would swallow the requested reload.
        progress.setFullLoadWithoutCursor(false);
        // Return the saved row and require callers to continue with it. save() merges this
        // detached instance into a managed copy whose version is bumped at commit, so a caller
        // that kept its old reference would fail the optimistic lock on its next write — which
        // is exactly what happened when a cycle advanced the cursor after an audit repair.
        return progressRepository.save(progress);
    }

    /**
     * Puts a table's progress back to "never loaded" so the next pass rebuilds it from scratch.
     *
     * <p>Used when Jync itself had to recreate a target table the target had lost. Clearing
     * only the cursor is not enough:
     * <ul>
     *   <li>chunk checkpoints left by an interrupted earlier load are resume points for a
     *       target that no longer exists — the "full" reload would skip every range they mark
     *       as copied, into a table holding none of those rows;</li>
     *   <li>{@code initialLoadDone} gates the one-time load of a table with no incremental
     *       strategy, so leaving it set skips such a table forever, and it also arms the steps
     *       that only run for a first load (deferred indexes, identity reseeding).</li>
     * </ul>
     *
     * <p>Unlike {@link #clearCursor(SyncProgress)} this re-arms {@code truncateBeforeInitialLoad}.
     * That is safe here and only here: the caller invokes it right after building an empty
     * target table, so there are no rows a truncate could destroy.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public SyncProgress forceReload(SyncProgress progress) {
        checkpointRepository.deleteByProjectIdAndTableName(
                progress.getProjectId(), progress.getObjectName());
        FullLoadActivity.removeLive(progress.getProjectId(), progress.getObjectName());
        progress.setLastSyncValue(null);
        progress.setInitialLoadDone(false);
        progress.setFullLoadWithoutCursor(false);
        progress.setFullLoadTotalRows(null);
        progress.setFullLoadCompletedAt(null);
        // The target table no longer holds the rows this counter described; a rebuilt table
        // starts its cumulative sync count from zero rather than inheriting the deleted one.
        progress.setRowsSyncedTotal(0L);
        progress.setLastSyncTime(null);
        return progressRepository.save(progress);
    }

    /**
     * Clears every cursor of a project (v1.5.0 C2 strategy switch): on POLLING → CDC the
     * polling cursors are meaningless to the stream, and on CDC → POLLING each table must
     * re-resolve its cursor from scratch rather than resume a pre-CDC window. Rows keep
     * {@code initialLoadDone}, per the single-row variant above.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void clearCursor(Long projectId) {
        for (SyncProgress progress : progressRepository.findByProjectId(projectId)) {
            clearCursor(progress);
        }
    }

    /**
     * Clears one table's cursor so the next cycle reloads that table from scratch.
     *
     * <p>Used when the table's explicit cursor column changes: the stored watermark was
     * produced by the old column, and a window built from it against a different column
     * compares two unrelated value domains — rows whose value in the new column sits below
     * the old watermark would never be delivered. Other tables keep their cursors.
     *
     * <p>{@code initialLoadDone} stays set for the same reason as
     * {@link #clearCursor(SyncProgress)}: a null cursor already routes the table through the
     * full-load path, and clearing the flag would additionally re-arm
     * {@code truncateBeforeInitialLoad}. A table with no progress row yet is a no-op.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void clearCursor(Long projectId, String tableName) {
        progressRepository
                .findByProjectIdAndObjectTypeAndObjectName(projectId, ObjectType.TABLE, tableName)
                // Self-invocation is deliberate: this method's REQUIRES_NEW transaction
                // already holds, and routing through the single-row variant keeps the clear
                // in one place.
                .ifPresent(this::clearCursor);
    }

    /**
     * Every TABLE progress row of one project in a single query, keyed by the stored object
     * name. The polling cycle reads one row per table per cycle; at 100 tables and a 2 s
     * interval that was 50 indexed SELECTs a second against the metadata store for state that
     * a single batch read serves. First-sight tables fall back to {@link
     * #loadOrCreateProgress}.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public java.util.Map<String, SyncProgress> loadProgressByTable(Long projectId) {
        java.util.Map<String, SyncProgress> byTable = new java.util.HashMap<>();
        for (SyncProgress row : progressRepository.findByProjectId(projectId)) {
            if (row.getObjectType() == ObjectType.TABLE && row.getObjectName() != null) {
                byTable.putIfAbsent(row.getObjectName(), row);
            }
        }
        return byTable;
    }

    /** Loads a table's progress row, creating a fresh one on first sight. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public SyncProgress loadOrCreateProgress(Long projectId, String tableName) {
        return progressRepository
                .findByProjectIdAndObjectTypeAndObjectName(projectId, ObjectType.TABLE, tableName)
                .orElseGet(() -> {
                    SyncProgress p = new SyncProgress();
                    p.setProjectId(projectId);
                    p.setObjectType(ObjectType.TABLE);
                    p.setObjectName(tableName);
                    p.setInitialLoadDone(false);
                    p.setRowsSyncedTotal(0L);
                    return progressRepository.save(p);
                });
    }

    /** Appends one audit entry in its own transaction, so failures stay on the record. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordLog(Long projectId, ObjectType objectType, String objectName,
                          ChangeType changeType, String details, boolean success,
                          long durationMs) {
        recordLog(projectId, objectType, objectName, changeType, details, success, durationMs,
                null);
    }

    /**
     * Appends one audit entry carrying a row count.
     *
     * <p>{@code affectedRows} is left null for entries where a row count is meaningless — a DDL
     * change, a failure, a project-level start or finish marker — so the log can render a dash
     * there rather than a misleading zero.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordLog(Long projectId, ObjectType objectType, String objectName,
                          ChangeType changeType, String details, boolean success,
                          long durationMs, Integer affectedRows) {
        if (!success && isDuplicateFailure(
                errorKey(projectId, objectType, objectName, changeType, details),
                System.currentTimeMillis())) {
            // The first occurrence carries the information; identical repeats one poll interval
            // apart would file tens of thousands of rows a day and bury everything else.
            log.debug("Suppressed a repeated failure log for {} {}: {}",
                    objectType, objectName, details);
            return;
        }
        ChangeLog entry = ChangeLog.of(projectId, objectType, objectName, changeType, details);
        entry.setSuccess(success);
        entry.setDurationMs(durationMs);
        entry.setAffectedRows(affectedRows);
        // Long driver messages would otherwise blow past the column; keep the head, which is
        // where the useful part lives.
        if (details != null && details.length() > 4000) {
            entry.setDetails(details.substring(0, 4000) + "... (truncated)");
        }
        changeLogRepository.save(entry);
    }

    /** One change-log row in a batch; same fields as {@link #recordLog}. */
    public record LogRow(ObjectType objectType, String objectName, ChangeType changeType,
                         String details, boolean success, long durationMs,
                         Integer affectedRows) {
    }

    /**
     * Appends a batch of change-log entries in ONE transaction. The CDC window logger used
     * to call {@link #recordLog} per changed table, each REQUIRES_NEW: a 200-table stream
     * paid 200 metadata-store commits per window.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordLogBatch(Long projectId, List<LogRow> rows) {
        if (rows == null || rows.isEmpty()) {
            return;
        }
        List<ChangeLog> entries = new java.util.ArrayList<>(rows.size());
        for (LogRow row : rows) {
            ChangeLog entry = ChangeLog.of(projectId, row.objectType(), row.objectName(),
                    row.changeType(), row.details());
            entry.setSuccess(row.success());
            entry.setDurationMs(row.durationMs());
            entry.setAffectedRows(row.affectedRows());
            String details = row.details();
            if (details != null && details.length() > 4000) {
                entry.setDetails(details.substring(0, 4000) + "... (truncated)");
            }
            entries.add(entry);
        }
        changeLogRepository.saveAll(entries);
    }

    /** Marks a change-log detail as a full DDL statement the CDC stream skipped. */
    public static final String SKIPPED_DDL_PREFIX = "CDC_SKIPPED_DDL:";

    /**
     * Files a skipped CDC DDL together with its <em>complete</em> statement.
     *
     * <p>Deliberately bypasses {@link #recordLog}: an ALTER can carry several ADD COLUMN
     * clauses and its 4000-char cap would drop the last ones — exactly the columns an
     * operator needs in order to align the target by hand. {@code details} is a LOB, so the
     * whole statement fits. The independent transaction keeps the entry even when the
     * surrounding CDC transaction is rolled back.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordSkippedDdl(Long projectId, String objectName, String sql) {
        recordSkippedDdl(projectId, objectName, sql, null, null);
    }

    /**
     * Files a skipped CDC DDL together with its <em>complete</em> statement and the binlog
     * position it was seen at — the start of the window in which the new column's values
     * are not replicated.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordSkippedDdl(Long projectId, String objectName, String sql,
                                  String ddlFile, Long ddlPos) {
        // A DROP is replayed by hand and often meets a target where the table never
        // existed (or was already removed): store it idempotently so the suggested
        // command can be run as-is. Dialects without IF EXISTS strip it at execution.
        String statement = com.qqmu.jync.util.DdlIfExists.add(sql == null ? "" : sql);
        String details = SKIPPED_DDL_PREFIX + statement;
        // The statement is matched by hash: `details` is large text, and stores created
        // before 2.6 held it as a PostgreSQL `oid`, where `=` compared large-object
        // identities (a fresh one on every bind) and `like` did not exist at all.
        String detailsHash = DigestUtil.sha256Hex(details);
        // The binlog position plus the statement identify the *event*. The same statement
        // may legitimately occur again later — a column is dropped and added again at a new
        // position — and that is a new task, while the same event delivered twice after a
        // reconnect is not. The status is not consulted: the position only advances on
        // commit, so a restart before that re-reads events whose task was already dismissed
        // or executed, and those must not be raised again.
        boolean alreadyFiled = ddlPos != null && ddlFile != null
                ? changeLogRepository.countDdlTasksAt(projectId, ddlFile, ddlPos, detailsHash) > 0
                : changeLogRepository.countOpenDdlTasksByHash(projectId, detailsHash) > 0;
        if (alreadyFiled) {
            log.debug("The skipped DDL of project {} at {}:{} was already filed",
                    projectId, ddlFile, ddlPos);
            return;
        }
        ChangeLog entry = ChangeLog.of(projectId, ObjectType.PROJECT, objectName,
                ChangeType.ERROR, details);
        entry.setDetailsHash(detailsHash);
        // A skipped DDL leaves the target unable to accept the next row: it is a real
        // error, so the list must show it in red and include it under "only failures".
        entry.setSuccess(false);
        // Open a task: the target must be aligned and the gap replayed before this row is
        // "processed". The stored SQL is editable — source and target may use different
        // schema/table names, and the binlog QUERY text can carry a mojibake COMMENT.
        entry.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        entry.setDdlExecuted(false);
        entry.setReplayDone(false);
        entry.setTargetDdlSql(statement);
        entry.setGapStartFile(ddlFile);
        entry.setGapStartPos(ddlPos);
        ChangeLog saved = changeLogRepository.save(entry);
        if (events != null && saved.getId() != null) {
            events.publishEvent(new SkippedDdlEvent(projectId, saved.getId(), statement));
        }
    }

    /**
     * Whether the project still has an open DDL task, and whether that task is this very
     * statement.
     *
     * <p>The consumer re-reads a DDL it has already seen whenever it restarts before the
     * position moved past it, and a task row for that statement is already open — a second
     * one would only repeat it. An open task also means the target may still be missing a
     * column, so the column projection must stay on for the next run as well.
     */
    public boolean hasOpenDdlTask(Long projectId) {
        return changeLogRepository.countOpenDdlTasks(projectId) > 0;
    }

    /**
     * Files a CDC flush failure together with the complete DDL that caused it, if any.
     *
     * <p>Like {@link #recordSkippedDdl} this bypasses the 4000-char cap of
     * {@link #recordLog}: the appended statement must not be cut in half. The key is hashed
     * so a long statement does not sit in the in-memory dedupe map.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordCdcFailureLog(Long projectId, String objectName, String details) {
        String key = "cdc:" + projectId + "\u0001" + details.hashCode()
                + "\u0001" + details.length();
        if (isDuplicateFailure(key, System.currentTimeMillis())) {
            return;
        }
        ChangeLog entry = ChangeLog.of(projectId, ObjectType.PROJECT, objectName,
                ChangeType.ERROR, details);
        entry.setSuccess(false);
        changeLogRepository.save(entry);
    }

    /**
     * How long an identical failure is kept from being written again. Long enough that a
     * two-second poll cannot flood the log, short enough that a failure still in progress keeps
     * reminding the reader it has not gone away.
     */
    static final long ERROR_DEDUP_WINDOW_MS = 60_000;

    /** Capacity after which expired entries are swept; failures are few, keys must not leak. */
    private static final int ERROR_DEDUP_SWEEP_THRESHOLD = 1024;

    /** When each distinct failure was last written, keyed by {@link #errorKey}. */
    private final java.util.Map<String, Long> lastFailureAt = new java.util.concurrent.ConcurrentHashMap<>();

    /** Identity of a failure for de-duplication: the same message on the same object. */
    static String errorKey(Long projectId, ObjectType objectType, String objectName,
                           ChangeType changeType, String details) {
        return projectId + "\u0001" + objectType + "\u0001" + objectName + "\u0001" + changeType
                + "\u0001" + details;
    }

    /**
     * Records {@code now} for the key and answers whether this occurrence should be skipped.
     * Concurrent calls for the same key cannot both win: the first one to store the new time
     * is the only one told to write.
     */
    boolean isDuplicateFailure(String key, long now) {
        boolean[] duplicate = {false};
        lastFailureAt.compute(key, (k, last) -> {
            if (last != null && now - last < ERROR_DEDUP_WINDOW_MS) {
                duplicate[0] = true;
                return last;
            }
            return now;
        });
        if (lastFailureAt.size() > ERROR_DEDUP_SWEEP_THRESHOLD) {
            lastFailureAt.values().removeIf(last -> now - last >= ERROR_DEDUP_WINDOW_MS);
        }
        return duplicate[0];
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void saveSnapshot(Long projectId, ObjectType type, String name, Object definition) {
        snapshotService.save(projectId, type, name, definition);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void deleteSnapshot(Long projectId, ObjectType type, String name) {
        snapshotService.delete(projectId, type, name);
    }

    /**
     * Advances the last-applied timestamp and cumulative row count of every table in one
     * CDC change window, in one transaction. The window logger already has the per-table
     * counts; issuing one REQUIRES_NEW transaction per table made a busy stream pay a
     * metadata commit per table per flush.
     *
     * <p>Progress rows are the ones the baseline created; an external baseline cleared them
     * and deliberately keeps the table's state in the position marker instead.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordCdcTableProgressBatch(Long projectId, Map<String, Long> rowsByTable,
                                            Instant at) {
        if (rowsByTable == null || rowsByTable.isEmpty()) {
            return;
        }
        Collection<String> names = rowsByTable.keySet();
        java.util.List<String> foldedNames = new java.util.ArrayList<>(names.size());
        for (String name : names) {
            if (name != null) {
                foldedNames.add(name.toLowerCase(java.util.Locale.ROOT));
            }
        }
        List<SyncProgress> rows = progressRepository.findCdcProgressRows(projectId,
                ObjectType.TABLE, foldedNames);
        for (SyncProgress progress : rows) {
            Long add = rowsByTable.get(progress.getObjectName());
            if (add == null) {
                // Case-sensitive miss; the CDC table spelling and the baseline row normally
                // agree, but do not let an odd case skip the update.
                for (Map.Entry<String, Long> entry : rowsByTable.entrySet()) {
                    if (entry.getKey().equalsIgnoreCase(progress.getObjectName())) {
                        add = entry.getValue();
                        break;
                    }
                }
            }
            if (add == null || add <= 0) {
                continue;
            }
            long total = progress.getRowsSyncedTotal() == null
                    ? 0L : progress.getRowsSyncedTotal();
            progress.setRowsSyncedTotal(total + add);
            progress.setLastSyncTime(at);
        }
        progressRepository.saveAll(rows);
    }

    /**
     * Records the statistics-only estimate when a full load starts, so the progress percentage
     * is available while the load is still running. The later {@code advanceCursor} keeps the
     * same value as part of its final write.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public SyncProgress recordFullLoadEstimate(SyncProgress progress, Long estimate) {
        progress.setFullLoadTotalRows(estimate);
        return progressRepository.save(progress);
    }

    /**
     * Drops one table's accumulated state when it leaves the project selection or is dropped
     * at the source: progress (including the cumulative row count), chunk resume points and
     * fan-out projection progress. Live status hints are cleared too. Joins an enclosing
     * configuration transaction when one exists.
     */
    @Transactional
    public void discardTableState(Long projectId, String tableName) {
        if (projectId == null || tableName == null || tableName.isBlank()) {
            return;
        }
        progressRepository.deleteByProjectIdAndObjectTypeAndObjectNameIgnoreCase(
                projectId, ObjectType.TABLE, tableName);
        checkpointRepository.deleteByProjectIdAndTableNameIgnoreCase(projectId, tableName);
        if (fanoutProgress != null) {
            fanoutProgress.deleteByProjectIdAndObjectNameIgnoreCase(projectId, tableName);
        }
        FullLoadActivity.removeLive(projectId, tableName);
    }

    /** Drops node-local bookkeeping for a deleted/forgotten project. */
    public void evictProject(Long projectId) {
        if (projectId != null) {
            lastTaskSyncMarkAt.remove(projectId);
        }
    }

    /** Clears every cursor and snapshot for a project, forcing a full reload next run. */
    @Transactional
    public void resetProject(Long projectId) {
        progressRepository.deleteByProjectId(projectId);
        // Chunk checkpoints are resume points of the load being reset. Left behind, they let
        // the "full reload" skip the ranges they already mark as copied — into a target the
        // reset may also have truncated, or a source whose rows have since changed.
        checkpointRepository.deleteByProjectId(projectId);
        FullLoadActivity.removeProject(projectId);
        lastTaskSyncMarkAt.remove(projectId);
        snapshotService.deleteAllForProject(projectId);
        log.info("Reset sync state for project {}; the next run performs a full reload", projectId);
    }
}
