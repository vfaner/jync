package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import lombok.extern.slf4j.Slf4j;

/**
 * One LogMiner mining session: the shared half of the pipeline — the
 * V$LOGMNR_CONTENTS cursor, RS_ID continuation merging, the batch cap, and END_LOGMNR on
 * close (v1.6.0; dialect seam added for DM in v1.9.0).
 *
 * <p>Everything a vendor does differently — how far the redo goes, which files can be mined,
 * ADD_LOGFILE/START_LOGMNR syntax, start-SCN comparison — lives in {@link MiningDialect}.
 * {@link #open} runs the sequence: session setup → high-water SCN → log discovery →
 * ADD_LOGFILE → START_LOGMNR → cursor. On Oracle that sequence is the one pinned in the
 * v1.6.0 spike on gvenzl/oracle-free:23 (archived files plus the CURRENT online members,
 * one file per thread+sequence, {@code CSCN > startScn}). On DM it is
 * {@link DmLogMinerDialect}'s: archived files only, {@code CSCN >= startScn}.
 *
 * <p><b>RS_ID continuation merge</b> (Review Focus 4): SQL_REDO that outgrows LogMiner's
 * per-row buffer is split into multiple V$LOGMNR_CONTENTS rows sharing one RS_ID; only the
 * final fragment ends with ';'. {@link #nextBatch} accumulates them until the terminator and
 * emits a single {@link Row} per logical statement. DM's RS_ID is not monotonic across
 * statements (docs/dm-logminer-spike.md §2.3.2), which is fine here: the key is only used
 * while a fragment is outstanding.
 *
 * <p>On a CDB the consumer supplies the source container id and the cursor pushes the
 * matching {@code SRC_CON_ID} predicate down (the consumer keeps its Java gate as a
 * fallback); on a non-CDB every row is in scope. Oracle 11g and every DM build have no
 * SRC_CON_ID column, so the cursor selects a constant 0 there instead.
 */
@Slf4j
public class LogMinerSession implements AutoCloseable {

    /**
     * Short retry budget for the Oracle archive-log switch window. During a log switch a
     * just-archived file can lag behind the new CURRENT group in V$ARCHIVED_LOG/V$LOG for
     * a moment; without a retry the continuity preflight sees a one-second gap and parks a
     * healthy project as PURGED. Four retries at 400 ms ride out that metadata race while
     * still failing a genuine gap in bounded time.
     */
    static final int ARCHIVE_SWITCH_MAX_RETRIES = 4;
    static final long ARCHIVE_SWITCH_RETRY_DELAY_MS = 400L;

    static final String Q_CURRENT_SCN = "SELECT CURRENT_SCN FROM V$DATABASE";
    static final String Q_CURRENT_REDO_MEMBERS =
            "SELECT F.GROUP#, F.MEMBER, L.THREAD#, L.SEQUENCE#, L.FIRST_CHANGE#"
                    + " FROM V$LOGFILE F"
                    + " JOIN V$LOG L ON L.GROUP# = F.GROUP#"
                    + " WHERE L.STATUS = 'CURRENT' ORDER BY F.GROUP#, F.MEMBER";
    static final String Q_ARCHIVED_LOGS_SINCE =
            // DELETED='NO' matters: V$ARCHIVED_LOG keeps a row after RMAN/OS removed the
            // file. ADD_LOGFILE on such a path raises ORA-01291, and the row also poisoned
            // the "oldest redo" floor with a file that can no longer be mined.
            // No DEST_ID filter: LOG_ARCHIVE_DEST_1 is not always the local copy (a
            // production database may archive locally to DEST_ID 2). Dedupe by
            // thread+sequence below, preferring DEST_ID 1 when both copies exist.
            // RESETLOGS_CHANGE# keeps the chain inside the current incarnation; without it
            // an older archive with a lower SCN looks like a gap-free predecessor after a
            // resetlogs and START_LOGMNR fails with ORA-01291.
            "SELECT NAME, THREAD#, SEQUENCE#, FIRST_CHANGE#, NEXT_CHANGE#, DEST_ID"
                    + " FROM V$ARCHIVED_LOG"
                    + " WHERE DELETED = 'NO' AND NAME IS NOT NULL"
                    + " AND NVL(STANDBY_DEST, 'NO') = 'NO' AND NVL(STATUS, 'A') = 'A'"
                    + " AND NVL(RESETLOGS_CHANGE#, 0) ="
                    + " NVL((SELECT RESETLOGS_CHANGE# FROM V$DATABASE), 0)"
                    + " AND NEXT_CHANGE# >= ? AND FIRST_CHANGE# <= ?"
                    + " ORDER BY FIRST_CHANGE#, DEST_ID";

    private static final String Q_CONTENTS_HEAD =
            // CSCN = commit SCN (populated under COMMITTED_DATA_ONLY); V$LOGMNR_CONTENTS
            // has NO "CSN" column — selecting it dies with ORA-00904 on every real DB.
            "SELECT RS_ID, CSCN, XID, OPERATION, SEG_OWNER, TABLE_NAME, SQL_REDO, TIMESTAMP, ";
    /**
     * Split at the comparison so the start-SCN operator is the dialect's choice: Oracle
     * resumes from the last delivered SCN and needs ">", DM resumes from a file boundary
     * and needs ">=".
     */
    private static final String Q_CONTENTS_FROM = " FROM V$LOGMNR_CONTENTS WHERE CSCN";
    /**
     * Engine-generated tables that can live inside a user schema (recycle bin, materialized
     * view logs, IOT overflow tables). They receive redo like ordinary tables; without this
     * predicate LogMiner would return their SQL_REDO only for the consumer to drop every row
     * and report the table as unsupported. Keep the prefix list in sync with
     * OracleMetadataReader.isSystemObject.
     */
    private static final String Q_CONTENTS_INTERNAL_TABLES_FILTER =
            " AND (TABLE_NAME IS NULL OR ("
                    + "UPPER(SUBSTR(TABLE_NAME, 1, 4)) <> 'BIN$'"
                    + " AND UPPER(SUBSTR(TABLE_NAME, 1, 5)) NOT IN ('MLOG$', 'RUPD$')"
                    + " AND UPPER(SUBSTR(TABLE_NAME, 1, 7)) <> 'MVIEW$_'"
                    + " AND UPPER(SUBSTR(TABLE_NAME, 1, 8)) <> 'SYS_IOT_'"
                    + "))";
    /** DM installs internal temporary tables named {@code ##...} in its default schema. */
    private static final String Q_CONTENTS_DM_INTERNAL_TABLES_FILTER =
            " AND (TABLE_NAME IS NULL"
                    + " OR UPPER(SUBSTR(TABLE_NAME, 1, 2)) <> '##')";
    private static final String Q_CONTENTS_WHERE =
            " AND OPERATION IN ('INSERT','UPDATE','DELETE','DDL')"
                    + Q_CONTENTS_INTERNAL_TABLES_FILTER;
    private static final String Q_CONTENTS_ORDER = " ORDER BY CSCN, RS_ID";
    /** DM's RS_ID is not monotonic within a CSCN; sorting by it reorders statements. */
    private static final String Q_CONTENTS_ORDER_DM = " ORDER BY CSCN";
    private static final String Q_CONTENTS_FILTER = Q_CONTENTS_WHERE + Q_CONTENTS_ORDER;

    /**
     * 12c+ form: SRC_CON_ID exists and carries the row's origin container on a CDB. Oracle
     * 11g has no such column (verified on 11.2.0.2 — selecting it raises ORA-00904), so
     * {@link #contentsQuery(int, boolean)} substitutes {@code 0 AS SRC_CON_ID} there and
     * only this constant is the 12c+ shape.
     */
    static final String Q_CONTENTS = Q_CONTENTS_HEAD + "SRC_CON_ID" + Q_CONTENTS_FROM
            + " > ?" + Q_CONTENTS_FILTER;

    private final Connection source;
    private final long startScn;
    /** File-discovery floor; may precede startScn for an open transaction's DML. */
    private final long miningStartScn;
    private final long currentScnAtOpen;
    private final PreparedStatement cursor;
    private final ResultSet rows;
    private final MiningDialect dialect;
    /** Oldest transaction open at session start, or null when none. */
    private final Long activeTransactionFloorScn;
    /** False when V$TRANSACTION could not be read; then the resume SCN is held. */
    private final boolean activeTransactionKnown;
    /** Live upper bound captured after the active snapshot; null when unavailable. */
    private Long floorClearUpperBoundScn;
    /** RS_ID fragments not yet terminated by ';' — RS_ID → accumulated SQL_REDO. */
    private final Map<String, StringBuilder> pending = new LinkedHashMap<>();
    /** Optional row pre-filter; drops unselected tables before SQL_REDO is materialised. */
    private ContentsFilter rowFilter;
    private boolean closed;

    /** Test-only shape: a hand-built session over mocked JDBC, closing through Oracle. */
    LogMinerSession(Connection source, long startScn, long currentScnAtOpen,
                    PreparedStatement cursor, ResultSet rows) {
        this(source, startScn, currentScnAtOpen, cursor, rows,
                OracleLogMinerDialect.INSTANCE);
    }

    LogMinerSession(Connection source, long startScn, long currentScnAtOpen,
                    PreparedStatement cursor, ResultSet rows, MiningDialect dialect) {
        this(source, startScn, currentScnAtOpen, cursor, rows, dialect, null, true);
    }

    LogMinerSession(Connection source, long startScn, long currentScnAtOpen,
                    PreparedStatement cursor, ResultSet rows, MiningDialect dialect,
                    Long activeTransactionFloorScn, boolean activeTransactionKnown) {
        this(source, startScn, startScn, currentScnAtOpen, cursor, rows, dialect,
                activeTransactionFloorScn, activeTransactionKnown);
    }

    LogMinerSession(Connection source, long startScn, long miningStartScn,
                    long currentScnAtOpen, PreparedStatement cursor, ResultSet rows,
                    MiningDialect dialect, Long activeTransactionFloorScn,
                    boolean activeTransactionKnown) {
        this.source = source;
        this.startScn = startScn;
        this.miningStartScn = miningStartScn;
        this.currentScnAtOpen = currentScnAtOpen;
        this.cursor = cursor;
        this.rows = rows;
        this.dialect = dialect;
        this.activeTransactionFloorScn = activeTransactionFloorScn;
        this.activeTransactionKnown = activeTransactionKnown;
    }

    /**
     * A cycle with nothing to mine (DM before its first archive switch). It idles at the
     * current position instead of failing: the consumer polls again next cycle and no
     * APPLY_STRIKE accrues. {@link #nextBatch()} is empty and {@link #close()} issues no
     * commands, because no mining session was ever started.
     */
    static LogMinerSession idle(Connection source, long startScn, MiningDialect dialect) {
        return new LogMinerSession(source, startScn, startScn, null, null, dialect,
                null, false);
    }

    /** Installs the client-side row pre-filter used when the SQL IN-list is capped. */
    void setRowFilter(ContentsFilter filter) {
        this.rowFilter = filter != null && filter.rowTablesUpper != null ? filter : null;
    }

    /** SCN this session anchored to — the consumer resumes the next cycle from here. */
    public long startScn() {
        return startScn;
    }

    /** Upper SCN bound at open (V$DATABASE.CURRENT_SCN at session start). */
    public long highWaterScn() {
        return currentScnAtOpen;
    }

    /** Oldest open transaction start SCN, or null when there is none. */
    public Long activeTransactionFloorScn() {
        return activeTransactionFloorScn;
    }

    /** Whether V$TRANSACTION / V$TRX was actually read for this session. */
    public boolean activeTransactionKnown() {
        return activeTransactionKnown;
    }

    /**
     * Whether a persisted resume floor may be cleared after this drained session: no open
     * transaction was seen, and the mined high-water covers a live upper bound captured
     * after that snapshot. Without a live bound the conservative old rule applies.
     */
    boolean canClearResumeFloor() {
        if (!activeTransactionKnown || activeTransactionFloorScn != null) {
            return false;
        }
        return floorClearUpperBoundScn == null
                || currentScnAtOpen >= floorClearUpperBoundScn;
    }

    /** Live upper bound captured after the active snapshot, or null when unavailable. */
    Long floorClearUpperBoundScn() {
        return floorClearUpperBoundScn;
    }

    /** True when this session mines with the DM dialect (partial-update compatibility). */
    boolean isDmDialect() {
        return dialect instanceof DmLogMinerDialect;
    }

    /** True for the DM "nothing archived yet" poll; no cursor was ever opened. */
    public boolean isIdle() {
        return cursor == null && rows == null;
    }

    /** File-discovery floor used by this session; may precede {@link #startScn()}. */
    public long miningStartScn() {
        return miningStartScn;
    }

    /**
     * The source's oldest continuously mineable SCN, for the status panel and PURGED
     * diagnostics. Diagnostic only: the backing connection may be a dedicated CDB mining
     * connection, which knows where the mining files actually live.
     */
    public Long oldestMineableScn() throws SQLException {
        return dialect.oldestMineableScn(source);
    }

    /**
     * Applied-position watermark after this session. Normally the high-water SCN. An Oracle
     * open transaction only widened the separate file-discovery floor; the applied position
     * still advances, because the cursor also filters from the last-applied SCN and does not
     * re-read the earlier commits. If the open-transaction view could not be read, the
     * current anchor is held because the caller cannot prove that a later resume is safe.
     * A defensive DM 0 sentinel (no dialect emits it now) also holds the anchor.
     */
    public long safeResumeScn() {
        if (!activeTransactionKnown) {
            return startScn;
        }
        if (activeTransactionFloorScn != null && activeTransactionFloorScn == 0L) {
            // Active write transaction with no SCN exposed (DM): hold the anchor.
            return startScn;
        }
        long high = highWaterScn();
        // An Oracle open transaction only widened the FILE discovery floor. It must not cap
        // the applied position: the row filter already starts at last-applied startScn, so
        // capping here would re-mine/re-apply the whole window on every poll. A source
        // view whose high-water temporarily reads below the anchor (archived-log view
        // reset / flashback / resetlogs) must never move the applied position backwards.
        return Math.max(startScn, high);
    }

    /**
     * Hard ceiling on rows materialised by one {@link #nextBatch()} call. A consumer that
     * was down for hours re-mines a backlog spanning the whole window; draining it into one
     * list would hold every SQL_REDO string of that window in the heap before a single row
     * is applied. The cap only bounds the in-memory burst — the cursor stays open, so the
     * next call continues where this one stopped.
     */
    static final int MAX_BATCH_ROWS = 10_000;

    /**
     * Next batch of fully-formed rows, continuation fragments merged. An empty list means
     * the cursor drained: the consumer closes the session and polls before reopening.
     * Never returns more than {@link #MAX_BATCH_ROWS} rows.
     */
    public List<Row> nextBatch() throws SQLException {
        return nextBatch(MAX_BATCH_ROWS);
    }

    /**
     * Cap-testable seam for {@link #nextBatch()}. Continuation fragments do not count
     * toward {@code maxRows}: a fragment yields no Row, so the loop keeps reading until it
     * either completes a statement or the cursor drains — a fragment is never left half-read
     * across calls. An empty result still means "cursor drained", because the loop only stops
     * early after emitting a row.
     */
    List<Row> nextBatch(int maxRows) throws SQLException {
        List<Row> out = new ArrayList<>();
        if (rows == null) {
            return out;                                 // idle session: nothing was mined
        }
        while (out.size() < maxRows && rows.next()) {
            String segOwner = rows.getString(5);
            String tableName = rows.getString(6);
            // SRC_CON_ID: only meaningful on a CDB (12c+); NULL/0 on non-CDB.
            int srcConId = rows.getInt(9);
            if (rowFilter != null
                    && !rowFilter.matchesRow(segOwner, tableName, srcConId)) {
                // Skip materialising SQL_REDO/operation/timestamp of unselected rows.
                continue;
            }
            String rsId = rows.getString(1);
            long csn = rows.getLong(2);
            String operation = rows.getString(4);
            String sqlRedo = rows.getString(7);
            Timestamp rowTime = rows.getTimestamp(8);
            if (sqlRedo == null) {
                // A selected row whose SQL_REDO could not be reconstructed must surface to
                // the consumer's parse-failure accounting, never vanish silently while the
                // cursor still drains past its SCN.
                out.add(new Row(rsId, csn, operation, segOwner, tableName,
                        null, rowTime, srcConId));
                continue;
            }
            String accumulated;
            int terminatorEnd = terminatorEnd(sqlRedo);
            boolean maybeComplete = terminatorEnd >= 0;
            boolean complete = maybeComplete && endsComplete(sqlRedo, terminatorEnd);
            if (pending.isEmpty() && complete) {
                // Most rows are one complete statement: skip the pending-map lookup/hash.
                accumulated = sqlRedo;
            } else {
                accumulated = accumulate(rsId, sqlRedo, complete, maybeComplete);
            }
            if (accumulated == null) {
                continue;                                   // fragment only, wait for more
            }
            out.add(new Row(rsId, csn, operation, segOwner, tableName,
                    accumulated, rowTime, srcConId));
        }
        // B1 follow-up landed: the former batchCap() "safety valve" returned
        // Integer.MAX_VALUE, so its guard never fired. The loop condition above is the real
        // cap (MAX_BATCH_ROWS). LogMinerCdcConsumer loops nextBatch until it returns empty,
        // so stopping early is transparent to it and its per-transaction buffers carry over.
        return out;
    }

    /**
     * Append {@code fragment} to the RS_ID buffer and return the complete SQL_REDO once the
     * logical statement terminates (';' as the last non-whitespace char). Returns null while
     * more fragments are expected.
     */
    private String accumulate(String rsId, String fragment, boolean fragmentComplete,
                              boolean maybeComplete) {
        StringBuilder buf = pending.get(rsId);
        if (buf == null) {
            // Fast path: most statements fit one V$LOGMNR_CONTENTS row and end with ';'.
            // Skip the throwaway StringBuilder + toString copy for the common case.
            if (fragmentComplete) {
                return fragment;
            }
            buf = new StringBuilder();
            pending.put(rsId, buf);
        }
        // 续片逐字拼接：Oracle 按 4000 字节任意偏移切片，插入 '\n' 会把源值里不存在的换行
        // 写进字符串字面量（>4KB 内联文本必中，静默 corruption）。
        buf.append(fragment);
        // The accumulated statement can only become complete when the newest fragment
        // contributes a trailing terminator; otherwise rescanning the whole buffer after
        // every fragment was O(N²) for a multi-MB SQL_REDO.
        if (maybeComplete && endsComplete(buf)) {
            pending.remove(rsId);
            return buf.toString();
        }
        return null;
    }

    /** Index of the trailing statement terminator after whitespace, or -1. */
    private static int terminatorEnd(CharSequence text) {
        int end = text.length() - 1;
        while (end >= 0 && Character.isWhitespace(text.charAt(end))) {
            end--;
        }
        return end >= 0 && text.charAt(end) == ';' ? end : -1;
    }

    /**
     * 引号感知的语句完整判定：最后一个非空白字符是 ';' 且该 ';' 不在引号内。旧实现裸判
     * {@code endsWith(";")} 会把切在字面量内的分号当成终止符，提前产出半截语句（后续残片
     * 再拼一条假语句），构建出源里不存在的 SQL。'' / "" 转义按两字符处理，标识符内的另一类
     * 引号不参与计数。
     */
    static boolean endsComplete(CharSequence text) {
        int end = terminatorEnd(text);
        return end >= 0 && endsComplete(text, end);
    }

    /** Quote-aware completion check given the already-located trailing ';' index. */
    private static boolean endsComplete(CharSequence text, int end) {
        boolean inSingle = false;
        boolean inDouble = false;
        for (int i = 0; i < end; i++) {
            char c = text.charAt(i);
            // Oracle q-quote (q'[...]', q'{...}', q'!...!'): the content is verbatim and may
            // contain apostrophes. Treating those apostrophes as string delimiters makes the
            // statement look unterminated and the whole RS_ID gets dropped while the SCN
            // still advances.
            if ((c == 'q' || c == 'Q') && !inSingle && !inDouble) {
                int qEnd = SqlRedoParser.qQuoteEnd(text, i);
                if (qEnd > 0) {
                    i = qEnd - 1;
                    continue;
                }
                if (isQQuoteOpener(text, i)) {
                    // A fragment cut inside a q-quote (even when the chunk ends in ';'
                    // and the literal contains an apostrophe) is NOT a complete statement.
                    // Falling through to plain-quote scanning toggles inSingle on the
                    // interior apostrophe and accepts the truncated chunk; the tail is
                    // then dropped as an unterminated pending fragment.
                    return false;
                }
            }
            if (c == '\'' && !inDouble) {
                if (inSingle && i + 1 < text.length() && text.charAt(i + 1) == '\'') {
                    i++;                        // '' 转义，仍在字面量内部
                } else {
                    inSingle = !inSingle;
                }
            } else if (c == '"' && !inSingle) {
                if (inDouble && i + 1 < text.length() && text.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inDouble = !inDouble;
                }
            }
        }
        return !inSingle && !inDouble;
    }

    /** True when {@code q'<delim>...} starts at {@code i} (the q is a separate token). */
    private static boolean isQQuoteOpener(CharSequence text, int i) {
        if ((text.charAt(i) != 'q' && text.charAt(i) != 'Q')
                || i + 1 >= text.length() || text.charAt(i + 1) != '\'') {
            return false;
        }
        if (i > 0) {
            char before = text.charAt(i - 1);
            if (Character.isLetterOrDigit(before) || before == '_') {
                return false;
            }
        }
        return true;
    }

    /**
     * Closes the result set and cursor first, then issues END_LOGMNR quietly. All cleanup is
     * best-effort and idempotent; the caller still owns returning/closing the connection.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (cursor == null) {
            return;                                     // idle session: nothing was started
        }
        // P1-8: SQL_REDO fragments that never reached their ';' terminator are dropped
        // here. Under COMMITTED_DATA_ONLY with a complete log range this is close to
        // impossible, so the fix is a diagnostic breadcrumb, not a recovery mechanism —
        // and the text must not promise recovery: later commits in the same session can
        // carry the stored position past the dropped CSCN, making it unrecoverable.
        if (!pending.isEmpty()) {
            log.warn("Closing LogMiner session (startScn {}) with {} unterminated"
                    + " SQL_REDO fragment buffer(s) — RS_IDs {} dropped incomplete;"
                    + " these changes were NOT applied and may be unrecoverable from"
                    + " the stored position — investigate those RS_IDs in the redo"
                    + " log", startScn, pending.size(), pending.keySet());
            pending.clear();
        }
        // Close the open cursor handles BEFORE END_LOGMNR: Oracle's LogMiner view cannot be
        // ended cleanly while a cursor on it is still open, and the finally guarantees the
        // mining context is released even if a close throws.
        try {
            try {
                if (rows != null) {
                    rows.close();
                }
            } catch (SQLException | RuntimeException e) {
                log.debug("Closing V$LOGMNR_CONTENTS cursor quiet-failed: {}", e.getMessage());
            }
            try {
                cursor.close();
            } catch (SQLException | RuntimeException e) {
                log.debug("Closing mining prepared statement quiet-failed: {}", e.getMessage());
            }
        } finally {
            try {
                dialect.endMining(source);
            } catch (RuntimeException e) {
                log.debug("END_LOGMNR quiet-failed: {}", e.getMessage());
            }
        }
    }

    /** One fully-formed change row from V$LOGMNR_CONTENTS (continuation fragments merged). */
    public static final class Row {
        public final String rsId;
        public final long csn;
        public final String operation;
        public final String segOwner;
        public final String tableName;
        public final String sqlRedo;
        public final Timestamp rowTime;
        /** Container ID (CDB only); 0 on non-CDB. */
        public final int srcConId;

        public Row(String rsId, long csn, String operation,
                   String segOwner, String tableName, String sqlRedo, Timestamp rowTime,
                   int srcConId) {
            this.rsId = rsId;
            this.csn = csn;
            this.operation = operation;
            this.segOwner = segOwner;
            this.tableName = tableName;
            this.sqlRedo = sqlRedo;
            this.rowTime = rowTime;
            this.srcConId = srcConId;
        }
    }

    // —— package-private factory used by the default Spring-built session below ——

    /**
     * Push the project's owner/table selection into the V$LOGMNR_CONTENTS query.
     *
     * <p>LogMiner decodes the redo whether or not the rows are fetched, but without a
     * predicate every change in the database (or every PDB on a CDB) crosses the JDBC wire,
     * allocates a {@link Row}, and is then discarded by {@code matchesProjectTable} in Java.
     * Filtering by owner (always, when configured) and by the selected tables (when the
     * project saved an explicit selection) cuts the result set and heap churn on busy shared
     * sources. Names are compared case-insensitively, matching {@code includesTable}.
     */
    public static final class ContentsFilter {
        final String ownerUpper;
        /** Table predicates pushed into V$LOGMNR_CONTENTS (bounded by Oracle's IN limit). */
        final List<String> tablesUpper;
        /**
         * Full selected-table set for client-side pre-filtering, used when the selection
         * exceeds the SQL IN-list budget. Null when the SQL predicate already covers it.
         */
        final java.util.Set<String> rowTablesUpper;
        /** Source PDB CON_ID on a CDB (0 = non-CDB / unknown, no container predicate). */
        final int containerId;

        public ContentsFilter(String owner, java.util.Collection<String> tables) {
            this(owner, tables, 0, null);
        }

        public ContentsFilter(String owner, java.util.Collection<String> tables,
                              int containerId) {
            this(owner, tables, containerId, null);
        }

        public ContentsFilter(String owner, java.util.Collection<String> tables, int containerId,
                              java.util.Collection<String> rowTables) {
            this.ownerUpper = owner == null || owner.isBlank()
                    ? null : owner.toUpperCase(Locale.ROOT);
            if (tables == null || tables.isEmpty()) {
                this.tablesUpper = List.of();
            } else {
                this.tablesUpper = tables.stream()
                        .filter(table -> table != null && !table.isBlank())
                        .map(table -> table.toUpperCase(Locale.ROOT))
                        .distinct()
                        .toList();
            }
            if (rowTables == null) {
                this.rowTablesUpper = null;
            } else {
                java.util.Set<String> upper = new java.util.HashSet<>();
                for (String table : rowTables) {
                    if (table != null && !table.isBlank()) {
                        upper.add(table.toUpperCase(Locale.ROOT));
                    }
                }
                this.rowTablesUpper = java.util.Set.copyOf(upper);
            }
            this.containerId = Math.max(containerId, 0);
        }

        boolean isEmpty() {
            return ownerUpper == null && tablesUpper.isEmpty() && containerId <= 0
                    && rowTablesUpper == null;
        }

        /** Whether a source row belongs to the project scope, checked before SQL_REDO merge. */
        boolean matchesRow(String segOwner, String tableName, int srcConId) {
            if (containerId > 0 && srcConId > 0 && srcConId != containerId) {
                return false;
            }
            // DM reports SEG_OWNER NULL on DDL rows while TABLE_NAME is populated; the
            // consumer treats those as the project's configured schema, so the pre-filter
            // must not drop them before that decision.
            if (ownerUpper != null && segOwner != null
                    && !ownerUpper.equalsIgnoreCase(segOwner)) {
                return false;
            }
            if (rowTablesUpper != null
                    && (tableName == null
                        || !rowTablesUpper.contains(tableName.toUpperCase(Locale.ROOT)))) {
                return false;
            }
            return true;
        }
    }

    /** The cursor query, split solely by whether the server has V$LOGMNR_CONTENTS.SRC_CON_ID. */
    /** Oracle's per-IN-list expression cap for pushed-down table predicates. */
    static final int MAX_IN_LIST_CHUNK = 900;

    static String contentsQuery(int databaseMajorVersion) {
        return contentsQuery(databaseMajorVersion, false, null);
    }

    /** The unfiltered cursor query with the dialect's start-SCN comparison. */
    static String contentsQuery(int databaseMajorVersion, boolean inclusiveStartScn) {
        return contentsQuery(databaseMajorVersion, inclusiveStartScn, null);
    }

    /**
     * The cursor query with the dialect's start-SCN comparison: {@code >} for Oracle (resume
     * from the last delivered CSCN), {@code >=} for DM (resume from a file boundary, so the
     * first commit of the next file may sit exactly on it). A non-null filter adds the
     * owner/table predicates before the operation/order suffix; callers bind them in the
     * same order they are emitted here.
     */
    static String contentsQuery(int databaseMajorVersion, boolean inclusiveStartScn,
                                ContentsFilter filter) {
        return contentsQuery(databaseMajorVersion, inclusiveStartScn, filter, false);
    }

    /**
     * As the 3-argument form, optionally also selecting rows whose SEG_OWNER is NULL. DM's
     * LogMiner leaves SEG_OWNER NULL on DDL rows (TABLE_NAME is populated), so its dialect
     * passes {@code true} to let the DDL reach the consumer's skipped-DDL path instead of
     * being filtered out by the pushed-down owner predicate.
     */
    static String contentsQuery(int databaseMajorVersion, boolean inclusiveStartScn,
                                ContentsFilter filter, boolean allowNullOwner) {
        return contentsQuery(databaseMajorVersion, inclusiveStartScn, filter,
                allowNullOwner, false);
    }

    /**
     * As the 4-argument form, with an optional DM-only predicate dropping {@code ##...}
     * internal temporary tables. Kept DM-only because a quoted Oracle business table may
     * legitimately start with {@code ##} and metadata lists it there.
     */
    static String contentsQuery(int databaseMajorVersion, boolean inclusiveStartScn,
                                ContentsFilter filter, boolean allowNullOwner,
                                boolean excludeDmInternalTables) {
        return contentsQuery(databaseMajorVersion, inclusiveStartScn, filter, allowNullOwner,
                excludeDmInternalTables, true);
    }

    /**
     * As the 5-argument form, with {@code orderByRsId} selecting the secondary sort key.
     * Oracle's RS_ID increases in redo order and is part of the full order; DM's RS_ID is
     * explicitly NOT monotonic within one CSCN (measured 11,16,20,7 for a single
     * transaction), so sorting by it reorders statements inside the transaction and makes
     * the last-image-wins fold keep the earlier state. DM therefore orders by CSCN only
     * and preserves the view's redo order for rows sharing the commit SCN.
     */
    static String contentsQuery(int databaseMajorVersion, boolean inclusiveStartScn,
                                ContentsFilter filter, boolean allowNullOwner,
                                boolean excludeDmInternalTables, boolean orderByRsId) {
        String container = databaseMajorVersion >= 12 ? "SRC_CON_ID" : "0 AS SRC_CON_ID";
        StringBuilder sql = new StringBuilder();
        sql.append(Q_CONTENTS_HEAD).append(container).append(Q_CONTENTS_FROM)
                .append(inclusiveStartScn ? " >= ?" : " > ?");
        if (filter != null) {
            if (filter.ownerUpper != null) {
                sql.append(allowNullOwner
                        ? " AND (UPPER(SEG_OWNER) = ? OR SEG_OWNER IS NULL)"
                        : " AND UPPER(SEG_OWNER) = ?");
            }
            if (!filter.tablesUpper.isEmpty()) {
                // Oracle caps one IN list at 1000 expressions; larger selections are
                // OR'd into chunks instead of falling back to transferring every
                // table's SQL_REDO and filtering in Java.
                sql.append(" AND ");
                boolean multipleChunks =
                        filter.tablesUpper.size() > MAX_IN_LIST_CHUNK;
                if (multipleChunks) {
                    sql.append('(');
                }
                for (int from = 0; from < filter.tablesUpper.size();
                     from += MAX_IN_LIST_CHUNK) {
                    if (from > 0) {
                        sql.append(" OR ");
                    }
                    sql.append("UPPER(TABLE_NAME) IN (");
                    int to = Math.min(filter.tablesUpper.size(),
                            from + MAX_IN_LIST_CHUNK);
                    for (int i = from; i < to; i++) {
                        sql.append(i == from ? "?" : ",?");
                    }
                    sql.append(')');
                }
                if (multipleChunks) {
                    sql.append(')');
                }
            }
            if (filter.rowTablesUpper != null && filter.rowTablesUpper.isEmpty()) {
                // Explicit "sync none": no table can match; short-circuit server-side
                // instead of shipping every owner row's SQL_REDO only to drop it in Java.
                sql.append(" AND 1 = 0");
            }
            if (databaseMajorVersion >= 12 && filter.containerId > 0) {
                // Mirror the Java-side CDB gate: keep rows from this container plus
                // NULL/0 (non-CDB/legacy shapes), drop other PDBs' same-owner tables.
                sql.append(" AND (SRC_CON_ID = ? OR SRC_CON_ID = 0 OR SRC_CON_ID IS NULL)");
            }
        }
        sql.append(Q_CONTENTS_WHERE);
        if (excludeDmInternalTables) {
            sql.append(Q_CONTENTS_DM_INTERNAL_TABLES_FILTER);
        }
        sql.append(orderByRsId ? Q_CONTENTS_ORDER : Q_CONTENTS_ORDER_DM);
        return sql.toString();
    }

    /**
     * Oracle's entry point, kept so every existing caller (and every mocked open-sequence
     * test) goes through the same dialect the product has always used.
     */
    static LogMinerSession openDefault(Connection source, long startScn, int batchSize)
            throws SQLException {
        return open(source, startScn, batchSize, OracleLogMinerDialect.INSTANCE);
    }

    private static Long readActiveFloor(MiningDialect dialect, Connection source,
                                        ContentsFilter filter) throws SQLException {
        if (filter != null && !filter.isEmpty()) {
            return dialect.oldestActiveTransactionScn(source, filter);
        }
        return dialect.oldestActiveTransactionScn(source);
    }

    /**
     * Raised by a dialect's archive preflight when the files selected for a mining range
     * do not form a continuous chain. Carries the actual mining floor so the consumer's
     * PURGED hint can say whether the resume SCN or an older open-transaction floor was
     * the uncovered point.
     */
    public static final class ArchiveCoverageException extends SQLException {
        private final long miningStartScn;
        private final long missingScn;
        private final Long oldestContinuousScn;

        public ArchiveCoverageException(String message, long miningStartScn, long missingScn,
                                        Long oldestContinuousScn) {
            super(message);
            this.miningStartScn = miningStartScn;
            this.missingScn = missingScn;
            this.oldestContinuousScn = oldestContinuousScn;
        }

        public long miningStartScn() {
            return miningStartScn;
        }

        public long missingScn() {
            return missingScn;
        }

        public Long oldestContinuousScn() {
            return oldestContinuousScn;
        }
    }

    private static boolean looksLikeArchiveRace(Throwable failure) {
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String message = c.getMessage();
            if (message == null) {
                continue;
            }
            String lower = message.toLowerCase(Locale.ROOT);
            if (lower.contains("logminer cannot add archive file")
                    || lower.contains("ora-01284")
                    || lower.contains("ora-01291")
                    || lower.contains("ora-00308")
                    || lower.contains("ora-00313")) {
                return true;
            }
        }
        return false;
    }

    /**
     * Starts LogMiner and retries once if the source deleted/replaced a selected archive
     * between discovery and ADD_LOGFILE (RMAN deleting archives while CDC is polling).
     * Only a retry with a genuinely different, non-empty selection is attempted: a changed
     * file list is the proof that the source moved the logs, while the same list would just
     * repeat the same failure. The original error is rethrown when no new selection exists.
     */
    private static void startMiningWithRetry(MiningDialect dialect, Connection source,
                                             long miningStartScn, long highWaterScn,
                                             List<String> logfiles) throws SQLException {
        try {
            dialect.startMining(source, logfiles, miningStartScn, highWaterScn);
            return;
        } catch (SQLException | RuntimeException first) {
            endMiningQuietly(dialect, source);
            if (!looksLikeArchiveRace(first)) {
                throw first;
            }
            MiningDialect.ArchiveSelection refreshed;
            try {
                refreshed = dialect.selectArchiveLogs(source, miningStartScn, highWaterScn);
            } catch (SQLException | RuntimeException refreshFailure) {
                // A precise coverage failure (missing file/thread/sequence) is more
                // actionable than the raw ORA-01291 from the stale file list.
                if (refreshFailure instanceof SQLException sql) {
                    throw sql;
                }
                throw refreshFailure;
            }
            List<String> next = refreshed == null ? List.of() : refreshed.logfiles();
            if (next.isEmpty() || next.equals(logfiles)) {
                throw first;
            }
            try {
                dialect.startMining(source, next, miningStartScn, highWaterScn);
            } catch (SQLException | RuntimeException second) {
                endMiningQuietly(dialect, source);
                throw second;
            }
        }
    }

    private static void endMiningQuietly(MiningDialect dialect, Connection source) {
        try {
            dialect.endMining(source);
        } catch (RuntimeException cleanupFailure) {
            log.debug("END_LOGMNR after a failed start also failed: {}",
                    cleanupFailure.getMessage());
        }
    }

    /**
     * Runs the archive continuity preflight with a short retry on a coverage gap. Oracle
     * updates the new CURRENT group and the archived-log view for the old sequence in
     * separate dictionary steps; a preflight that lands between them sees no file covering
     * the resume SCN and raises {@link ArchiveCoverageException}, which the classifier
     * would turn into a permanent PURGED park even though the archive appears a moment
     * later. Re-reading the views after a brief pause lets that transient switch window
     * settle; a real retention gap still throws the original actionable exception.
     */
    private static MiningDialect.ArchiveSelection selectArchiveLogsWithSwitchRetry(
            MiningDialect dialect, Connection source, long miningStartScn, long highWaterScn)
            throws SQLException {
        ArchiveCoverageException lastGap = null;
        for (int attempt = 0; attempt <= ARCHIVE_SWITCH_MAX_RETRIES; attempt++) {
            if (attempt > 0) {
                log.debug("LogMiner archive continuity gap ({}); retrying archive preflight"
                        + " {}/{} in {} ms to ride out the log-switch window", lastGap,
                        attempt, ARCHIVE_SWITCH_MAX_RETRIES, ARCHIVE_SWITCH_RETRY_DELAY_MS);
            }
            try {
                MiningDialect.ArchiveSelection selection =
                        dialect.selectArchiveLogs(source, miningStartScn, highWaterScn);
                if (lastGap != null) {
                    log.info("LogMiner archive continuity gap cleared after {} retry(ies) "
                            + "for mining start SCN {} (archive switch window)",
                            attempt, miningStartScn);
                }
                return selection;
            } catch (ArchiveCoverageException gap) {
                lastGap = gap;
                if (attempt == ARCHIVE_SWITCH_MAX_RETRIES) {
                    throw gap;
                }
                try {
                    Thread.sleep(ARCHIVE_SWITCH_RETRY_DELAY_MS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw gap;
                }
            }
        }
        throw lastGap; // unreachable: the loop returns or throws on the last attempt
    }

    /**
     * Opens one mining cycle through {@code dialect}: session setup, high-water SCN, log
     * discovery, ADD_LOGFILE/START_LOGMNR, then the V$LOGMNR_CONTENTS cursor.
     *
     * <p>A dialect that {@link MiningDialect#waitsForArchives() waits for archives} and finds
     * none returns an {@link #idle idle} session instead of throwing: on DM, "the redo has
     * not been switched yet" is a normal poll, not a misconfiguration.
     */
    static LogMinerSession open(Connection source, long startScn, int batchSize,
                                MiningDialect dialect) throws SQLException {
        return open(source, source, startScn, batchSize, dialect);
    }

    static LogMinerSession open(Connection source, Connection activeTransactionSource,
                                long startScn, int batchSize,
                                MiningDialect dialect) throws SQLException {
        return open(source, activeTransactionSource, startScn, batchSize, dialect, null);
    }

    static LogMinerSession open(Connection source, Connection activeTransactionSource,
                                long startScn, int batchSize, MiningDialect dialect,
                                Long resumeFloorScn) throws SQLException {
        return open(source, activeTransactionSource, startScn, batchSize, dialect,
                resumeFloorScn, null);
    }

    static LogMinerSession open(Connection source, Connection activeTransactionSource,
                                long startScn, int batchSize, MiningDialect dialect,
                                Long resumeFloorScn, ContentsFilter filter) throws SQLException {
        // Check the ceiling for free before paying for session setup, log discovery, or a
        // LogMiner session. If the source has not committed anything past the anchor there
        // is nothing the cursor could return (it filters CSCN > startScn and ends at
        // highWaterScn), so an idle poll must not run ALTER SESSION + ADD_LOGFILE +
        // START_LOGMNR + END_LOGMNR every second.
        long highWaterScn = dialect.highWaterScn(source);
        // DM before its first archive switch has nothing to mine. Return the idle session
        // before asking for V$TRX, so an idle source does not require that grant just to
        // reach the normal polling state.
        if (dialect.waitsForArchives() && highWaterScn <= 0L) {
            return idle(source, startScn, dialect);
        }
        if (highWaterScn <= startScn && resumeFloorScn != null && resumeFloorScn > 0) {
            // No commit happened since the anchor, and a persisted open-transaction floor
            // already covers any transaction that started earlier. Any transaction starting
            // now has START_SCN >= the anchor and is covered without a floor, so skip the
            // V$TRANSACTION catalog scan on this idle poll.
            return new LogMinerSession(source, startScn, startScn, startScn, null, null,
                    dialect, null, false);
        }
        Long activeFloor = null;
        boolean activeKnown = true;
        try {
            // Ask on the project's own source connection, not the CDB$ROOT mining
            // connection: on a CDB the root view would either see only root transactions
            // or cap this PDB project with another container's transaction.
            activeFloor = readActiveFloor(dialect, activeTransactionSource, filter);
        } catch (SQLException e) {
            // Without this view we cannot prove that a transaction started before the
            // resume SCN has committed. The mining account needs SELECT on
            // V$TRANSACTION / V$TRX.
            throw new SQLException("LogMiner cannot read open transactions before advancing"
                    + " from SCN " + startScn + " to " + highWaterScn
                    + " (grant SELECT on V$TRANSACTION / V$TRX to the project source account"
                    + " and, for a CDB, to the mining account): " + e.getMessage(), e);
        } catch (RuntimeException e) {
            // A hand-built/mock dialect may not implement the query; do not advance blindly.
            activeKnown = false;
            log.warn("LogMiner cannot read V$TRANSACTION ({}); holding the resume SCN {}"
                    + " and skipping this mining cycle instead of advancing to {}",
                    e.getMessage(), startScn, highWaterScn);
        }
        if (!activeKnown) {
            // Mining the window anyway would apply its rows and then hold the persisted
            // position at startScn (safeResumeScn), so the next poll would mine and re-apply
            // the same rows forever. Stay idle at the anchor until the probe recovers.
            return new LogMinerSession(source, startScn, startScn, startScn, null, null,
                    dialect, activeFloor, false);
        }
        Long liveUpperBound = null;
        if (activeKnown) {
            // Re-read the high-water AFTER the active snapshot; its own SQLException
            // propagates unwrapped (not mislabeled as a V$TRANSACTION privilege error).
            long refreshed = dialect.highWaterScn(source);
            highWaterScn = Math.max(startScn, refreshed);
            if (activeFloor == null && resumeFloorScn != null && resumeFloorScn > 0) {
                // Only needed to prove a persisted floor is safe to clear; avoid an extra
                // source query on the common path where no floor is stored.
                liveUpperBound = dialect.liveUpperBoundScn(source);
            }
        }
        if (highWaterScn <= startScn) {
            // No commit exists past the anchor, so the cursor could return nothing. Skip
            // session setup / log discovery / ADD_LOGFILE / START_LOGMNR for this poll, but
            // carry the open-transaction floor: a transaction that commits after this poll
            // may have DML before startScn and must still be mined from its start. The
            // cursor stays null, so isIdle() is true and the caller keeps a persisted floor.
            LogMinerSession idleWithFloor = new LogMinerSession(source, startScn, startScn,
                    startScn, null, null, dialect, activeFloor, activeKnown);
            idleWithFloor.floorClearUpperBoundScn = liveUpperBound;
            return idleWithFloor;
        }
        dialect.prepareSession(source);
        long miningStartScn = startScn;
        if (resumeFloorScn != null && resumeFloorScn > 0 && resumeFloorScn < miningStartScn) {
            miningStartScn = resumeFloorScn;
        }
        if (activeKnown && activeFloor != null && activeFloor > 0
                && activeFloor < miningStartScn) {
            // Include the files holding an open transaction's DML. The cursor still filters
            // from startScn (last applied), so already-applied commits are not replayed.
            miningStartScn = activeFloor;
        }
        MiningDialect.ArchiveSelection selection;
        try {
            selection = selectArchiveLogsWithSwitchRetry(
                    dialect, source, miningStartScn, highWaterScn);
        } catch (SQLException e) {
            // The Oracle preflight already names the missing thread/sequence/SCN. When
            // the uncovered floor came from an open transaction or a persisted resume
            // floor, make that explicit instead of blaming the newer resume SCN.
            String message = e.getMessage();
            if (miningStartScn < startScn
                    && (message == null || !message.contains("mining start SCN"))) {
                throw new SQLException((message == null ? e.toString() : message)
                        + " (mining start SCN " + miningStartScn
                        + " comes from an open transaction/resume floor before resume SCN "
                        + startScn + ")", e);
            }
            throw e;
        }
        List<String> logfiles = selection == null ? List.of() : selection.logfiles();
        if (logfiles.isEmpty()) {
            if (dialect.waitsForArchives()) {
                return idle(source, startScn, dialect);
            }
            String floorNote = miningStartScn < startScn
                    ? " (mining start SCN " + miningStartScn + " comes from an open"
                            + " transaction/resume floor before resume SCN " + startScn + ")"
                    : "";
            throw new SQLException("No archived or online redo logs cover SCN " + miningStartScn
                    + floorNote
                    + "; the source may not be in ARCHIVELOG mode or logs were purged");
        }

        startMiningWithRetry(dialect, source, miningStartScn, highWaterScn, logfiles);

        // From here on the mining session is RUNNING. Anything that fails before the caller
        // gets the LogMinerSession object would otherwise leave it running on a connection
        // that returns to the pool (the consumer only assigns currentSession after open()
        // returns, so its finally-block close() never sees this one) — and a pooled physical
        // session still holding a LogMiner context is exactly what docs/dm-logminer-spike.md
        // forbids: ADD_LOGFILE → START_LOGMNR → cursor → END_LOGMNR on ONE connection,
        // END_LOGMNR included on the exception path.
        PreparedStatement cursor = null;
        try {
            String query = filter == null || filter.isEmpty()
                    ? dialect.contentsQuery(source)
                    : dialect.contentsQuery(source, filter);
            cursor = source.prepareStatement(query);
            cursor.setLong(1, startScn);
            if (filter != null) {
                int index = 2;
                if (filter.ownerUpper != null) {
                    cursor.setString(index++, filter.ownerUpper);
                }
                for (String table : filter.tablesUpper) {
                    cursor.setString(index++, table);
                }
                if (filter.containerId > 0 && query.contains("AND (SRC_CON_ID = ?")) {
                    cursor.setInt(index++, filter.containerId);
                }
            }
            if (batchSize > 0) {
                cursor.setFetchSize(batchSize);
            }
            ResultSet rows = cursor.executeQuery();
            LogMinerSession session = new LogMinerSession(source, startScn, miningStartScn,
                    highWaterScn, cursor, rows, dialect, activeFloor, activeKnown);
            session.floorClearUpperBoundScn = liveUpperBound;
            session.setRowFilter(filter);
            return session;
        } catch (SQLException | RuntimeException e) {
            if (cursor != null) {
                try {
                    cursor.close();
                } catch (SQLException ignored) {
                    // the connection is either still usable or about to be discarded
                }
            }
            try {
                dialect.endMining(source);
            } catch (RuntimeException cleanupFailure) {
                // Keep the original archive-gap/ADD_LOGFILE failure: the classifier uses its
                // text to park the project as PURGED. The pooled connection is discarded by
                // the consumer if this cleanup left it unusable.
                log.debug("END_LOGMNR after a failed start also failed: {}",
                        cleanupFailure.getMessage());
            }
            throw e;
        }
    }
}
