package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * DM8's SYS.DBMS_LOGMNR dialect. Every command below was measured against DM8
 * ({@code DB Version: 0x7000c}); see docs/dm-logminer-spike.md for the transcripts.
 *
 * <p>The four differences that make this a separate implementation rather than a
 * parameterised Oracle one:
 * <ul>
 *   <li>only archived files can be mined — adding a member from {@code V$RLOGFILE} fails
 *       with {@code [-4546] File open failure}, so CDC latency equals the archive-switch
 *       interval;</li>
 *   <li>{@code V$DATABASE} has no {@code CURRENT_SCN}; the newest archived file's
 *       {@code NEXT_CHANGE#} is the ceiling;</li>
 *   <li>{@code ADD_LOGFILE} is positional and its option {@code 1} means add — Oracle's
 *       {@code DBMS_LOGMNR.NEW}/{@code ADDFILE} constants do not exist and the block form
 *       raises {@code [-2007] Syntax error};</li>
 *   <li>there are no NLS session parameters to pin;</li>
 *   <li>{@code V$TRX.START_LSN} is the transaction-start SCN/LSN used by LogMiner, so an
 *       open transaction has a precise file floor.</li>
 * </ul>
 */
public final class DmLogMinerDialect implements MiningDialect {

    public static final DmLogMinerDialect INSTANCE = new DmLogMinerDialect();

    /**
     * Capability probe: {@code V$RLOGFILE} is DM-only (a DM instance also lacks
     * {@code V$DATABASE.CURRENT_SCN}, which is why the Oracle probe fails first).
     */
    static final String Q_VERIFY = "SELECT COUNT(*) FROM V$RLOGFILE";

    /** First SCN that is not archived yet — an exclusive upper bound for one cycle. */
    static final String Q_HIGH_WATER = "SELECT MAX(NEXT_CHANGE#) FROM V$ARCHIVED_LOG"
            + " WHERE NAME IS NOT NULL AND NVL(DELETED, 'NO') = 'NO'"
            + " AND NVL(STATUS, 'A') = 'A'";

    /**
     * Archived files carrying changes above {@code startScn}. Deliberately without Oracle's
     * {@code DEST_ID = 1}: DM leaves {@code DEST_ID} NULL on every row, so that predicate
     * would match nothing, forever.
     *
     * <p>{@code NEXT_CHANGE#} is exclusive — a file holds changes strictly below it. An
     * idle DM lands exactly on the newest file's boundary (the resume SCN is
     * {@code MAX(NEXT_CHANGE#)}), so {@code >=} would re-select that already-applied file
     * on every poll and keep LogMiner from ever reaching {@link #waitsForArchives()}'
     * idle path. {@code >} still selects the next file, whose first commit can sit exactly
     * on {@code startScn} (see {@link #contentsQuery}).
     */
    static final String Q_ARCHIVED_LOGS_SINCE =
            // DELETED/STATUS matter exactly as they do on Oracle: V$ARCHIVED_LOG keeps a row
            // after the archive file itself was removed, and ADD_LOGFILE on that path raises
            // ORA-01291. DM leaves DEST_ID null, so the local copy is selected by these
            // predicates rather than by destination id.
            "SELECT NAME, THREAD#, SEQUENCE# FROM V$ARCHIVED_LOG"
                    + " WHERE NEXT_CHANGE# > ? AND NAME IS NOT NULL"
                    + " AND NVL(DELETED, 'NO') = 'NO' AND NVL(STATUS, 'A') = 'A'"
                    + " ORDER BY FIRST_CHANGE#";

    /** {@code MAX(NEXT_CHANGE#)} is NULL — nothing is archived, so there is no ceiling yet. */
    static final long NO_HIGH_WATER = -1L;

    /** No current redo position could be read from {@code V$RLOG}. */
    static final long NO_FILE_LSN = -1L;

    /** The LSN last flushed to the current online redo file; anything above the archive
     *  high-water is not mineable yet. */
    // One row per online redo group; the newest LSN is what the archive must catch up to.
    static final String Q_FILE_LSN = "SELECT MAX(FILE_LSN) FROM V$RLOG";

    private static final int OPTION_ADD_LOGFILE = 1;

    private DmLogMinerDialect() {
    }

    /**
     * The newest online redo LSN ({@code MAX(V$RLOG.FILE_LSN)}), or {@link #NO_FILE_LSN}
     * when the view has no value. It exists as soon as the instance has written redo, so a
     * baseline can anchor here before the first archive file is switched; mining then waits
     * for an archive covering that SCN (see {@link #waitsForArchives()}).
     */
    public long currentFileLsn(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(Q_FILE_LSN)) {
            if (!rs.next()) {
                return NO_FILE_LSN;
            }
            long lsn = rs.getLong(1);
            return rs.wasNull() || lsn <= 0L ? NO_FILE_LSN : lsn;
        }
    }

    /**
     * True when the source has changes that are written but not archived yet — exactly the
     * window in which a DM LogMiner consumer can only wait. {@code FILE_LSN} and the archive
     * {@code NEXT_CHANGE#} share the same LSN space (measured: equal right after a switch).
     */
    public boolean hasUnarchivedChanges(Connection source) throws SQLException {
        return hasUnarchivedChanges(source, Long.MAX_VALUE);
    }

    /**
     * As above, but only asks for a switch when the already-archived backlog is caught up
     * (archive high-water at or below the project's applied position). Otherwise the switch
     * would create a new archive file every throttle interval while the consumer is still
     * mining older archived files, adding needless checkpoints/archive churn on the source.
     */
    public boolean hasUnarchivedChanges(Connection source, long appliedScn) throws SQLException {
        long fileLsn = currentFileLsn(source);
        if (fileLsn == NO_FILE_LSN) {
            return false;
        }
        long archiveHighWater = NO_HIGH_WATER;
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(Q_HIGH_WATER)) {
            if (rs.next()) {
                archiveHighWater = rs.getLong(1);
            }
        }
        if (archiveHighWater != NO_HIGH_WATER && archiveHighWater > appliedScn) {
            return false;               // archived backlog ahead: switch would not help the lag
        }
        return archiveHighWater == NO_HIGH_WATER || fileLsn > archiveHighWater;
    }

    /** {@code ALTER SYSTEM SWITCH LOGFILE}: archives the current redo so LogMiner can read it. */
    public void switchArchive(Connection source) throws SQLException {
        try (Statement st = source.createStatement()) {
            st.execute("ALTER SYSTEM SWITCH LOGFILE");
        }
    }

    @Override
    public String name() {
        return "dm";
    }

    @Override
    public void verify(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(Q_VERIFY)) {
            if (!rs.next()) {
                throw new SQLException("Probe returned no row: " + Q_VERIFY);
            }
        } catch (SQLException e) {
            throw new SQLException("DM probe failed (" + Q_VERIFY + "): " + e.getMessage(), e);
        }
    }

    @Override
    public void prepareSession(Connection source) {
        // DM defines no NLS_DATE_FORMAT / NLS_NUMERIC_CHARACTERS session parameters, and
        // its SQL_REDO renders values independently of the session locale (the spike's
        // DATE'…' / TIMESTAMP'…' forms). Nothing to pin.
    }

    @Override
    public long highWaterScn(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(Q_HIGH_WATER)) {
            if (!rs.next()) {
                return NO_HIGH_WATER;
            }
            long nextChange = rs.getLong(1);
            return rs.wasNull() ? NO_HIGH_WATER : nextChange;
        }
    }

    @Override
    public Long liveUpperBoundScn(Connection source) throws SQLException {
        long lsn = currentFileLsn(source);
        return lsn <= 0L ? null : lsn;
    }

    @Override
    public List<String> logfilesCovering(Connection source, long startScn) throws SQLException {
        List<String> logfiles = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        try (PreparedStatement ps = source.prepareStatement(Q_ARCHIVED_LOGS_SINCE)) {
            ps.setLong(1, startScn);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    if (seen.add(MiningDialect.threadSequence(rs.getInt(2), rs.getLong(3)))) {
                        logfiles.add(rs.getString(1));
                    }
                }
            }
        }
        return logfiles;
    }

    @Override
    public void startMining(Connection source, List<String> logfiles, long startScn,
                            long highWaterScn) throws SQLException {
        if (logfiles.isEmpty()) {
            return;
        }
        try (Statement st = source.createStatement()) {
            for (String path : logfiles) {
                try {
                    st.execute("CALL DBMS_LOGMNR.ADD_LOGFILE('" + path.replace("'", "''")
                            + "', " + OPTION_ADD_LOGFILE + ")");
                } catch (SQLException e) {
                    // A V$ARCHIVED_LOG row can outlive the file on disk (manual delete,
                    // archive destination cleanup, or a gap). Name the exact path the
                    // source refused; the classifier treats this as PURGED, not transient.
                    throw new SQLException("LogMiner cannot add archive file '" + path
                            + "' (missing, deleted or not locally accessible on the DM source;"
                            + " check V$ARCHIVED_LOG/NAME and the archive destination): "
                            + e.getMessage(), e);
                }
            }
            // Named arguments are supported on DM8 (measured). Both flags are load-bearing:
            // without DICT_FROM_ONLINE_CATALOG the redo columns come out as "COL 1"…
            // (measured), and without COMMITTED_DATA_ONLY the view carries uncommitted and
            // rolled-back changes.
            try {
                st.execute("CALL DBMS_LOGMNR.START_LOGMNR(startScn => " + startScn
                        + ", endScn => " + highWaterScn
                        + ", options => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG"
                        + " + DBMS_LOGMNR.COMMITTED_DATA_ONLY)");
            } catch (SQLException e) {
                // ORA-01291/ORA-01284 here means the SCN chain between the resume point and
                // the high-water mark is not fully present, even though the files listed by
                // V$ARCHIVED_LOG were accepted by ADD_LOGFILE. This is source retention or a
                // gap, not a decode bug; rebuilding without fixing the chain repeats it.
                throw new SQLException("DM LogMiner cannot start mining at SCN " + startScn
                        + " (archive chain gap between the resume point and SCN "
                        + highWaterScn + "; check V$ARCHIVED_LOG continuity, thread and"
                        + " archive destination): " + e.getMessage(), e);
            }
        }
    }

    @Override
    public void endMining(Connection source) {
        try (Statement st = source.createStatement()) {
            st.execute("CALL DBMS_LOGMNR.END_LOGMNR()");
        } catch (SQLException e) {
            // Ending an already-ended or server-dropped session is benign.
            org.slf4j.LoggerFactory.getLogger(DmLogMinerDialect.class)
                    .debug("END_LOGMNR quiet-failed: {}", e.getMessage());
        }
    }

    @Override
    public String contentsQuery(Connection source) {
        // Inclusive start: DM's resume SCN is a file boundary (MAX(NEXT_CHANGE#)), so the
        // next file's first commit can sit exactly on it. Oracle's "CSCN > ?" would drop
        // that row. Version 0 requests the pre-12c shape — no DM build has SRC_CON_ID.
        // No RS_ID secondary sort: DM's RS_ID is not monotonic within one transaction.
        return LogMinerSession.contentsQuery(0, true, null, false, true, false);
    }

    @Override
    public String contentsQuery(Connection source, LogMinerSession.ContentsFilter filter) {
        // DM DDL rows carry SEG_OWNER=NULL (TABLE_NAME is populated), so keep them past the
        // pushed-down owner predicate; the consumer resolves their owner and files the
        // skipped DDL / invalidates the table binding.
        return LogMinerSession.contentsQuery(0, true, filter, true, true, false);
    }

    @Override
    public boolean waitsForArchives() {
        return true;
    }

    private static final String Q_OLDEST_MINEABLE_SCN =
            "SELECT MIN(FIRST_CHANGE#) FROM V$ARCHIVED_LOG"
                    + " WHERE NAME IS NOT NULL AND NVL(DELETED, 'NO') = 'NO'"
                    + " AND NVL(STATUS, 'A') = 'A'";

    /**
     * DM's {@code V$TRX} has no {@code START_SCN}, but {@code START_LSN} is the
     * transaction-start value used as the SCN in DM's LogMiner views: DM documents
     * {@code V$LOGMNR_CONTENTS.START_SCN} as the transaction's starting LSN, and the
     * measured archive boundaries are on the same counter. It is therefore the precise
     * file-discovery floor for an open transaction — not the oldest retained archive.
     *
     * <p>Null means no open write transaction; read-only transactions carry no DML and do
     * not hold the watermark. DM's LogMiner cursor uses {@code CSCN >= ?} (inclusive), so
     * the caller keeps filtering from the last applied SCN while files are discovered from
     * this start value.
     */
    @Override
    public Long oldestActiveTransactionScn(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT MIN(START_LSN) FROM V$TRX"
                             + " WHERE INS_CNT + DEL_CNT + UPD_CNT > 0")) {
            if (!rs.next()) {
                return null;
            }
            long startLsn = rs.getLong(1);
            return rs.wasNull() ? null : startLsn;
        }
    }

    /**
     * The lowest SCN that the DM log miner can still mine from — the minimum FIRST_CHANGE#
     * of all archived logs. Logs older than this are no longer available and would cause
     * ORA-01284 (file not found) if we tried to mine them.
     *
     * @return the oldest mineable SCN, or null if there are no archived logs yet
     */
    @Override
    public Long oldestMineableScn(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(Q_OLDEST_MINEABLE_SCN)) {
            if (!rs.next()) {
                return null;
            }
            long minFirstChange = rs.getLong(1);
            return rs.wasNull() ? null : minFirstChange;
        }
    }
}
