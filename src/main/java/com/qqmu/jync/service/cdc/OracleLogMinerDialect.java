package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import lombok.extern.slf4j.Slf4j;

/**
 * Oracle's LogMiner dialect: archived logs plus the CURRENT online members, bounded by
 * {@code V$DATABASE.CURRENT_SCN}.
 *
 * <p>The open sequence here is the one measured in v1.6.0 on gvenzl/oracle-free:23 —
 * read the high-water SCN, collect one file per (thread, sequence), ADD_LOGFILE each with
 * NEW on the first, START_LOGMNR with START_SCN/END_SCN and the dictionary and
 * committed-only flags.
 */
@Slf4j
public final class OracleLogMinerDialect implements MiningDialect {

    public static final OracleLogMinerDialect INSTANCE = new OracleLogMinerDialect();

    /** Capability probe: DM's V$DATABASE has no CURRENT_SCN column. */
    static final String Q_VERIFY = "SELECT CURRENT_SCN FROM V$DATABASE";

    private OracleLogMinerDialect() {
    }

    @Override
    public String name() {
        return "oracle";
    }

    @Override
    public void verify(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(Q_VERIFY)) {
            rs.next();
        }
    }

    @Override
    public void prepareSession(Connection source) throws SQLException {
        pinLocaleIndependentNls(source);
    }

    @Override
    public Long liveUpperBoundScn(Connection source) {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER FROM DUAL")) {
            if (!rs.next()) {
                return null;
            }
            long scn = rs.getLong(1);
            return rs.wasNull() ? null : scn;
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read a live SCN upper bound ({}); keeping the conservative"
                    + " floor-clear rule", e.getMessage());
            return null;
        }
    }

    @Override
    public long highWaterScn(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(Q_VERIFY)) {
            if (!rs.next()) {
                throw new SQLException("Could not read CURRENT_SCN from V$DATABASE");
            }
            return rs.getLong(1);
        }
    }

    /**
     * One archived or CURRENT online redo file with its SCN span. {@code nextChange} is
     * exclusive; the online CURRENT group extends to {@link Long#MAX_VALUE} because its
     * upper bound is the live high-water, not a fixed archived value.
     */
    private record ArchiveSpan(String name, int thread, long sequence, long firstChange,
                               long nextChange, int destId, int group) {
    }

    /**
     * Whether an archived log or the CURRENT online group actually contains the anchor
     * SCN. The floor check alone only proves that some older log exists; a gap or a
     * resetlogs incarnation can leave the anchor itself uncovered while the floor is
     * lower, which is exactly the ORA-01291 case.
     */
    @Override
    public boolean archiveCovers(Connection source, long scn) throws SQLException {
        String sql = "SELECT COUNT(*) FROM ("
                + "SELECT 1 FROM V$ARCHIVED_LOG WHERE DELETED = 'NO' AND NAME IS NOT NULL"
                + " AND NVL(STANDBY_DEST, 'NO') = 'NO' AND NVL(STATUS, 'A') = 'A'"
                + " AND NVL(RESETLOGS_CHANGE#, 0) ="
                + " NVL((SELECT RESETLOGS_CHANGE# FROM V$DATABASE), 0)"
                + " AND FIRST_CHANGE# <= " + scn + " AND NEXT_CHANGE# > " + scn
                + " UNION ALL "
                + "SELECT 1 FROM V$LOG WHERE STATUS = 'CURRENT' AND FIRST_CHANGE# <= " + scn
                + " AND NVL((SELECT RESETLOGS_CHANGE# FROM V$DATABASE), 0) <= " + scn
                + " AND (SELECT CURRENT_SCN FROM V$DATABASE) >= " + scn
                + ")";
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() && rs.getLong(1) > 0L;
        }
    }

    /**
     * Oldest open transaction. Oracle's V$TRANSACTION carries START_SCN; the mining
     * account normally reads it through SELECT_CATALOG_ROLE.
     */
    @Override
    public Long oldestActiveTransactionScn(Connection source) throws SQLException {
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT MIN(START_SCN) FROM V$TRANSACTION"
                             + " WHERE USED_UBLK > 0 OR USED_UREC > 0")) {
            if (!rs.next()) {
                return null;
            }
            long scn = rs.getLong(1);
            return rs.wasNull() ? null : scn;
        }
    }

    /**
     * Oracle narrows the open-transaction floor to transactions holding a TM lock on a
     * table in the project's selection: an unrelated long transaction in another schema
     * should not pull the mining start back across archive rotations and get the project
     * parked after RMAN deletes those files. On any query/permission failure, including an
     * IN list above Oracle's expression budget, fall back to the all-transactions query so
     * safety never depends on this optimization.
     */
    @Override
    public Long oldestActiveTransactionScn(Connection source,
                                           LogMinerSession.ContentsFilter filter)
            throws SQLException {
        if (filter == null || filter.ownerUpper == null) {
            return oldestActiveTransactionScn(source);
        }
        if (filter.rowTablesUpper != null && filter.rowTablesUpper.isEmpty()) {
            // Explicit empty selection: no tracked table can carry DML to replay.
            return null;
        }
        List<String> tables = filter.tablesUpper;
        if (tables.isEmpty() && filter.rowTablesUpper != null
                && filter.rowTablesUpper.size() <= LogMinerSession.MAX_IN_LIST_CHUNK) {
            tables = List.copyOf(filter.rowTablesUpper);
        }
        if (tables.isEmpty() || tables.size() > LogMinerSession.MAX_IN_LIST_CHUNK) {
            return oldestActiveTransactionScn(source);
        }
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < tables.size(); i++) {
            if (i > 0) {
                placeholders.append(',');
            }
            placeholders.append('?');
        }
        String sql = "SELECT MIN(T.START_SCN) FROM V$TRANSACTION T"
                + " WHERE (T.USED_UBLK > 0 OR T.USED_UREC > 0)"
                + " AND EXISTS (SELECT 1 FROM V$LOCK L"
                + " JOIN V$SESSION S ON S.SID = L.SID"
                + " JOIN ALL_OBJECTS O ON O.OBJECT_ID = L.ID1"
                + " WHERE S.SADDR = T.SES_ADDR AND L.TYPE = 'TM'"
                + " AND O.OWNER = ? AND O.OBJECT_NAME IN (" + placeholders + "))";
        try (PreparedStatement ps = source.prepareStatement(sql)) {
            ps.setString(1, filter.ownerUpper);
            int index = 2;
            for (String table : tables) {
                ps.setString(index++, table);
            }
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                long scn = rs.getLong(1);
                return rs.wasNull() ? null : scn;
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not narrow V$TRANSACTION to tracked tables ({}); using all"
                    + " open transactions as the file floor", e.getMessage());
            return oldestActiveTransactionScn(source);
        }
    }

    private List<ArchiveSpan> readArchivedSpans(Connection source, long startScn,
                                                 long highWaterScn) throws SQLException {
        List<ArchiveSpan> out = new ArrayList<>();
        try (PreparedStatement ps = source.prepareStatement(LogMinerSession.Q_ARCHIVED_LOGS_SINCE)) {
            ps.setLong(1, startScn);
            ps.setLong(2, highWaterScn);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    if (name == null || name.isBlank()) {
                        continue;
                    }
                    int thread = rs.getInt(2);
                    long sequence = rs.getLong(3);
                    long first = rs.getLong(4);
                    long next = rs.getLong(5);
                    int dest = rs.getInt(6);
                    if (next <= first) {
                        // Malformed/stale metadata cannot establish a chain; leaving it
                        // out makes validation report the exact uncovered SCN.
                        log.debug("Ignoring archived log {} with invalid SCN span {}..{}",
                                name, first, next);
                        continue;
                    }
                    out.add(new ArchiveSpan(name, thread, sequence, first, next, dest, 0));
                }
            }
        }
        return out;
    }

    private List<ArchiveSpan> readCurrentRedoSpans(Connection source) throws SQLException {
        List<ArchiveSpan> out = new ArrayList<>();
        try (Statement st = source.createStatement();
             ResultSet rs = st.executeQuery(LogMinerSession.Q_CURRENT_REDO_MEMBERS)) {
            while (rs.next()) {
                int group = rs.getInt(1);
                String member = rs.getString(2);
                if (member == null || member.isBlank()) {
                    continue;
                }
                out.add(new ArchiveSpan(member, rs.getInt(3), rs.getLong(4), rs.getLong(5),
                        Long.MAX_VALUE, 0, group));
            }
        }
        return out;
    }

    /**
     * Selection order is archive first (ordered by FIRST_CHANGE#, DEST_ID) and one file per
     * thread+sequence, then one member per CURRENT group whose sequence is not archived yet.
     * LogMiner rejects duplicate (thread, sequence) identities with ORA-01289.
     */
    private List<ArchiveSpan> selectSpans(List<ArchiveSpan> archived, List<ArchiveSpan> redo) {
        List<ArchiveSpan> selected = new ArrayList<>();
        Set<String> addedSequences = new HashSet<>();
        for (ArchiveSpan span : archived) {
            if (addedSequences.add(MiningDialect.threadSequence(span.thread(), span.sequence()))) {
                selected.add(span);
            }
        }
        Set<Integer> archivedGroups = new HashSet<>();
        for (ArchiveSpan span : redo) {
            if (archivedGroups.add(span.group())
                    && addedSequences.add(MiningDialect.threadSequence(span.thread(), span.sequence()))) {
                selected.add(span);
            }
        }
        return selected;
    }

    @Override
    public List<String> logfilesCovering(Connection source, long startScn) throws SQLException {
        List<ArchiveSpan> selected = selectSpans(
                readArchivedSpans(source, startScn, Long.MAX_VALUE),
                readCurrentRedoSpans(source));
        List<String> logfiles = new ArrayList<>(selected.size());
        for (ArchiveSpan span : selected) {
            logfiles.add(span.name());
        }
        return logfiles;
    }

    @Override
    public MiningDialect.ArchiveSelection selectArchiveLogs(Connection source, long startScn,
                                                            long highWaterScn)
            throws SQLException {
        List<ArchiveSpan> selected = selectSpans(
                readArchivedSpans(source, startScn, highWaterScn),
                readCurrentRedoSpans(source));
        validateContinuousCoverage(selected, startScn, highWaterScn);
        List<String> logfiles = new ArrayList<>(selected.size());
        for (ArchiveSpan span : selected) {
            logfiles.add(span.name());
        }
        return new MiningDialect.ArchiveSelection(logfiles);
    }

    /**
     * Every thread present in the selection must cover the whole requested SCN range
     * without a hole. Oracle LogMiner validates the chain only inside START_LOGMNR and
     * reports the unhelpful "ORA-01291: missing logfile"; doing the same walk here gives
     * the operator the exact thread/sequence/SCN and turns it into a clear PURGED verdict.
     */
    private void validateContinuousCoverage(List<ArchiveSpan> selected, long startScn,
                                            long highWaterScn)
            throws LogMinerSession.ArchiveCoverageException {
        if (selected.isEmpty()) {
            return; // caller reports the existing "no logs cover" message
        }
        Map<Integer, List<ArchiveSpan>> byThread = new LinkedHashMap<>();
        for (ArchiveSpan span : selected) {
            byThread.computeIfAbsent(span.thread(), ignored -> new ArrayList<>()).add(span);
        }
        Long oldestContinuous = oldestContinuousFloor(selected);
        for (Map.Entry<Integer, List<ArchiveSpan>> entry : byThread.entrySet()) {
            int thread = entry.getKey();
            List<ArchiveSpan> spans = entry.getValue();
            boolean hasCurrentRedo = false;
            for (ArchiveSpan span : spans) {
                if (span.nextChange() == Long.MAX_VALUE) {
                    hasCurrentRedo = true;
                    break;
                }
            }
            long cursor = startScn;
            while (cursor < highWaterScn) {
                ArchiveSpan covered = null;
                for (ArchiveSpan span : spans) {
                    if (span.firstChange() <= cursor && span.nextChange() > cursor
                            && (covered == null || span.nextChange() > covered.nextChange())) {
                        covered = span;
                    }
                }
                if (covered == null) {
                    ArchiveSpan next = null;
                    for (ArchiveSpan span : spans) {
                        if (span.firstChange() > cursor
                                && (next == null || span.firstChange() < next.firstChange())) {
                            next = span;
                        }
                    }
                    if (!hasCurrentRedo && next == null) {
                        // RAC/threaded redo: a thread disabled or removed after its last
                        // archived log has no CURRENT online group and legitimately stops
                        // producing redo before current high-water. Its chain is complete
                        // through the last archived span; requiring it to reach high-water
                        // would falsely park the whole project as PURGED.
                        break;
                    }
                    String gap = next == null
                            ? "no further archived or online redo log in the requested range"
                            : "next available log (sequence " + next.sequence()
                                    + ") starts at SCN " + next.firstChange();
                    String message = "No archived or online redo logs cover SCN " + cursor
                            + " between mining start SCN " + startScn
                            + " and current SCN " + highWaterScn
                            + " (thread " + thread + ": " + gap
                            + "; oldest continuous redo starts at SCN "
                            + (oldestContinuous == null ? "unknown" : oldestContinuous)
                            + "). Check V$ARCHIVED_LOG continuity, RMAN retention and"
                            + " resetlogs incarnation; archive gap or deleted file";
                    throw new LogMinerSession.ArchiveCoverageException(message, startScn,
                            cursor, oldestContinuous);
                }
                if (covered.nextChange() == Long.MAX_VALUE) {
                    break;
                }
                cursor = covered.nextChange();
            }
        }
    }

    /**
     * The earliest SCN from which redo is continuously available through the newest file
     * for every thread present. Starting from the newest span and walking backwards stops
     * at the last hole, so the number reflects what can really be mined rather than the
     * minimum FIRST_CHANGE# of a stale archive from before a gap.
     */
    private Long oldestContinuousFloor(List<ArchiveSpan> spans) {
        if (spans.isEmpty()) {
            return null;
        }
        Map<Integer, List<ArchiveSpan>> byThread = new LinkedHashMap<>();
        for (ArchiveSpan span : spans) {
            byThread.computeIfAbsent(span.thread(), ignored -> new ArrayList<>()).add(span);
        }
        Long floor = null;
        for (List<ArchiveSpan> threadSpans : byThread.values()) {
            threadSpans.sort((a, b) -> {
                int byFirst = Long.compare(a.firstChange(), b.firstChange());
                if (byFirst != 0) {
                    return byFirst;
                }
                return Long.compare(b.nextChange(), a.nextChange());
            });
            long chainStart = threadSpans.get(threadSpans.size() - 1).firstChange();
            for (int i = threadSpans.size() - 2; i >= 0; i--) {
                ArchiveSpan previous = threadSpans.get(i);
                if (previous.nextChange() >= chainStart) {
                    chainStart = Math.min(chainStart, previous.firstChange());
                } else {
                    break;
                }
            }
            floor = floor == null ? chainStart : Math.max(floor, chainStart);
        }
        return floor;
    }

    @Override
    public Long oldestMineableScn(Connection source) throws SQLException {
        List<ArchiveSpan> all = new ArrayList<>(readArchivedSpans(source, 0L, Long.MAX_VALUE));
        all.addAll(readCurrentRedoSpans(source));
        return oldestContinuousFloor(selectSpans(all, List.of()));
    }

    @Override
    public void startMining(Connection source, List<String> logfiles, long startScn,
                            long highWaterScn) throws SQLException {
        try (Statement st = source.createStatement()) {
            boolean first = true;
            for (String path : logfiles) {
                String flag = first ? "DBMS_LOGMNR.NEW" : "DBMS_LOGMNR.ADDFILE";
                // H5: escape single quotes in the logfile path. Oracle-managed / Windows
                // paths can contain apostrophes (rare, but a single bad path used to
                // break the whole PL/SQL block with a syntax error).
                String safePath = path.replace("'", "''");
                try {
                    st.execute("BEGIN DBMS_LOGMNR.ADD_LOGFILE(logfilename => '" + safePath + "',"
                            + " options => " + flag + "); END;");
                } catch (SQLException e) {
                    // Name the exact file the source refused. Raw ORA-01291 does not say
                    // whether the archive was deleted, is on a standby/remote destination, or
                    // is otherwise unreadable; this is always a source archive problem.
                    throw new SQLException("LogMiner cannot add archive file '" + path
                            + "' (missing, deleted or not locally accessible on the source)"
                            + " — restore the archive/retention or rebuild after fixing it", e);
                }
                first = false;
            }
            // SCNs are numeric; inline substitution is injection-free (setLong would
            // also work, but BEGIN ...; blocks don't accept binds for scalar args).
            st.execute("BEGIN DBMS_LOGMNR.START_LOGMNR(startScn => " + startScn + ","
                    + " endScn => " + highWaterScn + ","
                    + " options => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG"
                    + " + DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;");
        }
    }

    @Override
    public void endMining(Connection source) {
        try (Statement st = source.createStatement()) {
            st.execute("BEGIN DBMS_LOGMNR.END_LOGMNR; END;");
        } catch (SQLException e) {
            // Ending an already-ended or server-dropped session is benign; the connection
            // itself returns to the pool via the consumer's finally block.
            log.debug("END_LOGMNR quiet-failed: {}", e.getMessage());
        }
    }

    @Override
    public String contentsQuery(Connection source) throws SQLException {
        return LogMinerSession.contentsQuery(source.getMetaData().getDatabaseMajorVersion());
    }

    @Override
    public String contentsQuery(Connection source, LogMinerSession.ContentsFilter filter)
            throws SQLException {
        return LogMinerSession.contentsQuery(
                source.getMetaData().getDatabaseMajorVersion(), false, filter);
    }

    @Override
    public boolean waitsForArchives() {
        return false;
    }

    /**
     * Pins the mining session's NLS to values that do not depend on the server's locale.
     *
     * <p>LogMiner renders {@code V$LOGMNR_CONTENTS.SQL_REDO} — every temporal and numeric
     * literal in the redo text — using the <em>mining session's</em> NLS settings, not the
     * settings of the session that wrote the change. On a Chinese-locale server that turns a
     * TIMESTAMP update into
     * {@code TO_TIMESTAMP('04-3月 -27 05.06.07.123456 上午')}, which no target outside the same
     * locale can parse: measured against openGauss 5.0 the apply fails with
     * {@code invalid input syntax for type timestamp}, and the consumer parks the project in
     * ERROR — the increment stops permanently on the first temporal column. The numeric
     * characters matter for the same reason ({@code 1,5} instead of {@code 1.5}).
     *
     * <p>The connection comes from the shared source pool, so these settings outlive the
     * mining session on that physical connection until it is borrowed again. They are
     * deliberately not restored: restoring needs the previous values from
     * {@code V$NLS_PARAMETERS} (a privilege the mining account may not have) plus a round
     * trip on the close path of every poll cycle, and nothing else in the pipeline depends
     * on session NLS — rows are read through typed JDBC getters and written through binds,
     * never through locale-formatted string literals. Revisit if a source-side query ever
     * starts comparing dates or numbers as text on the same pool.
     */
    private static void pinLocaleIndependentNls(Connection source) throws SQLException {
        List<String> settings = List.of(
                "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'",
                "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'",
                "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'",
                "ALTER SESSION SET NLS_DATE_LANGUAGE = 'AMERICAN'",
                "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
        try (Statement st = source.createStatement()) {
            for (String setting : settings) {
                st.execute(setting);
            }
        }
    }
}
