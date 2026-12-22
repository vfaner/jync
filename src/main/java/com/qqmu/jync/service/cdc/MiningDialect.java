package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * One LogMiner implementation's discovery and command dialect.
 *
 * <p>{@link LogMinerSession} owns what is genuinely shared — the V$LOGMNR_CONTENTS cursor,
 * RS_ID continuation merging, the batch cap, END_LOGMNR on close. Everything a vendor
 * actually does differently lives here: which catalog says how far the redo goes, which
 * files can be mined at all, how the package is invoked, and what session settings the
 * mining session needs.
 *
 * <p>Measured differences (docs/dm-logminer-spike.md):
 * <ul>
 *   <li>Oracle can add the CURRENT online redo member; DM cannot ({@code [-4546] File open
 *       failure}) and can only mine archived files;</li>
 *   <li>Oracle reports the high-water mark as {@code V$DATABASE.CURRENT_SCN}; DM has no
 *       such column and the newest archived file's {@code NEXT_CHANGE#} is the ceiling;</li>
 *   <li>{@code ADD_LOGFILE}'s option means "add" (1) on DM where 2 means <em>remove</em>,
 *       so Oracle's NEW/ADDFILE constants cannot be reused;</li>
 *   <li>Oracle needs locale-independent NLS pinned before mining; DM has no such settings.</li>
 * </ul>
 */
public interface MiningDialect {

    /** Short name for logs and diagnostics. */
    String name();

    /**
     * Cheap capability probe: succeeds only when this source really speaks the dialect.
     * Used to pick a dialect in {@link MiningDialects}, never to guess from a product name.
     */
    void verify(Connection source) throws SQLException;

    /** Session settings the mining connection needs before anything else runs. */
    void prepareSession(Connection source) throws SQLException;

    /** Upper SCN bound of this mining session — where the next cycle resumes from. */
    long highWaterScn(Connection source) throws SQLException;

    /** Log files covering {@code (startScn, highWaterScn]}, in mining order. */
    List<String> logfilesCovering(Connection source, long startScn) throws SQLException;

    /** Result of archive discovery: the files to hand to ADD_LOGFILE, in mining order. */
    record ArchiveSelection(List<String> logfiles) {
        public ArchiveSelection {
            logfiles = logfiles == null ? List.of() : List.copyOf(logfiles);
        }
    }

    /**
     * Discovers the log files for one mining cycle and, on dialects that can inspect
     * per-file SCN metadata, validates that the chain actually covers
     * {@code [startScn, highWaterScn]}. Defaults to {@link #logfilesCovering} so dialects
     * without the richer catalog (DM) keep their existing discovery path.
     */
    default ArchiveSelection selectArchiveLogs(Connection source, long startScn,
                                               long highWaterScn) throws SQLException {
        return new ArchiveSelection(logfilesCovering(source, startScn));
    }

    /** Issues ADD_LOGFILE for each path, then START_LOGMNR for the range. */
    void startMining(Connection source, List<String> logfiles, long startScn,
                     long highWaterScn) throws SQLException;

    /** Ends the mining session; failures are logged, never propagated. */
    void endMining(Connection source);

    /** The V$LOGMNR_CONTENTS query for this source. */
    String contentsQuery(Connection source) throws SQLException;

    /**
     * The cursor query narrowed to the project's owner/table selection. Dialects that keep
     * the base query are still correct; the consumer's Java-side table gate remains.
     */
    default String contentsQuery(Connection source, LogMinerSession.ContentsFilter filter)
            throws SQLException {
        return contentsQuery(source);
    }

    /**
     * Start SCN of the oldest still-open transaction, or null when there is none. A
     * transaction that started before the resume SCN but has not committed is absent from
     * COMMITTED_DATA_ONLY; the session widens its FILE discovery floor to the transaction
     * start while keeping the applied row filter unchanged. Oracle reads
     * {@code V$TRANSACTION.START_SCN}; DM reads {@code V$TRX.START_LSN}, the transaction
     * start value DM uses as SCN in its LogMiner views. A dialect that does not override
     * returns null and gets no protection (null also means "no open transaction" for the
     * real implementations).
     */
    default Long oldestActiveTransactionScn(Connection source) throws SQLException {
        return null;
    }

    /**
     * As above, narrowed to transactions that could affect the project's selected tables.
     * Oracle uses the pushed-down table filter to ignore unrelated long-running
     * transactions; dialects that cannot narrow fall back to the unfiltered query.
     */
    default Long oldestActiveTransactionScn(Connection source,
                                            LogMinerSession.ContentsFilter filter)
            throws SQLException {
        return oldestActiveTransactionScn(source);
    }

    /**
     * The lowest SCN the source can still mine from, or null when this dialect cannot say.
     *
     * <p>Diagnostics only — nothing here decides whether to mine. Oracle answers with the
     * earliest SCN from which archived logs and the CURRENT online group form a continuous
     * chain through the newest redo (walking back stops at the last archive gap), so a stale
     * pre-gap log cannot hide a retention hole. DM returns null: it
     * mines archived files only and treats "none yet" as a normal poll (see
     * {@link #waitsForArchives()}), so an empty/nonexistent floor there means "not yet",
     * not "purged".
     */
    default Long oldestMineableScn(Connection source) throws SQLException {
        return null;
    }

    /**
     * Whether the source can still produce redo for this SCN. Dialects that cannot answer
     * return true (do not turn a missing diagnostic into a failed baseline).
     */
    default boolean archiveCovers(Connection source, long scn) throws SQLException {
        return true;
    }

    /**
     * Whether an empty log list is a normal state to wait in rather than a
     * misconfiguration. False on Oracle (an ARCHIVELOG database always has files covering
     * the current SCN, so an empty list means purged logs or ARCHIVELOG off). True on DM,
     * which cannot mine anything until the current redo file is archived: right after
     * archiving is enabled there is nothing to mine and the cycle should just poll again.
     */
    boolean waitsForArchives();

    /**
     * Identity LogMiner deduplicates log files by (thread number + log sequence), not by
     * path, and rejects a repeat with ORA-01289. Shared by every dialect's discovery step.
     */
    static String threadSequence(int thread, long sequence) {
        return thread + ":" + sequence;
    }

    /**
     * A live upper bound on any commit SCN that happened before the caller's active
     * transaction snapshot, or null when this dialect cannot provide one. Used to prove
     * that clearing a persisted resume floor is safe: the mined high-water must cover it.
     */
    default Long liveUpperBoundScn(Connection source) throws SQLException {
        return null;
    }
}
