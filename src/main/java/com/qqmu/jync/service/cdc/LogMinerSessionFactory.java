package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Opens one LogMiner mining session on demand (v1.6.0).
 *
 * <p>A session is the ADD_LOGFILE + START_LOGMNR + cursor bundle for a contiguous redo range
 * starting at {@code startScn}. The consumer opens a fresh session per drain cycle: archived
 * logs age out, online redo switches, and a session whose logfiles vanished mid-mine raises
 * ORA-01291 (PURGED) which the consumer classifies fatally.
 */
@FunctionalInterface
public interface LogMinerSessionFactory {

    /**
     * Mines every change with {@code CSCN > startScn} visible to the source connection.
     * The caller owns {@code source} and closes it with the session (the session closes
     * END_LOGMNR quietly; the connection itself is returned to the pool by the consumer).
     */
    LogMinerSession open(Connection source, long startScn, int batchSize) throws SQLException;

    /**
     * Production form: query open transactions on the project's source (PDB) connection,
     * not on the CDB$ROOT mining connection. Test factories may keep the 3-argument form.
     */
    default LogMinerSession open(Connection source, Connection activeTransactionSource,
                                 long startScn, int batchSize) throws SQLException {
        return open(source, startScn, batchSize);
    }

    /** Adds the persisted file-discovery floor used while an open transaction spans polls. */
    default LogMinerSession open(Connection source, Connection activeTransactionSource,
                                 long startScn, int batchSize, Long resumeFloorScn)
            throws SQLException {
        return open(source, activeTransactionSource, startScn, batchSize);
    }

    /**
     * Production form with the owner/table filter pushed into V$LOGMNR_CONTENTS. Test
     * factories may keep the shorter overload; the Java-side table gate still applies.
     */
    default LogMinerSession open(Connection source, Connection activeTransactionSource,
                                 long startScn, int batchSize, Long resumeFloorScn,
                                 LogMinerSession.ContentsFilter filter)
            throws SQLException {
        return open(source, activeTransactionSource, startScn, batchSize, resumeFloorScn);
    }
}
