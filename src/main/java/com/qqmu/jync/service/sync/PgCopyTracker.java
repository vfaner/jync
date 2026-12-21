package com.qqmu.jync.service.sync;

import java.sql.SQLException;
import java.util.List;

/** Common contract for streaming COPY boundary trackers (CSV and binary formats). */
interface PgCopyTracker {

    void feed(byte[] data, int length) throws SQLException;

    void finish() throws SQLException;

    long rows();

    List<Object> lastPk() throws SQLException;
}
