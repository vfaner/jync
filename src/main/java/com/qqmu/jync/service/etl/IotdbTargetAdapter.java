package com.qqmu.jync.service.etl;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;
import com.qqmu.jync.service.lob.LobBinder;

/**
 * Apache IoTDB table-model ETL target rules.
 *
 * <p>The shared ETL writer already supplies batching and the plain INSERT statement. IoTDB's
 * table model still needs target-side boundaries:
 *
 * <ul>
 *   <li>Only APPEND is exposed in this integration. UPSERT and the overwrite modes delete or
 *       match existing rows and are deliberately left for a later increment.</li>
 *   <li>Jync never creates a table: the IoTDB TIME/TAG/FIELD DDL is not relational. A missing
 *       target must be created by the operator or by the pre-SQL, and the runner rechecks it
 *       after the pre-SQL before writing.</li>
 *   <li>The 2.0.10 driver reports every selected column as non-writable even though the table
 *       accepts INSERTs, so its column probe must ignore {@code isWritable}/{@code isAutoIncrement}.</li>
 *   <li>The driver's PreparedStatement only carries milliseconds in {@code setTimestamp}; a
 *       server with us/ns precision is rejected by the same check the source uses.</li>
 * </ul>
 *
 * <p>Value-binding adaptations live in {@link com.qqmu.jync.service.converter.IotdbDialect}
 * and {@code JdbcRowMapper} because every JDBC writer shares that binder.
 */
final class IotdbTargetAdapter {

    /**
     * Parameter ceiling for one multi-row INSERT. The 2.0.10 driver handles 2,000 rows x 13
     * columns in one prepared statement; this leaves headroom under that measured shape while
     * keeping wide tables from producing an unbounded SQL string. Segments are simply split
     * into fewer rows when a table is wider.
     */
    private static final int MAX_SEGMENT_PARAMETERS = 20_000;

    private IotdbTargetAdapter() {
    }

    static boolean supportsWriteMode(EtlWriteMode mode) {
        return mode == EtlWriteMode.APPEND;
    }

    static void requireSupportedWriteMode(EtlWriteMode mode) {
        if (!supportsWriteMode(mode)) {
            throw new IllegalArgumentException("error.etl.iotdb.writeMode");
        }
    }

    /**
     * Whether the target driver's {@code isWritable}/{@code isAutoIncrement} flags can be
     * trusted. IoTDB's driver reports every selected column as read-only.
     */
    static boolean trustsColumnWritableFlag(DatabaseType targetType) {
        return targetType != DatabaseType.IOTDB;
    }

    static void requireMillisecondPrecision(Connection target) throws SQLException {
        IotdbJdbcSupport.requireMillisecondPrecision(target);
    }

    /** Rows per IoTDB INSERT segment for the configured bulk limit and written width. */
    static int segmentRowLimit(int configuredRows, int columnCount) {
        return Math.max(1, Math.min(configuredRows,
                MAX_SEGMENT_PARAMETERS / Math.max(1, columnCount)));
    }

    /**
     * Writes one APPEND segment as a single multi-row prepared INSERT and clears the buffer.
     *
     * <p>The generic ETL path adds one prepared SQL string per row and calls
     * {@code executeBatch}. IoTDB's 2.0.10 driver sends such a batch as one RPC containing N
     * separate SQL statements; a probe of 2,000 rows measured about 1.4 s versus about 0.12 s
     * for one multi-row prepared INSERT, so this target uses the latter. Parameter binding is
     * still the shared typed per-value path, so the driver's setter constraints stay in one
     * place.
     */
    static void insertSegment(Connection target, String targetName, List<String> columns,
                              List<Integer> writeTypes, boolean[] blobFlags, SqlDialect dialect,
                              LobBinder.Tracker lobTracker, List<Object[]> rows,
                              Integer timeoutSeconds) throws SQLException {
        if (rows.isEmpty()) {
            return;
        }
        String placeholders = "(" + String.join(", ",
                Collections.nCopies(Math.max(1, columns.size()), "?")) + ")";
        String sql = "INSERT INTO " + targetName + " (" + String.join(", ", columns)
                + ") VALUES " + String.join(", ", Collections.nCopies(rows.size(), placeholders));
        try (PreparedStatement statement = target.prepareStatement(sql)) {
            if (timeoutSeconds != null && timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            int width = columns.size();
            int firstParameter = 1;
            for (Object[] row : rows) {
                EtlRunner.bindRow(statement, firstParameter, writeTypes, row, dialect,
                        lobTracker, blobFlags);
                firstParameter += width;
            }
            statement.executeUpdate();
        } finally {
            rows.clear();
        }
    }
}
