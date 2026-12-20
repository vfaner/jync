package com.qqmu.jync.service.fanout;

import java.io.Serializable;
import java.util.Map;

/**
 * One normalized CDC event, independent of the source engine's wire format.
 *
 * <p>Row events carry the transaction id and are buffered by the target worker until the
 * matching {@link EventKind#COMMIT}; a DDL event is applied on its own (transactionId is
 * null). Payload maps never contain LOB blobs inline in the production path — the capture
 * side spills oversized values and carries a reference instead — but the PoC keeps the
 * shape simple.
 */
public record ChangeEvent(
        EventKind kind,
        String position,
        String transactionId,
        String schema,
        String table,
        ChangeOperation operation,
        Map<String, Object> row,
        Map<String, Object> oldRow,
        String ddlSql,
        long sourceTimeMillis) implements Serializable {

    public enum EventKind { ROW, COMMIT, DDL }

    public enum ChangeOperation { INSERT, UPDATE, UPSERT, DELETE, TRUNCATE }

    /** Private marker stored in oldRow of a TRUNCATE event for RESTART IDENTITY. */
    private static final String TRUNCATE_RESTART_IDENTITY = "jync.truncate.restartIdentity";

    public static ChangeEvent row(String position, String transactionId, String schema,
                                  String table, ChangeOperation operation,
                                  Map<String, Object> row, Map<String, Object> oldRow,
                                  long sourceTimeMillis) {
        return new ChangeEvent(EventKind.ROW, position, transactionId, schema, table,
                operation, row, oldRow, null, sourceTimeMillis);
    }

    public static ChangeEvent commit(String position, String transactionId,
                                     long sourceTimeMillis) {
        return new ChangeEvent(EventKind.COMMIT, position, transactionId, null, null,
                null, null, null, null, sourceTimeMillis);
    }

    /**
     * A table TRUNCATE. The RESTART IDENTITY flag rides in oldRow (unused by TRUNCATE) so
     * the serialized event keeps its existing shape across in-flight queue entries.
     */
    public static ChangeEvent truncate(String position, String transactionId, String schema,
                                       String table, boolean restartIdentity,
                                       long sourceTimeMillis) {
        return row(position, transactionId, schema, table, ChangeOperation.TRUNCATE,
                Map.of(), restartIdentity
                        ? Map.of(TRUNCATE_RESTART_IDENTITY, Boolean.TRUE) : null,
                sourceTimeMillis);
    }

    /** True when a TRUNCATE event asked the target to reset identity/sequence state. */
    public boolean truncateRestartIdentity() {
        return operation() == ChangeOperation.TRUNCATE && oldRow() != null
                && Boolean.TRUE.equals(oldRow().get(TRUNCATE_RESTART_IDENTITY));
    }

    public static ChangeEvent ddl(String position, String schema, String table, String sql,
                                  long sourceTimeMillis) {
        return new ChangeEvent(EventKind.DDL, position, null, schema, table, null,
                null, null, sql, sourceTimeMillis);
    }
}
