package com.qqmu.jync.service.cdc;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.qqmu.jync.service.cdc.YStreamEvent.Kind;
import com.qqmu.jync.service.cdc.YStreamEvent.Operation;
import com.qqmu.jync.service.cdc.YStreamPositionCodec.YStreamPosition;
import com.sics.ystream.YstreamClientBoot;
import com.sics.ystream.exception.YstreamSqlException;
import com.sics.ystream.exception.YstreamUnsupportedOperationException;
import com.sics.ystream.metadata.TableId;
import com.sics.ystream.result.DmlType;
import com.sics.ystream.result.LcrType;
import com.sics.ystream.result.XactType;
import com.sics.ystream.result.YstreamChunkInterface;
import com.sics.ystream.result.YstreamColumn;
import com.sics.ystream.result.YstreamColumns;
import com.sics.ystream.result.YstreamDdlInterface;
import com.sics.ystream.result.YstreamDmlInterface;
import com.sics.ystream.result.YstreamLcrInterface;
import com.sics.ystream.result.YstreamXactInterface;
import com.sics.ystream.result.YstreamXactRollbackToSavepoint;
import com.sics.ystream.result.YstreamXactSavepoint;

import lombok.extern.slf4j.Slf4j;

/**
 * The real {@link YStreamClientAdapter}: wraps one open {@code YstreamClientBoot} and
 * translates its LCRs into {@link YStreamEvent}s.
 *
 * <p>{@code YstreamClientBoot.getClient()} builds a fresh client per call (verified in the
 * jar: it is a factory, not a singleton), so one consumer per project holds its own
 * connection — two YStream projects in one JVM do not share state.
 */
@Slf4j
final class YstreamLcrAdapter implements YStreamClientAdapter {

    private final YstreamClientBoot<YstreamLcrInterface> client;
    /** Optional table gate; false skips the expensive column-map conversion. */
    private volatile java.util.function.BiPredicate<String, String> tableFilter;

    YstreamLcrAdapter(YstreamClientBoot<YstreamLcrInterface> client) {
        this.client = client;
    }

    void setTableFilter(java.util.function.BiPredicate<String, String> filter) {
        this.tableFilter = filter;
    }

    @Override
    public YStreamEvent next() throws Exception {
        YstreamLcrInterface lcr = client.next();
        return lcr == null ? null : toEvent(lcr, tableFilter);
    }

    @Override
    public void setAppliedPosition(YStreamPosition position) {
        client.setAppliedPosition(YStreamClientFactory.toClientPosition(position));
    }

    @Override
    public void close() {
        try {
            client.close();
        } catch (RuntimeException e) {
            // Teardown must never mask the failure that made the consumer stop.
            log.debug("Closing the YStream client failed: {}", e.toString());
        }
    }

    /**
     * Translates one LCR. Package-private and static so the mapping is unit-testable on
     * its own (the consumer never sees the library's types).
     *
     * <p>A column value the library cannot decode is deterministic — the same LCR decodes
     * the same way on every replay — so it is reported as a blocked stream rather than a
     * transient read failure that would retry the same row forever.
     */
    static YStreamEvent toEvent(YstreamLcrInterface lcr) {
        return toEvent(lcr, null);
    }

    static YStreamEvent toEvent(YstreamLcrInterface lcr,
                                java.util.function.BiPredicate<String, String> tableFilter) {
        if (lcr == null) {
            return null;
        }
        try {
            return translate(lcr, tableFilter);
        } catch (YstreamSqlException e) {
            throw YStreamFatalException.blocked(
                    "a column value of the stream could not be decoded", e);
        }
    }

    private static YStreamEvent translate(YstreamLcrInterface lcr,
                                          java.util.function.BiPredicate<String, String> tableFilter)
            throws YstreamSqlException {
        YStreamPosition position = positionOf(lcr);
        LcrType type = lcr.getLcrType();
        if (type == null) {
            return new YStreamEvent(Kind.IGNORED, null, null, null, null, null, false, position);
        }
        switch (type) {
            case YSTREAM_XACT: {
                YstreamXactInterface xact = (YstreamXactInterface) lcr;
                Kind kind = xactKind(xact.getXactType());
                // SAVEPOINT / ROLLBACK 携带 SSN：回滚要按 SSN 匹配到具体 savepoint，不能恒取
                // 最近一个（否则回滚到非最近 savepoint 会复活已回滚的行）。
                // instanceof 而非硬转：只有这两个具体类型才携带 SSN，其它实现（含测试
                // 替身）退回无名回滚，kind 保持不变。
                if (kind == Kind.XACT_SAVEPOINT && xact instanceof YstreamXactSavepoint savepoint) {
                    return YStreamEvent.savepoint(savepoint.getSsn(), position);
                }
                if (kind == Kind.XACT_ROLLBACK_TO_SAVEPOINT
                        && xact instanceof YstreamXactRollbackToSavepoint rollback) {
                    return YStreamEvent.rollbackToSavepoint(rollback.getSsn(), position);
                }
                return YStreamEvent.xact(kind, position);
            }
            case YSTREAM_DML:
                return dmlEvent((YstreamDmlInterface) lcr, position, tableFilter);
            case YSTREAM_DDL: {
                YstreamDdlInterface ddl = (YstreamDdlInterface) lcr;
                TableId table = ddl.getTableId();
                String ddlText = null;
                boolean truncate = false;
                try {
                    ddlText = ddl.getDdlText();
                    truncate = ddl.getDdlType()
                            == com.sics.ystream.result.DdlType.TRUNCATE_TABLE
                            && !ddl.isRecover();
                } catch (RuntimeException ignored) {
                    // A stream/library build that does not expose the DDL payload keeps the
                    // old skip-DDL behaviour.
                }
                return YStreamEvent.ddl(table == null ? null : table.getSchema(),
                        table == null ? null : table.getTable(), position, ddlText, truncate);
            }
            case YSTREAM_CHUNK: {
                TableId table = ((YstreamChunkInterface) lcr).getTableId();
                return YStreamEvent.chunk(table == null ? null : table.getSchema(),
                        table == null ? null : table.getTable(), position);
            }
            default:
                // YSTREAM_METADATA / YSTREAM_SEQ_HWM: table metadata rides along with each
                // DML (the LCR names its own table), and sequence high-water marks have no
                // row to apply.
                return new YStreamEvent(Kind.IGNORED, null, null, null, null, null, false,
                        position);
        }
    }

    /**
     * The LCR's position, or null when the library refuses to give one.
     *
     * <p>Measured on YashanDB 23.4.7.100: a real metadata LCR (the first thing every stream
     * delivers) and every transaction's BEGIN throw {@link YstreamUnsupportedOperationException}
     * from {@code getPosition()} instead of returning null. Letting that escape killed the
     * stream during the first {@code next()} — before a single change was ever delivered —
     * and the consumer reconnected at the same anchor forever.
     */
    private static YStreamPosition positionOf(YstreamLcrInterface lcr) {
        try {
            return YStreamClientFactory.fromClientPosition(lcr.getPosition());
        } catch (YstreamUnsupportedOperationException e) {
            return null;
        }
    }

    private static YStreamEvent dmlEvent(YstreamDmlInterface dml, YStreamPosition position,
                                          java.util.function.BiPredicate<String, String> tableFilter)
            throws YstreamSqlException {
        TableId table = dml.getTableId();
        String schema = table == null ? null : table.getSchema();
        String name = table == null ? null : table.getTable();
        DmlType dmlType = dml.getDmlType();
        if (dmlType == DmlType.CHUNK) {
            return YStreamEvent.chunk(schema, name, position);
        }
        if (dmlType == null) {
            return new YStreamEvent(Kind.IGNORED, null, schema, name, null, null, false,
                    position);
        }
        Operation operation = switch (dmlType) {
            case INSERT -> Operation.INSERT;
            case UPDATE -> Operation.UPDATE;
            case DELETE -> Operation.DELETE;
            default -> null;
        };
        if (tableFilter != null && !tableFilter.test(schema, name)) {
            // A table left in the source service after it was unselected: the consumer
            // ignores this event, so do not decode/allocate its column maps. Keep kind and
            // position so the transaction boundary and last-seen position still advance.
            return new YStreamEvent(Kind.DML, operation, schema, name, null, null,
                    dml.hasChunkData(), position, 0L);
        }
        Map<String, Object> newValues = null;
        Map<String, Object> oldValues = null;
        switch (dmlType) {
            case INSERT -> newValues = values(dml.getNewValues());
            case DELETE -> oldValues = values(dml.getOldValues());
            case UPDATE -> {
                newValues = values(dml.getNewValues());
                oldValues = values(dml.getOldValues());
            }
            default -> {
                newValues = values(dml.getNewValues());
                oldValues = values(dml.getOldValues());
            }
        }
        return new YStreamEvent(Kind.DML, operation, schema, name,
                newValues, oldValues, dml.hasChunkData(), position,
                sourceTimeMillis(dml));
    }

    /**
     * The SCN's timestamp is the moment the source wrote this row — the only honest input
     * to the lag gauge. A stream/driver that will not hand over an SCN is not a reason to
     * drop the row, so refusal degrades to "no source time" (0) rather than a failure.
     */
    private static long sourceTimeMillis(YstreamDmlInterface dml) {
        try {
            com.sics.ystream.result.SystemChangeNumber scn = dml.getCurrentScn();
            if (scn == null) {
                return 0L;
            }
            java.sql.Timestamp timestamp = scn.getTimestamp();
            return timestamp == null ? 0L : timestamp.getTime();
        } catch (RuntimeException e) {
            return 0L;
        }
    }

    private static Kind xactKind(XactType type) {
        if (type == null) {
            return Kind.IGNORED;
        }
        return switch (type) {
            case BEGIN -> Kind.XACT_BEGIN;
            case COMMIT -> Kind.XACT_COMMIT;
            case SAVEPOINT -> Kind.XACT_SAVEPOINT;
            case ROLLBACK_TO_SAVEPOINT -> Kind.XACT_ROLLBACK_TO_SAVEPOINT;
        };
    }

    /**
     * Column name → value. A NULL column is kept (with a null value): dropping it would
     * make the row's column set disagree with the target table and silently skip the
     * column on upsert. Deleted columns ({@code getColumnsWithoutDeleted}) are the ones the
     * source's current definition no longer has; they cannot be bound anyway.
     */
    private static Map<String, Object> values(YstreamColumns columns)
            throws YstreamSqlException {
        if (columns == null) {
            return Map.of();
        }
        List<YstreamColumn> present = columns.getColumnsWithoutDeleted();
        if (present == null || present.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> values = new LinkedHashMap<>();
        for (YstreamColumn column : present) {
            if (column == null || column.getColumn() == null) {
                continue;
            }
            String name = column.getColumn().getColumnName();
            if (column.isNull()) {
                values.put(name, null);
                continue;
            }
            // The YStream 1.9.27 column decoder returns null from getData() for the
            // TIMESTAMP_TZ (3011) / TIMESTAMP_LTZ (3010) types; getString() handles both.
            // JSON (3009) comes back as a driver-private Yason object no target driver can
            // bind, while getString() renders its text — the same form the baseline reads.
            int type = column.getColumn().getDataType();
            Object data = type == 3010 || type == 3011 || type == 3009
                    ? column.getString() : column.getData();
            values.put(name, data);
        }
        return values;
    }
}
