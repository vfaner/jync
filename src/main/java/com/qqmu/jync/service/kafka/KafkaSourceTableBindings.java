package com.qqmu.jync.service.kafka;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * Resolves the target-side table binding for one table seen on a Kafka source topic.
 *
 * <p>A database target is read from its own catalog; when the table is missing it is created
 * from the event's columns, with JSON scalar types mapped to portable SQL types. A Redis
 * target has no catalog, so the binding is built from the event itself. Bindings are cached
 * per source table for the life of the consumer thread.
 */
@Slf4j
final class KafkaSourceTableBindings {

    private static final int STRING_SIZE = 4000;
    private static final int NESTED_SIZE = 1_000_000;

    private final SyncContext ctx;
    private final SyncConfig config;
    private final Map<String, CdcTableBinding> cache = new HashMap<>();
    /** Table -> source schema seen on this topic; mixed schemas would merge distinct tables. */
    private final Map<String, String> schemas = new HashMap<>();

    /**
     * Rejects a topic that carries the same table name from two schemas: bindings are keyed
     * by table name only, so merging them would mix rows and let a DELETE cross schemas.
     * Null schema (legacy producer) is not constrained.
     */
    void checkSchema(String schema, String table) {
        if (schema == null || schema.isBlank()) {
            return;
        }
        // Grouping treats table names case-insensitively; schema identity must use the same
        // key or "Orders" (schema A) and "orders" (schema B) would merge into one target table.
        String key = tableKey(table);
        String previous = schemas.putIfAbsent(key, schema);
        if (previous != null && !previous.equals(schema)) {
            throw new KafkaSourceFormatException(
                    "error.project.kafkaSource.schemaConflict",
                    "table " + table + " appears with schemas '" + previous + "' and '"
                            + schema + "'");
        }
    }

    private static String tableKey(String table) {
        return table.toUpperCase(Locale.ROOT);
    }

    KafkaSourceTableBindings(SyncContext ctx, SyncConfig config) {
        this.ctx = ctx;
        this.config = config;
    }

    CdcTableBinding resolve(String sourceTable, Map<String, Object> sample,
                            Map<String, Object> pk, boolean allowCreate) throws SQLException {
        String key = tableKey(sourceTable);
        CdcTableBinding cached = cache.get(key);
        if (cached != null && covers(cached, sample)) {
            return cached;
        }
        if (cached != null) {
            // A later event carried a column the earlier binding did not know (the table was
            // first seen by a DELETE, or the producer added a field). Re-read/alter.
            cache.remove(key);
        }
        // Apply the project's table mapping AND identifier-case policy, the same name the
        // JDBC applier and Redis key builder use for CDC targets.
        String targetTable = config.targetTableName(sourceTable);
        boolean redisTarget = ctx.getProject().getTargetKindOrDefault() == SyncTargetKind.REDIS;
        CdcTableBinding binding;
        if (redisTarget) {
            binding = CdcTableBinding.of("kafka", sourceTable,
                    infer(targetTable, sample, pk, java.util.function.UnaryOperator.identity()),
                    targetTable, null);
        } else {
            binding = readOrCreate(sourceTable, targetTable, sample, pk, allowCreate);
        }
        cache.put(key, binding);
        return binding;
    }

    static boolean covers(CdcTableBinding binding, Map<String, Object> sample) {
        return binding != null && binding.coversColumns(sample);
    }

    void invalidate(String sourceTable) {
        if (sourceTable != null) {
            cache.remove(tableKey(sourceTable));
        }
    }

    private CdcTableBinding readOrCreate(String sourceTable, String targetTable,
                                         Map<String, Object> sample, Map<String, Object> pk,
                                         boolean allowCreate) throws SQLException {
        try (Connection connection = ctx.getConnectionProvider().open(ctx.getTargetConfig())) {
            TableMeta meta = ctx.getTargetReader().readTable(connection,
                    ctx.getTargetSchema(), targetTable);
            if (meta == null || meta.getColumns() == null || meta.getColumns().isEmpty()) {
                if (!allowCreate) {
                    // A DELETE cannot invent a schema; wait for the UPSERT that names the
                    // columns instead of caching a key-only table for later rows.
                    throw new KafkaSourceFormatException(
                            "error.project.kafkaSource.tableMissing",
                            "target table " + targetTable + " does not exist yet");
                }
                meta = infer(targetTable, sample, pk, config::targetColumnName);
                create(connection, meta, targetTable);
            } else {
                addMissingColumns(connection, meta, targetTable, sample);
            }
            if (meta.getPrimaryKeys() == null || meta.getPrimaryKeys().isEmpty()) {
                throw new KafkaSourceFormatException(
                        "error.project.kafkaSource.keyRequired",
                        "target table " + targetTable + " has no primary key");
            }
            return CdcTableBinding.of(ctx.getTargetSchema(), sourceTable, meta,
                    targetTable, null);
        }
    }

    /** Adds event columns the existing target lacks; an evolved topic must not lose fields. */
    private void addMissingColumns(Connection connection, TableMeta meta, String targetTable,
                                   Map<String, Object> sample) throws SQLException {
        if (sample == null || sample.isEmpty() || ctx.getTargetDialect() == null) {
            return;
        }
        java.util.Set<String> existing = new java.util.HashSet<>();
        for (ColumnMeta column : meta.getColumns()) {
            existing.add(column.getName().toUpperCase(Locale.ROOT));
        }
        for (Map.Entry<String, Object> entry : sample.entrySet()) {
            String targetColumn = config.targetColumnName(entry.getKey());
            if (existing.contains(targetColumn.toUpperCase(Locale.ROOT))) {
                continue;
            }
            ColumnMeta column = column(entry.getValue());
            column.setName(targetColumn);
            String ddl = ctx.getTargetDialect().getAddColumnSql(
                    ctx.getTargetSchema(), targetTable, column, ctx.effectiveTargetType());
            new com.qqmu.jync.service.sync.DdlExecutor(connection)
                    .executeIdempotentCreateWithCharsetFallback(ddl,
                            () -> ctx.getTargetDialect().getAddColumnSqlWithoutCharset(
                                    ctx.getTargetSchema(), targetTable, column,
                                    ctx.effectiveTargetType()));
            column.setOrdinalPosition(meta.getColumns().size() + 1);
            meta.getColumns().add(column);
            log.info("Added column {} to target table {} from a Kafka source event",
                    targetColumn, targetTable);
        }
    }

    private void create(Connection connection, TableMeta meta, String targetTable)
            throws SQLException {
        if (ctx.getTargetDialect() == null) {
            throw new SQLException("error.project.kafkaSource.target.unsupported");
        }
        String ddl = ctx.getTargetDialect().getCreateTableSql(
                meta, ctx.getTargetSchema(), targetTable, ctx.effectiveTargetType());
        try (Statement statement = connection.createStatement()) {
            statement.execute(ddl);
        }
        log.info("Created target table {} from a Kafka source event", targetTable);
    }

    /**
     * Builds the column layout from the event. {@code pk} is merged first so a target key
     * exists even when the after image is ordered differently; nullable stays true because a
     * JSON event cannot promise a value for every future row.
     */
    static TableMeta infer(String targetTable, Map<String, Object> sample,
                           Map<String, Object> pk,
                           java.util.function.UnaryOperator<String> targetColumnName) {
        Map<String, Object> columns = new LinkedHashMap<>();
        Map<String, String> seen = new HashMap<>();
        // JSON keys can differ only by case between the key object and the after image
        // (PK "ID" vs column "id"). One physical column must not be declared twice.
        putColumns(columns, seen, pk, targetColumnName);
        putColumns(columns, seen, sample, targetColumnName);
        TableMeta meta = new TableMeta();
        meta.setName(targetTable);
        int position = 1;
        for (Map.Entry<String, Object> entry : columns.entrySet()) {
            ColumnMeta column = column(entry.getValue());
            column.setName(entry.getKey());
            column.setOrdinalPosition(position++);
            meta.getColumns().add(column);
        }
        if (pk != null) {
            java.util.Set<String> keys = new java.util.HashSet<>();
            for (String rawKey : pk.keySet()) {
                String key = targetColumnName.apply(rawKey);
                if (!keys.add(key.toUpperCase(Locale.ROOT))) {
                    continue;
                }
                meta.getPrimaryKeys().add(key);
                for (ColumnMeta column : meta.getColumns()) {
                    if (column.getName().equalsIgnoreCase(key)) {
                        column.setPrimaryKey(true);
                        // SQL Server rejects PRIMARY KEY on a nullable column (error 8111).
                        column.setNullable(false);
                        keySafe(column);
                    }
                }
            }
        }
        return meta;
    }

    private static void putColumns(Map<String, Object> columns, Map<String, String> seen,
                                   Map<String, Object> values,
                                   java.util.function.UnaryOperator<String> targetColumnName) {
        if (values == null) {
            return;
        }
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            String name = targetColumnName.apply(entry.getKey());
            String key = name.toUpperCase(Locale.ROOT);
            if (seen.putIfAbsent(key, name) == null) {
                columns.put(name, entry.getValue());
            }
        }
    }

    /**
     * A textual key must fit every supported target's index budget: MySQL's 3072-byte
     * InnoDB key (utf8mb4 => 768 chars), SQL Server's 900 bytes, and Oracle's rejection of
     * a CLOB primary key. 255 leaves room on all three. The same value is still accepted
     * when the table already exists and the target declares its own (shorter) key type.
     */
    private static void keySafe(ColumnMeta column) {
        if (column.getJdbcType() == Types.VARCHAR || column.getJdbcType() == Types.CHAR
                || column.getJdbcType() == Types.LONGVARCHAR) {
            column.setJdbcType(Types.VARCHAR);
            column.setTypeName("VARCHAR");
            column.setSize(255);
            column.setDecimalDigits(null);
        }
    }

    private static ColumnMeta column(Object value) {
        ColumnMeta column = new ColumnMeta();
        column.setNullable(true);
        if (value == null) {
            column.setJdbcType(Types.VARCHAR);
            column.setTypeName("VARCHAR");
            column.setSize(STRING_SIZE);
        } else if (value instanceof Boolean) {
            column.setJdbcType(Types.BOOLEAN);
            column.setTypeName("BOOLEAN");
        } else if (value instanceof Integer || value instanceof Long) {
            column.setJdbcType(Types.BIGINT);
            column.setTypeName("BIGINT");
        } else if (value instanceof Double || value instanceof Float) {
            column.setJdbcType(Types.DOUBLE);
            column.setTypeName("DOUBLE");
        } else if (value instanceof BigDecimal decimal) {
            column.setJdbcType(Types.DECIMAL);
            column.setTypeName("DECIMAL");
            column.setSize(38);
            // Large integers arrive as BigDecimal with scale <= 0 (from JSON integral
            // numbers beyond long). Forcing the minimum scale 10 onto them left only 28
            // integer digits and overflowed DECIMAL(38): keep scale 0 for integers and
            // reserve the 10-digit fraction padding for actual decimals.
            int scale = decimal.scale();
            column.setDecimalDigits(scale <= 0 ? 0 : Math.min(38, Math.max(10, scale)));
        } else if (value instanceof String text && text.length() <= STRING_SIZE) {
            column.setJdbcType(Types.VARCHAR);
            column.setTypeName("VARCHAR");
            column.setSize(STRING_SIZE);
        } else {
            column.setJdbcType(Types.LONGVARCHAR);
            column.setTypeName("LONGVARCHAR");
            column.setSize(NESTED_SIZE);
        }
        return column;
    }

    /**
     * Fast path for the normal Jync contract: the event row already uses the binding's exact
     * column names and column count. Avoids upper-casing every key and column for every row;
     * mixed-case producers and extra/missing fields still take the case-insensitive path.
     */
    private static Map<String, Object> exactColumns(Map<String, Object> row,
                                                   List<String> columns) {
        if (row == null || row.size() != columns.size()) {
            return null;
        }
        for (String column : columns) {
            if (!row.containsKey(column)) {
                return null;
            }
        }
        Map<String, Object> out = new LinkedHashMap<>(columns.size() * 2);
        for (String column : columns) {
            out.put(column, row.get(column));
        }
        return out;
    }

    /** Row keyed by the binding's column names, matching the event case-insensitively. */
    Map<String, Object> normalize(CdcTableBinding binding, Map<String, Object> row)
            throws KafkaSourceFormatException {
        List<String> columns = binding.columnNames();
        Map<String, Object> exact = exactColumns(row, columns);
        if (exact != null) {
            return exact;
        }
        Map<String, Object> byUpper = new HashMap<>();
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            byUpper.put(entry.getKey().toUpperCase(Locale.ROOT), entry.getValue());
        }
        Map<String, Object> out = new LinkedHashMap<>(columns.size() * 2);
        List<String> missing = new ArrayList<>();
        for (String column : columns) {
            String key = column.toUpperCase(Locale.ROOT);
            if (byUpper.containsKey(key)) {
                out.put(column, byUpper.get(key));
            } else {
                missing.add(column);
            }
        }
        if (!missing.isEmpty()) {
            // A partial after image would insert NULL over the omitted columns and silently
            // destroy the row. The Jync event contract sends the full row; refuse instead.
            throw new KafkaSourceFormatException("error.project.kafkaSource.event.partial",
                    "event for table " + binding.getTable() + " is missing columns: "
                            + String.join(", ", missing));
        }
        return out;
    }

    /** Delete rows only need the key columns; the target applier ignores the rest. */
    Map<String, Object> normalizeKey(CdcTableBinding binding, Map<String, Object> pk)
            throws KafkaSourceFormatException {
        List<String> keys = binding.pkNames();
        Map<String, Object> exact = exactColumns(pk, keys);
        if (exact != null) {
            return exact;
        }
        Map<String, Object> byUpper = new HashMap<>();
        for (Map.Entry<String, Object> entry : pk.entrySet()) {
            byUpper.put(entry.getKey().toUpperCase(Locale.ROOT), entry.getValue());
        }
        Map<String, Object> out = new LinkedHashMap<>(keys.size() * 2);
        List<String> missing = new ArrayList<>();
        for (String column : keys) {
            String upper = column.toUpperCase(Locale.ROOT);
            Object value = byUpper.get(upper);
            if (value == null && !byUpper.containsKey(upper)) {
                missing.add(column);
            } else {
                out.put(column, value);
            }
        }
        if (!missing.isEmpty()) {
            throw new KafkaSourceFormatException("error.project.kafkaSource.event.keyMissing",
                    "DELETE for table " + binding.getTable() + " is missing key columns: "
                            + String.join(", ", missing));
        }
        return out;
    }
}
