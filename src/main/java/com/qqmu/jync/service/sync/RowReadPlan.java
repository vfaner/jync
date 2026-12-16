package com.qqmu.jync.service.sync;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;
import com.qqmu.jync.service.lob.LobReadPolicy;

/**
 * The per-column facts a row read needs, resolved once per table instead of per row.
 *
 * <p>Every column's LOB mode depends only on its name, JDBC type and declared size; whether
 * the vendor-type normalizer applies depends only on its type name. Resolving both inside
 * the row loop lower-cased a column name and a type name on every value — an allocation per
 * column per row that measured at roughly 9% of a single-worker Oracle full load.
 *
 * <p>Built by the caller that knows the table (and therefore the policy); {@link
 * JdbcRowMapper#readRowInto(java.sql.ResultSet, RowReadPlan, com.qqmu.jync.model.DatabaseType,
 * java.util.Map, com.qqmu.jync.service.lob.LobSpillSession)} does no per-row lookups.
 */
final class RowReadPlan {

    private final List<String> columns;
    private final int[] types;
    private final String[] typeNames;
    private final LobReadPolicy.Mode[] modes;
    /** Normalized type name for a column the vendor normalizer handles; null otherwise. */
    private final String[] vendorNames;
    /** Columns the target computes itself and the writer will not bind. */
    private final boolean[] skip;
    private final LobReadPolicy policy;
    private final String tableName;
    private final boolean[] keyColumns;
    private final int[] keyMaxChars;
    /** SQL Server NVARCHAR counts UTF-16 code units, not Unicode code points. */
    private final boolean utf16KeyUnits;

    private RowReadPlan(List<String> columns, int[] types, String[] typeNames,
                        LobReadPolicy.Mode[] modes, String[] vendorNames, boolean[] skip,
                        LobReadPolicy policy, String tableName, boolean[] keyColumns,
                        int[] keyMaxChars, boolean utf16KeyUnits) {
        this.columns = columns;
        this.types = types;
        this.typeNames = typeNames;
        this.modes = modes;
        this.vendorNames = vendorNames;
        this.skip = skip;
        this.policy = policy;
        this.tableName = tableName;
        this.keyColumns = keyColumns;
        this.keyMaxChars = keyMaxChars;
        this.utf16KeyUnits = utf16KeyUnits;
    }

    /**
     * @param policy per-table read policy, or null for the disabled one
     * @throws com.qqmu.jync.service.lob.LobLimitExceededException when a force-inline column
     *         is declared above its ceiling — thrown once, before any row is read
     */
    static RowReadPlan of(List<String> columns, List<Integer> types, List<String> typeNames,
                          LobReadPolicy policy) {
        return of(columns, types, typeNames, policy, Set.of(), null);
    }

    /**
     * As the 4-arg form, with {@code skipColumns} naming source columns the target computes
     * itself (target generated/computed columns). Their result-set positions are still
     * walked, so later columns keep their indexes, but no getter is called and the row map
     * does not carry them.
     */
    static RowReadPlan of(List<String> columns, List<Integer> types, List<String> typeNames,
                          LobReadPolicy policy, Set<String> skipColumns) {
        return of(columns, types, typeNames, policy, skipColumns, null);
    }

    /**
     * As the 5-arg form, also recording the table's primary key and any bounded key widths so
     * the row reader can reject a NULL key (IoTDB TAGs are nullable) and an over-long key
     * value before it reaches the target. A null table keeps the historical no-validation
     * plan.
     */
    static RowReadPlan of(List<String> columns, List<Integer> types, List<String> typeNames,
                          LobReadPolicy policy, Set<String> skipColumns, TableMeta table) {
        return of(columns, types, typeNames, policy, skipColumns, table, false);
    }

    /**
     * As the 6-arg form, with {@code utf16KeyUnits} selecting UTF-16 code-unit length for
     * the TAG key bound (SQL Server NVARCHAR) instead of Unicode code points.
     */
    static RowReadPlan of(List<String> columns, List<Integer> types, List<String> typeNames,
                          LobReadPolicy policy, Set<String> skipColumns, TableMeta table,
                          boolean utf16KeyUnits) {
        LobReadPolicy effective = policy == null ? LobReadPolicy.disabled() : policy;
        int size = columns.size();
        int[] jdbcTypes = new int[size];
        String[] names = new String[size];
        LobReadPolicy.Mode[] modes = new LobReadPolicy.Mode[size];
        String[] vendorNames = new String[size];
        boolean[] skip = new boolean[size];
        Map<String, Integer> keySizes = new HashMap<>();
        if (table != null) {
            for (String key : table.getPrimaryKeys()) {
                ColumnMeta column = table.column(key).orElse(null);
                Integer max = column != null && column.getSize() != null && column.getSize() > 0
                        ? column.getSize() : null;
                keySizes.put(key.toLowerCase(Locale.ROOT), max);
            }
        }
        boolean[] keys = new boolean[size];
        int[] maxChars = new int[size];
        for (int i = 0; i < size; i++) {
            int type = types.get(i);
            String typeName = typeNames == null ? null : typeNames.get(i);
            jdbcTypes[i] = type;
            names[i] = typeName;
            modes[i] = effective.modeFor(columns.get(i), type);
            // Normalize once here: the per-cell path then skips trim+upper for every value.
            String normalized = JdbcValueNormalizer.normalizedTypeName(typeName);
            vendorNames[i] = JdbcValueNormalizer.handlesNormalized(normalized) ? normalized : null;
            skip[i] = isSkipped(columns.get(i), skipColumns);
            String key = columns.get(i).toLowerCase(Locale.ROOT);
            if (keySizes.containsKey(key)) {
                keys[i] = true;
                Integer max = keySizes.get(key);
                maxChars[i] = max == null ? 0 : max;
            }
        }
        return new RowReadPlan(columns, jdbcTypes, names, modes, vendorNames, skip, effective,
                table == null ? null : table.getName(), keys, maxChars, utf16KeyUnits);
    }

    private static boolean isSkipped(String column, Set<String> skipColumns) {
        if (skipColumns == null || skipColumns.isEmpty()) {
            return false;
        }
        for (String skipped : skipColumns) {
            if (skipped != null && skipped.equalsIgnoreCase(column)) {
                return true;
            }
        }
        return false;
    }

    /** The policy the streamed branches consult for their inline threshold and spill mode. */
    LobReadPolicy policy() {
        return policy;
    }

    /**
     * Whether any column may come back as a streamed {@code LobValue} for a value above the
     * inline threshold. The bulk fast paths (COPY / SqlBulkCopy) render or hand off the raw
     * column values and cannot forward a stream, so they must stay off for such a table.
     * This is broader than the JDBC LOB types: a PG {@code varchar(n)} with a huge declared
     * width is a plain VARCHAR whose large values stream too.
     */
    boolean mayStreamLobValue() {
        for (int i = 0; i < modes.length; i++) {
            // A skipped generated column is never read, so its LOB mode cannot disqualify
            // the bulk fast paths.
            if (skip[i]) {
                continue;
            }
            LobReadPolicy.Mode mode = modes[i];
            if (mode != null && mode != LobReadPolicy.Mode.INLINE) {
                return true;
            }
        }
        return false;
    }

    int size() {
        return columns.size();
    }

    /** Whether the target computes this column and the writer must not read or bind it. */
    boolean skip(int index) {
        return skip[index];
    }

    String column(int index) {
        return columns.get(index);
    }

    int type(int index) {
        return types[index];
    }

    String typeName(int index) {
        return typeNames[index];
    }

    LobReadPolicy.Mode mode(int index) {
        return modes[index];
    }

    /** Normalized type name when the vendor normalizer applies; null otherwise. */
    String vendorName(int index) {
        return vendorNames[index];
    }

    /**
     * Rejects a NULL or over-long value in a primary-key column of an IoTDB source. Called
     * per cell only when the plan carries a table (the sync row reader built it from metadata).
     */
    void validateIotdbKey(int index, Object value) throws SQLException {
        if (tableName == null || !keyColumns[index]) {
            return;
        }
        if (value == null) {
            throw new SQLException(IotdbJdbcSupport.nullKeyMessage(tableName, columns.get(index)));
        }
        int max = keyMaxChars[index];
        if (max > 0 && value instanceof CharSequence text && text.length() > max) {
            // SQL Server NVARCHAR(n) counts UTF-16 code units; MySQL/PostgreSQL/Oracle
            // count characters (code points). For code-point targets UTF-16 length is an
            // upper bound, so ordinary values skip the full scan.
            int actual = utf16KeyUnits
                    ? text.length()
                    : Character.codePointCount(text, 0, text.length());
            if (actual > max) {
                throw new SQLException(IotdbJdbcSupport.keyLengthMessage(tableName,
                        columns.get(index), max, actual));
            }
        }
    }
}
