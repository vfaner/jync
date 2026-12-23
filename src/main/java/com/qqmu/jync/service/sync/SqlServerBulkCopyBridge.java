package com.qqmu.jync.service.sync;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reflection bridge to mssql-jdbc's {@code SQLServerBulkCopy} — SQL Server's analogue of the
 * PG COPY fast path for baselines. The driver ships in runtime scope, so neither the bulk
 * copy class nor {@code ISQLServerBulkData} may appear on the compile classpath; the row
 * source is a dynamic proxy over the interface (seven methods, all answered from the
 * buffered segment).
 *
 * <p>Same safety shape as {@link PgCopyBridge}: the caller buffers one segment, and a failed
 * bulk copy leaves the transaction aborted for the caller to roll back and replay through
 * the batched path.
 */
public final class SqlServerBulkCopyBridge {

    private SqlServerBulkCopyBridge() {
    }

    private static volatile Handles HANDLES;

    private static final class Handles {
        final Class<?> connectionClass;
        final java.lang.reflect.Constructor<?> newCopy;
        final Method setDestination;
        final Method addColumnMapping;
        final Method writeToServer;
        final Class<?> dataInterface;
        final java.lang.reflect.Constructor<?> newOptions;
        final Method setKeepIdentity;
        final Method setTableLock;
        final Method setKeepNulls;
        final Method setCheckConstraints;
        final Method setFireTriggers;
        final Method setBulkCopyTimeout;
        final Method setBulkCopyOptions;

        Handles() throws Exception {
            connectionClass = Class.forName("com.microsoft.sqlserver.jdbc.SQLServerConnection");
            Class<?> copyType = Class.forName("com.microsoft.sqlserver.jdbc.SQLServerBulkCopy");
            newCopy = copyType.getConstructor(Connection.class);
            setDestination = copyType.getMethod("setDestinationTableName", String.class);
            addColumnMapping = copyType.getMethod("addColumnMapping", int.class, String.class);
            writeToServer = copyType.getMethod("writeToServer",
                    Class.forName("com.microsoft.sqlserver.jdbc.ISQLServerBulkData"));
            dataInterface = Class.forName("com.microsoft.sqlserver.jdbc.ISQLServerBulkData");
            Class<?> optionsType =
                    Class.forName("com.microsoft.sqlserver.jdbc.SQLServerBulkCopyOptions");
            newOptions = optionsType.getConstructor();
            setKeepIdentity = optionsType.getMethod("setKeepIdentity", boolean.class);
            setTableLock = optionsType.getMethod("setTableLock", boolean.class);
            setKeepNulls = optionsType.getMethod("setKeepNulls", boolean.class);
            setCheckConstraints = optionsType.getMethod("setCheckConstraints", boolean.class);
            setFireTriggers = optionsType.getMethod("setFireTriggers", boolean.class);
            setBulkCopyTimeout = optionsType.getMethod("setBulkCopyTimeout", int.class);
            setBulkCopyOptions = copyType.getMethod("setBulkCopyOptions", optionsType);
        }
    }

    private static Handles handles() throws Exception {
        Handles current = HANDLES;
        if (current == null) {
            synchronized (SqlServerBulkCopyBridge.class) {
                current = HANDLES;
                if (current == null) {
                    HANDLES = current = new Handles();
                }
            }
        }
        return current;
    }

    /** True only when the live connection really is mssql-jdbc. */
    public static boolean available(Connection conn) {
        try {
            return conn.isWrapperFor(handles().connectionClass);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Streams the buffered rows through bulk copy. {@code columns} are raw names in row
     * order; the driver quotes them for the destination mapping.
     *
     * <p>{@code precisionScaleByColumn} carries each column's {@code [precision, scale]}
     * exactly as the driver would read them off a ResultSet source. They are not cosmetic:
     * the TDS bulk stream encodes them as the column metadata, so a decimal sent with
     * scale 0 lands truncated and a datetime2 with scale 0 silently drops its fraction.
     * Missing entries fall back to 0/0, which the driver renders as the MAX variant for
     * character/binary types.
     */
    public static void bulkCopyRows(Connection conn, String qualifiedTable, List<String> columns,
                             Map<String, Integer> typeByColumn,
                             Map<String, int[]> precisionScaleByColumn,
                             List<Map<String, Object>> rows, int timeoutSeconds,
                             boolean keepIdentity, boolean tableLock)
            throws Exception {
        bulkCopyRows(conn, qualifiedTable, columns, columns, typeByColumn,
                precisionScaleByColumn, rows, timeoutSeconds, keepIdentity, tableLock);
    }

    /**
     * Variant where {@code columns} are the source row-map keys/ordinals and
     * {@code destinationColumns} are the physical target column names (after any project
     * identifier case policy). The driver's destination mapping uses the latter.
     */
    public static void bulkCopyRows(Connection conn, String qualifiedTable, List<String> columns,
                             List<String> destinationColumns,
                             Map<String, Integer> typeByColumn,
                             Map<String, int[]> precisionScaleByColumn,
                             List<Map<String, Object>> rows, int timeoutSeconds,
                             boolean keepIdentity, boolean tableLock)
            throws Exception {
        Handles h = handles();
        // The connection handed in by the pool is usually a Hikari proxy; SQLServerBulkCopy
        // requires the underlying driver connection, so unwrap the wrapper when present.
        Connection driverConnection = conn;
        try {
            if (conn != null && conn.isWrapperFor(h.connectionClass)) {
                @SuppressWarnings("unchecked")
                Class<? extends Connection> driverType =
                        (Class<? extends Connection>) h.connectionClass;
                Connection unwrapped = conn.unwrap(driverType);
                if (unwrapped != null) {
                    driverConnection = unwrapped;
                }
            }
        } catch (java.sql.SQLException | RuntimeException ignored) {
            driverConnection = conn;
        }
        Object copy = h.newCopy.newInstance(driverConnection);
        // The caller decides the identity/lock semantics: the sync baseline needs
        // KeepIdentity (else identity-column mappings are dropped even under
        // SET IDENTITY_INSERT ON) and owns an empty/staging table, while an ETL APPEND to a
        // live table must let SQL Server generate keys and must not take a table lock.
        // The driver's 60 s default timeout is too short for a 64 MB segment over a slow link.
        Object options = h.newOptions.newInstance();
        h.setKeepIdentity.invoke(options, keepIdentity);
        h.setTableLock.invoke(options, tableLock);
        // Match a normal INSERT: NULL is a value (not "use the column DEFAULT"), CHECK
        // constraints run, and INSERT triggers fire. SqlBulkCopy leaves all three off by
        // default, which silently rewrote source NULLs to defaults and made a bulk baseline
        // differ from the batched fallback when a source table had a DEFAULT on a nullable
        // column. KeepNulls is especially important because structure sync copies defaults.
        h.setKeepNulls.invoke(options, true);
        h.setCheckConstraints.invoke(options, true);
        h.setFireTriggers.invoke(options, true);
        h.setBulkCopyTimeout.invoke(options, Math.max(0, timeoutSeconds));
        h.setBulkCopyOptions.invoke(copy, options);
        h.setDestination.invoke(copy, qualifiedTable);
        for (int i = 0; i < columns.size(); i++) {
            h.addColumnMapping.invoke(copy, i + 1, destinationColumns.get(i));
        }
        Object data = Proxy.newProxyInstance(h.dataInterface.getClassLoader(),
                new Class<?>[]{h.dataInterface},
                new RowSource(columns, destinationColumns, typeByColumn, precisionScaleByColumn,
                        rows));
        h.writeToServer.invoke(copy, data);
    }

    /** Answers the seven ISQLServerBulkData methods straight from the buffered segment. */
    // Package-private for the handler-level unit test; the driver interface itself stays
    // off the compile classpath (runtime scope), so the test drives invoke() by name.
    static final class RowSource implements InvocationHandler {
        private final List<String> columns;
        private final List<String> destinationColumns;
        private final List<Integer> types;
        private final List<int[]> precisionScale;
        private final Iterator<Map<String, Object>> iterator;
        /**
         * Reused across rows: the driver reads getRowData() and copies the cells before the
         * next next() call, and a 20k-row segment otherwise allocates 20k short-lived arrays.
         */
        private final Object[] current;
        private final Set<Integer> ordinals = new HashSet<>();

        RowSource(List<String> columns, Map<String, Integer> typeByColumn,
                  Map<String, int[]> precisionScaleByColumn,
                  List<Map<String, Object>> rows) {
            this(columns, columns, typeByColumn, precisionScaleByColumn, rows);
        }

        RowSource(List<String> columns, List<String> destinationColumns,
                  Map<String, Integer> typeByColumn,
                  Map<String, int[]> precisionScaleByColumn,
                  List<Map<String, Object>> rows) {
            this.columns = columns;
            this.destinationColumns = destinationColumns;
            this.iterator = rows.iterator();
            this.types = columns.stream().map(typeByColumn::get).toList();
            this.precisionScale = columns.stream()
                    .map(c -> precisionScaleByColumn == null ? null : precisionScaleByColumn.get(c))
                    .toList();
            this.current = new Object[columns.size()];
            for (int i = 1; i <= columns.size(); i++) {
                ordinals.add(i);
            }
        }

        private int precisionOrScale(Object[] args, int index) {
            int[] ps = precisionScale.get((Integer) args[0] - 1);
            return ps == null ? 0 : ps[index];
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            switch (method.getName()) {
                case "getColumnOrdinals":
                    return ordinals;
                case "getColumnName":
                    return destinationColumns.get((Integer) args[0] - 1);
                case "getColumnType":
                    return types.get((Integer) args[0] - 1);
                case "getPrecision":
                    return precisionOrScale(args, 0);
                case "getScale":
                    return precisionOrScale(args, 1);
                case "next":
                    if (!iterator.hasNext()) {
                        java.util.Arrays.fill(current, null);
                        return false;
                    }
                    Map<String, Object> row = iterator.next();
                    Map<String, Object> folded = null;
                    for (int i = 0; i < columns.size(); i++) {
                        String column = columns.get(i);
                        Object value = row.get(column);
                        if (value == null && !row.containsKey(column)) {
                            if (folded == null) {
                                folded = JdbcRowMapper.foldedColumns(row);
                            }
                            value = folded.get(column == null ? null
                                    : column.toUpperCase(java.util.Locale.ROOT));
                        }
                        if (value instanceof byte[] bytes) {
                            // MySQL BIT(n>1) bytes into the integer column the metadata
                            // maps them to; BulkCopy has no bind conversion, and a raw
                            // byte[] paired with SMALLINT/INT failed the whole segment.
                            Object decoded = JdbcRowMapper.decodeBitBytes(bytes, types.get(i));
                            if (decoded != null) {
                                value = decoded;
                            }
                        }
                        current[i] = value;
                    }
                    return true;
                case "getRowData":
                    return current;
                default:
                    throw new UnsupportedOperationException(method.getName());
            }
        }
    }
}
