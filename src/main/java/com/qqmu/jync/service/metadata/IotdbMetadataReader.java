package com.qqmu.jync.service.metadata;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;

/**
 * Apache IoTDB 2.0 table-model metadata through the server's own dictionary.
 *
 * <p>The driver's {@link java.sql.DatabaseMetaData} reports columns but has no primary-key
 * support ({@code getPrimaryKeys} throws "Method not supported"), and its
 * {@code getCatalog()} always returns the product name instead of the database. The facts
 * therefore come from {@code SHOW TABLES}, {@code DESC} and {@code SHOW CURRENT_DATABASE}:
 * the row identity is the TIME column plus every TAG column, and {@code schema} is the
 * database name. Only the table model is covered; the tree model is out of scope.
 */
@Component
public class IotdbMetadataReader extends GenericMetadataReader {

    /**
     * Total characters shared by the TAG columns that form the composite primary key. IoTDB
     * strings are unbounded and expose no declared length, while a relational target indexes
     * only a bounded key (SQL Server's 900-byte clustered key, DB2's 1024-byte 4K-page key,
     * MySQL's 3072 bytes and PostgreSQL's ~2704 bytes). 240 characters at 4 bytes each
     * (utf8mb4) stays inside the tightest of those with headroom for the TIME key and length
     * prefixes; the budget is split evenly across the table's TAGs. A longer TAG fails on
     * read with its table and column named instead of being truncated.
     */
    static final int TAG_KEY_CHAR_BUDGET = 240;

    @Override
    public boolean supports(DatabaseType type) {
        return type == DatabaseType.IOTDB;
    }

    @Override
    public List<String> listTableNames(Connection conn, String schema) throws SQLException {
        String database = database(conn, schema);
        List<String> names = new ArrayList<>();
        try (Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SHOW TABLES FROM " + quote(database))) {
            while (rs.next()) {
                String name = rs.getString(1);
                if (name != null) {
                    names.add(name);
                }
            }
        }
        Collections.sort(names);
        return names;
    }

    @Override
    public List<String> listViewNames(Connection conn, String schema) {
        // IoTDB's table model has tables, not SQL views; the VIEWS system table belongs to the
        // tree/table view feature, which this read-only connector does not treat as a table.
        return List.of();
    }

    @Override
    public List<String> listProcedureNames(Connection conn, String schema) {
        return List.of();
    }

    @Override
    public ViewMeta readView(Connection conn, String schema, String viewName) {
        throw new UnsupportedOperationException("IoTDB table model has no views");
    }

    @Override
    public ProcedureMeta readProcedure(Connection conn, String schema, String procedureName) {
        throw new UnsupportedOperationException("IoTDB has no procedures");
    }

    @Override
    protected TableMeta readTable(Connection conn, String schema, String tableName,
                                  boolean includeDetail, boolean includeForeignKeys)
            throws SQLException {
        String database = database(conn, schema);
        List<ColumnMeta> columns = new ArrayList<>();
        List<String> categories = new ArrayList<>();
        try (Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery(
                     "DESC " + qualified(database, tableName))) {
            int ordinal = 1;
            while (rs.next()) {
                String name = rs.getString(1);
                if (name == null) {
                    continue;
                }
                String type = rs.getString(2);
                String category = rs.getString(3);
                columns.add(column(name, type, category, ordinal++));
                categories.add(category);
            }
        }
        TableMeta table = new TableMeta();
        table.setName(tableName);
        table.setSchema(schema);
        table.setColumns(columns);
        assignTagKeySizes(columns, categories);
        table.setPrimaryKeys(primaryKeys(columns, categories));
        return table;
    }

    @Override
    public DatabaseMeta readAll(Connection conn, String schema, List<String> tables,
                                List<String> views, List<String> procedures,
                                boolean includeViews, boolean includeProcedures)
            throws SQLException {
        IotdbJdbcSupport.requireMillisecondPrecision(conn);
        return super.readAll(conn, schema, tables, views, procedures, includeViews,
                includeProcedures);
    }

    @Override
    public DatabaseMeta readAllForData(Connection conn, String schema, List<String> tables,
                                       List<String> views, List<String> procedures,
                                       boolean includeViews, boolean includeProcedures)
            throws SQLException {
        IotdbJdbcSupport.requireMillisecondPrecision(conn);
        return super.readAllForData(conn, schema, tables, views, procedures, includeViews,
                includeProcedures);
    }

    @Override
    public DatabaseMeta readAllForDataWithForeignKeys(Connection conn, String schema,
                                                      List<String> tables, List<String> views,
                                                      List<String> procedures,
                                                      boolean includeViews,
                                                      boolean includeProcedures)
            throws SQLException {
        IotdbJdbcSupport.requireMillisecondPrecision(conn);
        return super.readAllForDataWithForeignKeys(conn, schema, tables, views, procedures,
                includeViews, includeProcedures);
    }

    @Override
    public String resolveDefaultSchema(Connection conn) throws SQLException {
        try (Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SHOW CURRENT_DATABASE")) {
            if (rs.next()) {
                String database = rs.getString(1);
                if (database != null && !database.isBlank()) {
                    return database;
                }
            }
        } catch (SQLException e) {
            // Keep the fallbacks below: a stale server answer is not worth failing a listing.
        }
        String schema = conn.getSchema();
        if (schema != null && !schema.isBlank()) {
            return schema;
        }
        return conn.getMetaData().getUserName();
    }

    @Override
    protected String rowCountSql(Connection conn, String schema, String tableName)
            throws SQLException {
        // The shared TTL cache of the base class still applies; only the quoting and the
        // database resolution differ.
        return "SELECT COUNT(*) FROM " + qualified(database(conn, schema), tableName);
    }

    private String database(Connection conn, String schema) throws SQLException {
        return schema == null || schema.isBlank() ? resolveDefaultSchema(conn) : schema;
    }

    /**
     * The table's uniqueness is (TIME, every TAG). The time column comes first even when a
     * custom time column (supported since 2.0.8) is not the first physical column, because
     * incremental windows and keyset boundaries start from it.
     */
    private static List<String> primaryKeys(List<ColumnMeta> columns, List<String> categories) {
        List<String> keys = new ArrayList<>();
        for (int pass = 0; pass < 2; pass++) {
            for (int i = 0; i < columns.size(); i++) {
                String category = categories.get(i);
                boolean take = pass == 0
                        ? isCategory(category, "TIME") : isCategory(category, "TAG");
                String name = columns.get(i).getName();
                if (take && !keys.contains(name)) {
                    keys.add(name);
                }
            }
        }
        for (ColumnMeta column : columns) {
            column.setPrimaryKey(keys.contains(column.getName()));
        }
        return keys;
    }

    private static void assignTagKeySizes(List<ColumnMeta> columns, List<String> categories) {
        int tagCount = 0;
        for (String category : categories) {
            if (isCategory(category, "TAG")) {
                tagCount++;
            }
        }
        if (tagCount == 0) {
            return;
        }
        int size = Math.max(1, TAG_KEY_CHAR_BUDGET / tagCount);
        for (int i = 0; i < columns.size(); i++) {
            if (isCategory(categories.get(i), "TAG")) {
                columns.get(i).setSize(size);
            }
        }
    }

    private static ColumnMeta column(String name, String typeText, String category,
                                     int ordinal) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        String original = typeText == null ? "" : typeText.trim();
        column.setTypeName(original);
        String upper = original.toUpperCase(Locale.ROOT);
        switch (upper) {
            case "TIMESTAMP" -> column.setJdbcType(Types.TIMESTAMP);
            case "DATE" -> column.setJdbcType(Types.DATE);
            case "BOOLEAN" -> column.setJdbcType(Types.BOOLEAN);
            case "INT32" -> column.setJdbcType(Types.INTEGER);
            case "INT64" -> column.setJdbcType(Types.BIGINT);
            case "FLOAT" -> column.setJdbcType(Types.REAL);
            case "DOUBLE" -> column.setJdbcType(Types.DOUBLE);
            case "BLOB" -> column.setJdbcType(Types.BLOB);
            // STRING and TEXT are IoTDB's unbounded character types, and the driver reports
            // both as JDBC VARCHAR. Unknown future types land on text instead of failing the
            // whole table read.
            default -> column.setJdbcType(Types.VARCHAR);
        }
        column.setOrdinalPosition(ordinal);
        column.setNullable(!isCategory(category, "TIME"));
        column.setPrimaryKey(isCategory(category, "TIME") || isCategory(category, "TAG"));
        return column;
    }

    private static boolean isCategory(String category, String expected) {
        return category != null && expected.equalsIgnoreCase(category.trim());
    }

    private static String qualified(String database, String table) {
        return quote(database) + "." + quote(table);
    }

    private static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }
}
