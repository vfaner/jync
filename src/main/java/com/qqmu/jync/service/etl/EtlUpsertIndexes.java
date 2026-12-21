package com.qqmu.jync.service.etl;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Whether the target enforces uniqueness on exactly the configured upsert key.
 *
 * <p>{@code INSERT ... ON DUPLICATE KEY UPDATE} only converges when a duplicate of the key
 * collides: without a unique index on exactly the key columns every run inserts another copy
 * of a row whose key the database cannot match. The single statement is therefore only used
 * against a table Jync created (and put the primary key on) or one that already carries such
 * an index; everything else falls back to the update-then-insert emulation.
 */
final class EtlUpsertIndexes {

    private static final Logger log = LoggerFactory.getLogger(EtlUpsertIndexes.class);

    private EtlUpsertIndexes() {
    }

    /**
     * Whether {@code targetName} has a unique index whose columns are exactly the keys.
     *
     * <p>Unreadable metadata answers "no": guessing "covered" duplicates rows, while the
     * emulation is always correct at the cost of one extra statement per row.
     */
    /** Result of checking whether the target can enforce the configured key. */
    enum KeyCoverage {
        /** A usable immediate unique index covers exactly the configured keys. */
        COVERED,
        /** No immediate unique index covers exactly the keys. */
        MISSING,
        /** A unique index covers the keys but is DEFERRABLE/non-immediate (PostgreSQL). */
        DEFERRABLE
    }

    static boolean coversKeys(Connection target, String targetName, List<String> keyColumns) {
        return coversKeys(target, targetName, keyColumns, null);
    }

    static boolean coversKeys(Connection target, String targetName, List<String> keyColumns,
                              com.qqmu.jync.model.DatabaseType targetType) {
        return coverage(target, targetName, keyColumns, targetType) == KeyCoverage.COVERED;
    }

    static KeyCoverage coverage(Connection target, String targetName, List<String> keyColumns,
                                com.qqmu.jync.model.DatabaseType targetType) {
        if (keyColumns.isEmpty()) {
            return KeyCoverage.MISSING;
        }
        try {
            DatabaseMetaData metadata = target.getMetaData();
            Scope scope = scope(target, targetName, targetType);
            String table = scope.table();
            Map<String, Set<String>> columnsByIndex = new HashMap<>();
            Set<String> withExpression = new HashSet<>();
            for (String candidate : tableCandidates(table)) {
                try (ResultSet rs = metadata.getIndexInfo(scope.catalog(), scope.schema(),
                        candidate, true, true)) {
                    if (rs == null) {
                        continue;
                    }
                    // SUB_PART is a Connector/J extension, not part of the JDBC getIndexInfo
                    // shape. SQL Server and the other drivers reject the read outright
                    // ("Invalid column name 'SUB_PART'"), which used to abort the whole probe
                    // and push every target into the row-by-row emulation. Prefix detection is
                    // a MySQL concept, so an absent column simply means "not a prefix part".
                    boolean hasSubPart = hasColumn(rs, "SUB_PART");
                    boolean hasFilter = hasColumn(rs, "FILTER_CONDITION");
                    boolean anyRow = false;
                    while (rs.next()) {
                        String indexedTable = rs.getString("TABLE_NAME");
                        // The table-name argument is a LIKE pattern: asking for T_1 also returns
                        // TA1, whose indexes must not answer for T_1. Ignore such rows before
                        // deciding whether this candidate table spelling exists at all.
                        if (indexedTable != null && !indexedTable.equalsIgnoreCase(table)) {
                            continue;
                        }
                        String indexedSchema = rs.getString("TABLE_SCHEM");
                        if (scope.schema() != null && indexedSchema != null
                                && !indexedSchema.equalsIgnoreCase(scope.schema())) {
                            continue;
                        }
                        anyRow = true;
                        if (rs.getShort("TYPE") == DatabaseMetaData.tableIndexStatistic) {
                            continue;
                        }
                        String indexName = rs.getString("INDEX_NAME");
                        if (indexName == null) {
                            continue;
                        }
                        if (rs.getBoolean("NON_UNIQUE")) {
                            continue;
                        }
                        if (hasFilter) {
                            String filter = rs.getString("FILTER_CONDITION");
                            if (filter != null && !filter.isBlank()) {
                                // A partial unique index (WHERE ...) does not enforce the key
                                // globally and cannot back ON CONFLICT without its predicate.
                                withExpression.add(indexName);
                                continue;
                            }
                        }
                        String column = rs.getString("COLUMN_NAME");
                        // Null for a functional key part: an expression we cannot read is not
                        // proof that the configured keys are covered. Dropping only that part
                        // would leave a shorter set that can equal the keys — so the whole index
                        // is disqualified, not just the part.
                        if (column == null) {
                            withExpression.add(indexName);
                        } else if (hasSubPart && isPrefixPart(rs.getString("SUB_PART"))) {
                            // UNIQUE KEY uk (email(32)) accepts a repeat of the suffix past the
                            // prefix: treating it as coverage lets the native upsert overwrite
                            // a row whose key differs only beyond the prefix.
                            withExpression.add(indexName);
                        } else {
                            columnsByIndex.computeIfAbsent(indexName, k -> new HashSet<>())
                                    .add(column.toUpperCase(Locale.ROOT));
                        }
                    }
                    if (anyRow) {
                        break;
                    }
                }
            }
            Set<String> wanted = new HashSet<>();
            for (String key : keyColumns) {
                wanted.add(key.toUpperCase(Locale.ROOT));
            }
            // An unreadable unique index (expression, prefix) can collide on values outside
            // the configured keys, so it disqualifies the whole native statement: any conflict
            // it causes would update a row with a different key.
            if (!withExpression.isEmpty()) {
                return KeyCoverage.MISSING;
            }
            boolean exact = false;
            for (Map.Entry<String, Set<String>> index : columnsByIndex.entrySet()) {
                if (index.getValue().equals(wanted)) {
                    // Exactly the keys: an equal key is guaranteed to collide (detection).
                    exact = true;
                } else if (!index.getValue().containsAll(wanted)) {
                    // MySQL raises ON DUPLICATE KEY on ANY unique index. An index that does
                    // not contain every key column can match a row whose key differs, and
                    // the statement would silently update that unrelated row.
                    return KeyCoverage.MISSING;
                }
            }
            // A unique index on a strict superset cannot guarantee that equal keys collide
            // unless one index is exactly the keys.
            if (!exact) {
                return KeyCoverage.MISSING;
            }
            // PostgreSQL DEFERRABLE unique constraints are reported as unique indexes by
            // some drivers, but ON CONFLICT cannot use a non-immediate index as its arbiter.
            // Check the catalog when possible; an unreadable catalog keeps the old answer.
            if (hasNonImmediateUniqueIndex(target, scope, columnsByIndex.keySet(), targetType)) {
                return KeyCoverage.DEFERRABLE;
            }
            return KeyCoverage.COVERED;
        } catch (SQLException | RuntimeException e) {
            log.warn("Cannot read the unique indexes of {} ({}); using the emulated upsert",
                    targetName, e.toString());
            return KeyCoverage.MISSING;
        }
    }

    /**
     * PostgreSQL exposes deferrability only in the catalog: JDBC metadata has no column for
     * it. Ask pg_index whether any known unique index is non-immediate; if the query is not
     * available (a mock, an old fork, insufficient privilege) keep the metadata answer.
     */
    private static boolean hasNonImmediateUniqueIndex(Connection target, Scope scope,
                                                      Set<String> indexNames,
                                                      com.qqmu.jync.model.DatabaseType targetType) {
        if (targetType == null
                || targetType.getFamily() != com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES
                || indexNames.isEmpty()) {
            return false;
        }
        String schemaClause = scope.schema() != null ? "?" : "current_schema()";
        String sql = "SELECT c.relname, i.indimmediate FROM pg_catalog.pg_index i "
                + "JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid "
                + "JOIN pg_catalog.pg_class t ON t.oid = i.indrelid "
                + "JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace "
                + "WHERE i.indisunique AND t.relname = ? AND n.nspname = " + schemaClause;
        Set<String> known = new HashSet<>();
        for (String index : indexNames) {
            known.add(index.toUpperCase(Locale.ROOT));
        }
        try (PreparedStatement statement = target.prepareStatement(sql)) {
            if (statement == null) {
                return false;
            }
            statement.setString(1, scope.table());
            if (scope.schema() != null) {
                statement.setString(2, scope.schema());
            }
            try (ResultSet rs = statement.executeQuery()) {
                if (rs == null) {
                    return false;
                }
                while (rs.next()) {
                    String name = rs.getString(1);
                    if (name != null
                            && known.contains(name.toUpperCase(Locale.ROOT))
                            && !rs.getBoolean(2)) {
                        return true;
                    }
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Cannot read PostgreSQL index immediacy for {} ({}); trusting metadata",
                    scope.table(), e.toString());
        }
        return false;
    }


    /**
     * Target primary-key columns in key order, or an empty list when the target has no
     * primary key or the driver cannot read it. Used by the ETL precheck to name the exact
     * constraint columns the configured upsert key is compared against.
     */
    static List<String> primaryKeyColumns(Connection target, String targetName) {
        return primaryKeyColumns(target, targetName, null);
    }

    static List<String> primaryKeyColumns(Connection target, String targetName,
                                          com.qqmu.jync.model.DatabaseType targetType) {
        try {
            Scope scope = scope(target, targetName, targetType);
            for (String candidate : tableCandidates(scope.table())) {
                Map<Short, String> bySequence = new TreeMap<>();
                boolean anyRow = false;
                try (ResultSet rs = target.getMetaData().getPrimaryKeys(
                        scope.catalog(), scope.schema(), candidate)) {
                    if (rs == null) {
                        continue;
                    }
                    while (rs.next()) {
                        String reported = rs.getString("TABLE_NAME");
                        if (reported != null && !reported.equalsIgnoreCase(scope.table())) {
                            continue;
                        }
                        String reportedSchema = rs.getString("TABLE_SCHEM");
                        if (scope.schema() != null && reportedSchema != null
                                && !reportedSchema.equalsIgnoreCase(scope.schema())) {
                            continue;
                        }
                        anyRow = true;
                        String column = rs.getString("COLUMN_NAME");
                        if (column != null) {
                            bySequence.put(rs.getShort("KEY_SEQ"), column);
                        }
                    }
                }
                if (anyRow) {
                    return List.copyOf(new ArrayList<>(bySequence.values()));
                }
            }
            return List.of();
        } catch (SQLException | RuntimeException e) {
            return List.of();
        }
    }

    /**
     * JDBC metadata table lookups are exact in some drivers (H2 stores unquoted names in
     * upper case) while the ETL runner writes the configured spelling. Try the exact name
     * first, then its upper/lower folds; stop at the first result that mentions a row.
     */
    private static List<String> tableCandidates(String table) {
        List<String> candidates = new ArrayList<>(3);
        if (table == null || table.isBlank()) {
            return candidates;
        }
        candidates.add(table);
        String upper = table.toUpperCase(Locale.ROOT);
        if (!candidates.contains(upper)) {
            candidates.add(upper);
        }
        String lower = table.toLowerCase(Locale.ROOT);
        if (!candidates.contains(lower)) {
            candidates.add(lower);
        }
        return candidates;
    }

    /**
     * Resolves the JDBC catalog/schema/table names the same way for index and primary-key
     * lookups. MySQL keeps the database in the catalog and reports no schema; SQL Server /
     * PostgreSQL / Oracle use the schema. A null schema would make the driver return every
     * schema's table of that name, so an index on another schema's same-named table could
     * answer for this one.
     */
    private record Scope(String catalog, String schema, String table) {
    }

    private static Scope scope(Connection target, String targetName,
                               com.qqmu.jync.model.DatabaseType targetType) throws SQLException {
        String table = tableName(targetName);
        String qualifier = catalogName(targetName);
        String catalog = target.getCatalog();
        String schema = null;
        boolean mysqlFamily = targetType != null
                && targetType.getFamily()
                        == com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL;
        if (qualifier == null || qualifier.isBlank()) {
            // Unqualified: the name resolves in the connection's own schema. A driver
            // without getSchema() support answers null, leaving the old behaviour.
            schema = connectionSchema(target);
        } else if (mysqlFamily) {
            // MySQL has no schemas: the qualifier is another DATABASE, which belongs in
            // the JDBC catalog argument. Treating it as a schema made Connector/J fall
            // back to the connection's current database and could read a same-named
            // table's unique index there (false "covered" -> native upsert duplicates).
            catalog = qualifier;
            schema = null;
        } else {
            // Non-MySQL JDBC: a qualifier on the table is a schema (PostgreSQL, Oracle,
            // SQL Server), even when the schema and database/catalog share a spelling
            // (e.g. PostgreSQL database app, schema app, target app.dst). Keep the
            // connection's catalog so a same-named table in another schema cannot answer.
            schema = qualifier;
        }
        return new Scope(catalog, schema, table);
    }

    /**
     * The connection's current schema, or null when the driver does not expose one. This is
     * the schema an unqualified table name resolves in, so it is also the one its index
     * lookup must be narrowed to.
     */
    private static String connectionSchema(Connection target) {
        try {
            return target.getSchema();
        } catch (SQLException | RuntimeException e) {
            return null;
        }
    }

    /**
     * Whether the driver's index result actually carries {@code column}. JDBC defines the
     * getIndexInfo columns; individual drivers may add more (Connector/J adds SUB_PART).
     * Reading a column the driver does not expose throws instead of returning null, so the
     * shape has to be checked first. An unreadable shape answers "absent": prefix indexes
     * are MySQL-only, and the standard columns still decide the result.
     */
    private static boolean hasColumn(ResultSet rs, String column) {
        try {
            ResultSetMetaData shape = rs.getMetaData();
            if (shape == null) {
                return false;
            }
            for (int i = 1; i <= shape.getColumnCount(); i++) {
                if (column.equalsIgnoreCase(shape.getColumnLabel(i))
                        || column.equalsIgnoreCase(shape.getColumnName(i))) {
                    return true;
                }
            }
        } catch (SQLException | RuntimeException e) {
            return false;
        }
        return false;
    }

    /** Whether SUB_PART names a prefix length rather than the whole column. */
    private static boolean isPrefixPart(String subPart) {
        if (subPart == null || subPart.isBlank()) {
            return false;
        }
        try {
            return Long.parseLong(subPart.trim()) > 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /** The bare table name of a possibly schema-qualified identifier. */
    private static String tableName(String qualifiedName) {
        String name = qualifiedName == null ? "" : qualifiedName.trim();
        int dot = name.lastIndexOf('.');
        return unquote(dot < 0 ? name : name.substring(dot + 1).trim());
    }

    /** The schema of a possibly qualified identifier; null when it carries none. */
    private static String catalogName(String qualifiedName) {
        String name = qualifiedName == null ? "" : qualifiedName.trim();
        int dot = name.lastIndexOf('.');
        return dot < 0 ? null : unquote(name.substring(0, dot).trim());
    }

    private static String unquote(String name) {
        if (name.length() >= 2) {
            char first = name.charAt(0);
            char last = name.charAt(name.length() - 1);
            if ((first == '`' && last == '`') || (first == '"' && last == '"')
                    || (first == '[' && last == ']')) {
                return name.substring(1, name.length() - 1);
            }
        }
        return name;
    }
}
