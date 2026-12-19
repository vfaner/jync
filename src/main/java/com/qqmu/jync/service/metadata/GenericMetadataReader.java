package com.qqmu.jync.service.metadata;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.util.JdbcUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * Metadata reader built on {@link DatabaseMetaData} alone.
 *
 * <p>This is the fallback for products without a dedicated reader — including
 * {@link DatabaseType#CUSTOM} — and the base class the product-specific readers extend to
 * override only the parts JDBC cannot supply, namely view and routine bodies.
 */
@Slf4j
public class GenericMetadataReader implements MetadataReader {

    /**
     * Short-lived cache for the {@code COUNT(*)} fallback of {@link #estimateRowCount}.
     *
     * <p>Product readers that can ask the optimizer's statistics do so on every poll — those
     * catalog queries are cheap. The fallback here is a full {@code COUNT(*)}, the most
     * expensive statement the sync can issue against a source, and it was running on every
     * poll cycle (seconds apart) for any table whose statistics were unavailable. The
     * estimate only steers strategy choice (the full-compare ceiling, deletion-sync
     * eligibility), so a value a few minutes stale changes nothing that matters.
     */
    private static final long COUNT_CACHE_TTL_MS = 5 * 60 * 1000L;

    /** Hard cap against unbounded growth; expired entries are purged before this is hit. */
    private static final int COUNT_CACHE_MAX = 1000;

    private final Map<String, TimedCount> countCache = new ConcurrentHashMap<>();

    private record TimedCount(long at, long count) {
    }

    /**
     * "SCHEMA.TABLE" keys already reported as unreadable-but-not-provably-dropped, so a
     * mid-run revoked grant does not repeat the WARN on every polling cycle (default 2 s).
     */
    private final Set<String> warnedMissingTables = ConcurrentHashMap.newKeySet();

    @Override
    public boolean supports(DatabaseType type) {
        // Registered last, as the catch-all.
        return true;
    }

    /**
     * JDBC table type names the listing asks for. The default is the portable pair only;
     * a reader widens it when its driver maps extra kinds to distinct types (PostgreSQL
     * reports declarative partitioned tables and materialized views separately).
     */
    protected String[] tableTypes() {
        return new String[]{"TABLE"};
    }

    /**
     * Whether the driver's {@code getPrimaryKeys()} answer is a real unique key.
     *
     * <p>True everywhere a primary key exists, because the loader's keyset plan and the target's
     * upsert predicate both depend on it. Analytic engines synthesize the answer from a sort key
     * or index metadata instead: believing it makes the loader pick a plan the table cannot
     * honour, and lets a target upsert collapse rows that are distinct in the source.
     */
    protected boolean trustsDriverPrimaryKeys() {
        return true;
    }

    /** JDBC view type names the listing asks for; see {@link #tableTypes()}. */
    protected String[] viewTypes() {
        return new String[]{"VIEW"};
    }

    @Override
    public List<String> listTableNames(Connection conn, String schema) throws SQLException {
        return listNames(conn, schema, tableTypes());
    }

    /**
     * One schema-wide listing of the objects matching {@code types}, sorted and filtered
     * through {@link #isSystemObject}. Extracted so a reader can retry with a narrower
     * type list when its driver rejects a widened one.
     */
    protected List<String> listNames(Connection conn, String schema, String[] types)
            throws SQLException {
        List<String> names = new ArrayList<>();
        DatabaseMetaData md = conn.getMetaData();
        try (ResultSet rs = md.getTables(catalogFor(conn, schema), schemaPattern(schema), "%",
                types)) {
            while (rs.next()) {
                String name = rs.getString("TABLE_NAME");
                if (name != null && !isSystemObject(rs.getString("TABLE_CAT"),
                        rs.getString("TABLE_SCHEM"), name)) {
                    names.add(name);
                }
            }
        }
        Collections.sort(names);
        return names;
    }

    /**
     * Confirms selected tables that vanished from the listing are really gone.
     *
     * <p>Reading a table by name through JDBC returns an empty column set for a table that no
     * longer exists and throws nothing — indistinguishable from a revoked grant or a dictionary
     * hiccup. The change detector therefore treats an empty column set as "unreadable" and
     * never drops the target table on that alone, which also meant a genuinely dropped table
     * could never be dropped at the target under {@code allowDrop}. Listing the schema's table
     * names is the authoritative check: a selected name missing from a NON-EMPTY listing was
     * dropped at the source. An empty listing (every table gone? schema renamed? grants
     * revoked?) or a failed one is ambiguous and records nothing, so that cycle stays
     * conservative.
     *
     * <p>The listing is a schema-wide dictionary query — on a large schema the most expensive
     * kind of metadata call — and it can only ever resolve tables that read back with zero
     * columns. Issuing it on a pass where every table read normally buys nothing, so it is
     * skipped: polling projects run this pass every cycle (default 2 s).
     *
     * <p>Both halves of the check are privilege-filtered on MySQL ({@code SHOW FULL TABLES})
     * and Oracle ({@code ALL_TABLES}/{@code ALL_TAB_COLUMNS}): a grant revoked for a single
     * table mid-run makes it read back with zero columns and disappear from the listing,
     * which is exactly what a real source-side drop looks like. Absence is therefore only
     * read as a drop when the account can see the whole schema — see
     * {@link #schemaListingIsComplete(Connection, String)}. Otherwise the table stays
     * unreadable and the target copy is kept, because deleting it cannot be undone.
     */
    private void recordAbsentTables(Connection conn, String schema, List<String> requested,
                                    DatabaseMeta meta) {
        boolean anyUnreadable = meta.getTables().stream()
                .anyMatch(t -> t.getColumns() == null || t.getColumns().isEmpty());
        if (!anyUnreadable) {
            return;
        }
        if (!schemaListingIsComplete(conn, schema)) {
            warnMissingWithoutWholeSchema(schema, meta);
            return;
        }
        Set<String> present = new HashSet<>();
        try {
            for (String name : listTableNames(conn, schema)) {
                present.add(name.toUpperCase(java.util.Locale.ROOT));
            }
        } catch (SQLException e) {
            log.warn("Could not list source tables to confirm {} selected table(s); source-side"
                    + " drops stay undetected this cycle: {}", requested.size(), e.getMessage());
            return;
        }
        if (present.isEmpty()) {
            return;
        }
        for (String name : requested) {
            if (!present.contains(name.toUpperCase(java.util.Locale.ROOT))) {
                meta.addAbsentTable(name);
            }
        }
    }

    /**
     * Whether {@link #listTableNames} returned <em>every</em> table that exists in
     * {@code schema}, rather than only the ones this account may use.
     *
     * <p>MySQL and Oracle filter both the per-table reads and the schema-wide listing by
     * the account's privileges, so the zero-column read and the missing listing entry a
     * revoked grant produces are the same two signals a real drop produces. Only a complete
     * listing makes absence conclusive. When it is not complete the reader keeps the target
     * table and warns, because deleting it cannot be undone.
     *
     * <p>The answer is {@code false} by default — an unknown dictionary is assumed to
     * filter — and product readers override it with a probe of the account's privilege
     * model. It is consulted only when a drop candidate exists (a selected table that read
     * back with zero columns, or an object change detection no longer sees), so a healthy
     * pass never pays for it. Implementations must fail conservative: any error answering
     * the probe returns {@code false}.
     */
    @Override
    public boolean schemaListingIsComplete(Connection conn, String schema) {
        return false;
    }

    /** One WARN per table per process; see {@link #warnedMissingTables}. */
    private void warnMissingWithoutWholeSchema(String schema, DatabaseMeta meta) {
        for (TableMeta table : meta.getTables()) {
            if (table.getColumns() != null && !table.getColumns().isEmpty()) {
                continue;
            }
            String qualified = schema == null || schema.isBlank()
                    ? table.getName() : schema + "." + table.getName();
            String key = qualified.toUpperCase(java.util.Locale.ROOT);
            if (!warnedMissingTables.add(key)) {
                continue;
            }
            log.warn("Table {} read back with no columns and is missing from the source's table"
                    + " listing, but this account cannot see every table in the schema, so a"
                    + " revoked grant looks exactly like a drop. The target table is kept."
                    + " Grant schema-wide SELECT (or sync as the schema owner) to let"
                    + " source-side drops propagate.", qualified);
        }
    }

    @Override
    public List<String> listViewNames(Connection conn, String schema) throws SQLException {
        return listNames(conn, schema, viewTypes());
    }

    @Override
    public List<String> listProcedureNames(Connection conn, String schema) throws SQLException {
        // Deduplicated: overloaded routines appear once per signature in JDBC.
        Set<String> names = new LinkedHashSet<>();
        DatabaseMetaData md = conn.getMetaData();
        try (ResultSet rs = md.getProcedures(catalogFor(conn, schema), schemaPattern(schema), "%")) {
            while (rs.next()) {
                String name = rs.getString("PROCEDURE_NAME");
                if (name != null && !isSystemObject(rs.getString("PROCEDURE_CAT"),
                        rs.getString("PROCEDURE_SCHEM"), name)
                        && isStandaloneRoutine(name)) {
                    names.add(name);
                }
            }
        } catch (SQLException e) {
            log.debug("getProcedures() unsupported or failed: {}", e.getMessage());
        }
        try (ResultSet rs = md.getFunctions(catalogFor(conn, schema), schemaPattern(schema), "%")) {
            while (rs.next()) {
                String name = rs.getString("FUNCTION_NAME");
                if (name != null && !isSystemObject(rs.getString("FUNCTION_CAT"),
                        rs.getString("FUNCTION_SCHEM"), name)
                        && isStandaloneRoutine(name)) {
                    names.add(name);
                }
            }
        } catch (SQLException e) {
            log.debug("getFunctions() unsupported or failed: {}", e.getMessage());
        }
        List<String> sorted = new ArrayList<>(names);
        Collections.sort(sorted);
        return sorted;
    }

    @Override
    public TableMeta readTable(Connection conn, String schema, String tableName) throws SQLException {
        return readTable(conn, schema, tableName, true, true);
    }

    @Override
    public TableMeta readTableKeys(Connection conn, String schema, String tableName)
            throws SQLException {
        return readTable(conn, schema, tableName, false, false);
    }

    /**
     * The table definition.
     *
     * @param includeDetail       false skips the index dictionary and the product's comment
     *                            dictionaries. Columns, the primary key, autoincrement
     *                            enrichment and the row-level probe are always read.
     * @param includeForeignKeys  false skips the foreign-key dictionary. Structure sync reads
     *                            it through {@code includeDetail}; a data-only cycle passes it
     *                            explicitly when the load order is derived from it.
     */
    protected TableMeta readTable(Connection conn, String schema, String tableName,
                                  boolean includeDetail, boolean includeForeignKeys)
            throws SQLException {
        // Direct callers (preview, CDC binding, column pickers) must not read a database
        // built-in object even if an old selection or a manual form names one.
        String catalog = null;
        try {
            catalog = catalogFor(conn, schema);
        } catch (RuntimeException ignored) {
            // Driver without catalog support: schema/name filters still apply below.
        }
        if (isSystemObject(catalog, schema, tableName)) {
            TableMeta skipped = new TableMeta();
            skipped.setName(tableName);
            skipped.setSchema(schema);
            return skipped;
        }
        DatabaseMetaData md = conn.getMetaData();
        TableMeta table = new TableMeta();
        table.setName(tableName);
        table.setSchema(schema);

        // Table comment. Same type list as the listing, not a hardcoded "TABLE": a reader that
        // widened it (PostgreSQL reports partitioned parents as "PARTITIONED TABLE") otherwise
        // lists a table it cannot then read the comment of — silently, since a missing REMARKS
        // row is indistinguishable from a table without a comment.
        readTableComment(md, catalog, schema, tableName, table);

        // Primary key first, so columns can be flagged as they are read.
        // Sorted by KEY_SEQ: composite key order is significant for upsert predicates.
        Map<Short, String> pkBySeq = new TreeMap<>();
        if (trustsDriverPrimaryKeys()) {
            try (ResultSet rs = md.getPrimaryKeys(catalog, schemaPattern(schema), tableName)) {
                while (rs.next()) {
                    // tableName is a SQL LIKE pattern to the driver ('_' matches any char), so a
                    // name like A_B also matches AXB. Keep only rows for the table we asked for.
                    if (!isRequestedObject(rs.getString("TABLE_NAME"), tableName,
                            rs.getString("TABLE_SCHEM"), schema)) {
                        continue;
                    }
                    String pkColumn = rs.getString("COLUMN_NAME");
                    // COLUMN_NAME is nullable per the JDBC spec; a null entry would NPE the
                    // pk.toUpperCase() below and fail the whole table read. Skip the row.
                    if (pkColumn == null) {
                        continue;
                    }
                    pkBySeq.put(rs.getShort("KEY_SEQ"), pkColumn);
                }
            } catch (SQLException e) {
                log.debug("getPrimaryKeys failed for {}: {}", tableName, e.getMessage());
            }
        }
        table.setPrimaryKeys(new ArrayList<>(pkBySeq.values()));

        Set<String> pkUpper = new LinkedHashSet<>();
        table.getPrimaryKeys().forEach(pk -> pkUpper.add(pk.toUpperCase()));

        // Columns.
        try (ResultSet rs = md.getColumns(catalog, schemaPattern(schema), tableName, "%")) {
            while (rs.next()) {
                // Read the LONG-typed metadata columns first. Oracle's 23.x driver closes a
                // LONG column's stream with ORA-17027 ("stream has been closed") when another
                // column of the same prefetched row was read before it; COLUMN_DEF is LONG on
                // Oracle, REMARKS is LONG on some releases. The order is harmless for every
                // other driver. Verified on Oracle 26ai with ojdbc 23.26.4.
                String columnDefault = rs.getString("COLUMN_DEF");
                String remarks = rs.getString("REMARKS");
                if (!isRequestedObject(rs.getString("TABLE_NAME"), tableName,
                        rs.getString("TABLE_SCHEM"), schema)) {
                    continue;
                }
                String columnName = rs.getString("COLUMN_NAME");
                // A null name is spec-permitted but unusable: generated DDL/DML would carry
                // an empty identifier and the PK flag below would NPE. Skip the whole row.
                if (columnName == null) {
                    continue;
                }
                ColumnMeta col = new ColumnMeta();
                col.setName(columnName);
                col.setTypeName(rs.getString("TYPE_NAME"));
                col.setJdbcType(rs.getInt("DATA_TYPE"));
                int size = rs.getInt("COLUMN_SIZE");
                col.setSize(rs.wasNull() ? null : size);
                // CHAR_OCTET_LENGTH > COLUMN_SIZE is the portable signal for character
                // length semantics (Oracle VARCHAR2(50 CHAR) reports 50 / 200; a BYTE column
                // reports 50 / 50). The same-family Oracle DDL must append CHAR, or a CJK
                // value that fit 50 characters overflows a 50-byte target column.
                int octets = rs.getInt("CHAR_OCTET_LENGTH");
                if (!rs.wasNull() && col.getSize() != null && octets > col.getSize()) {
                    col.setLengthSemantics("CHAR");
                }
                int digits = rs.getInt("DECIMAL_DIGITS");
                col.setDecimalDigits(rs.wasNull() ? null : digits);
                col.setNullable(rs.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls);
                col.setDefaultValue(columnDefault);
                col.setRemarks(remarks);
                col.setOrdinalPosition(rs.getInt("ORDINAL_POSITION"));
                col.setAutoIncrement(readAutoIncrement(rs));
                col.setGenerated(readGeneratedColumn(rs));
                col.setPrimaryKey(pkUpper.contains(col.getName().toUpperCase()));
                table.getColumns().add(col);
            }
        }
        table.getColumns().sort((a, b) -> Integer.compare(a.getOrdinalPosition(), b.getOrdinalPosition()));

        // MySQL's JDBC metadata reports ENUM/SET as the bare type name; the label list lives
        // in information_schema.COLUMNS.COLUMN_TYPE. Same-family DDL needs it to keep the
        // column's domain instead of degrading it to VARCHAR.
        enrichMySqlDeclarations(conn, schema, tableName, table);

        // Product-specific autoincrement detection beyond JDBC IS_AUTOINCREMENT (e.g. the
        // 11g sequence+trigger emulation, or identity views the driver misreports).
        enrichAutoIncrementColumns(conn, schema, table);
        // PgJDBC reports IS_AUTOINCREMENT=YES for ANY column whose default is nextval(...),
        // including varchar/uuid/text. PostgreSQL's SERIAL fallback then changed a
        // varchar(36) source into serial on the target. Identity/serial columns exist only on
        // integer/exact-numeric types on every supported product, so a non-numeric flag is a
        // driver artifact and must not reach the DDL planner.
        normalizeAutoIncrementTypes(table);

        if (includeDetail) {
            table.setIndexes(readIndexes(conn, schema, tableName, pkUpper));
        }
        if (includeDetail || includeForeignKeys) {
            table.setForeignKeys(readForeignKeys(conn, schema, tableName));
        }
        return table;
    }

    /**
     * Reads the table comment, asking for the same types the listing does.
     *
     * <p>A widened list can be rejected outright by a pgjdbc-derived fork (OpenGauss, KingBase,
     * Oscar, …) that does not know the extra type names — {@code PostgresMetadataReader}
     * retries for exactly that reason when listing. Here the failure would sink the whole table
     * read, columns and all, so the classic type answers instead; a comment that is only
     * unreachable for the extra types is the lesser loss.
     */
    private void readTableComment(DatabaseMetaData md, String catalog, String schema,
                                  String tableName, TableMeta table) throws SQLException {
        try {
            readTableComment(md, catalog, schema, tableName, table, tableTypes());
        } catch (SQLException e) {
            if (tableTypes().length == 1) {
                throw e;
            }
            log.debug("Widened table-comment lookup failed for {} ({}); asking for plain tables",
                    tableName, e.getMessage());
            readTableComment(md, catalog, schema, tableName, table, new String[]{"TABLE"});
        }
    }

    private void readTableComment(DatabaseMetaData md, String catalog, String schema,
                                  String tableName, TableMeta table, String[] types)
            throws SQLException {
        try (ResultSet rs = md.getTables(catalog, schemaPattern(schema), tableName, types)) {
            while (rs.next()) {
                if (isRequestedObject(rs.getString("TABLE_NAME"), tableName,
                        rs.getString("TABLE_SCHEM"), schema)) {
                    table.setRemarks(rs.getString("REMARKS"));
                    break;
                }
            }
        }
    }

    /**
     * MySQL/MariaDB {@code ENUM}/{@code SET} declarations, from
     * {@code information_schema.COLUMNS.COLUMN_TYPE}. JDBC reports only the bare type name;
     * without the label list a same-family target would receive VARCHAR and lose the domain.
     * Failures are advisory: the rows still sync, and the dialect falls back to VARCHAR.
     */
    private static void enrichMySqlDeclarations(Connection conn, String schema,
                                                String tableName, TableMeta table) {
        // COLUMN_TYPE is the source of truth for ENUM/SET labels, BIT widths, spatial
        // subtypes, unsigned/zerofill and exact temporal precision. Ordinary VARCHAR/INT
        // tables do not need this extra query; the gate keeps the N+1 off the common path.
        boolean declaredType = table.getColumns().stream()
                .map(ColumnMeta::getTypeName)
                .anyMatch(GenericMetadataReader::needsMySqlDeclaration);
        if (!declaredType) {
            return;
        }
        try {
            DatabaseMetaData meta = conn.getMetaData();
            if (meta == null) {
                return;
            }
            String product = meta.getDatabaseProductName();
            String lower = product == null ? "" : product.toLowerCase(java.util.Locale.ROOT);
            if (!lower.contains("mysql") && !lower.contains("mariadb")) {
                return;
            }
            // MySQL's JDBC catalog is the database; the app usually passes it as the schema.
            String database = schema != null && !schema.isBlank() ? schema : conn.getCatalog();
            if (database == null || database.isBlank()) {
                return;
            }
            Map<String, String> declarations = new LinkedHashMap<>();
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS"
                            + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?")) {
                ps.setString(1, database);
                ps.setString(2, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        declarations.put(rs.getString(1).toUpperCase(java.util.Locale.ROOT),
                                rs.getString(2));
                    }
                }
            } catch (SQLException e) {
                log.debug("information_schema column declarations unavailable for {}: {}",
                        tableName, e.getMessage());
                return;
            }
            for (ColumnMeta column : table.getColumns()) {
                String declaration = declarations.get(
                        column.getName().toUpperCase(java.util.Locale.ROOT));
                if (declaration != null) {
                    column.setTypeDeclaration(declaration);
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read MySQL column declarations for {}: {}",
                    tableName, e.getMessage());
        }
    }

    private static boolean needsMySqlDeclaration(String typeName) {
        if (typeName == null) {
            return false;
        }
        String type = typeName.toUpperCase(java.util.Locale.ROOT);
        return type.startsWith("ENUM") || type.startsWith("SET")
                || type.startsWith("BIT")
                || type.startsWith("GEOMETRY") || type.startsWith("POINT")
                || type.startsWith("LINESTRING") || type.startsWith("POLYGON")
                || type.startsWith("MULTIPOINT") || type.startsWith("MULTILINESTRING")
                || type.startsWith("MULTIPOLYGON") || type.startsWith("GEOMETRYCOLLECTION")
                || type.startsWith("DATETIME") || type.startsWith("TIMESTAMP")
                || type.startsWith("TIME")
                || type.contains("UNSIGNED") || type.contains("ZEROFILL");
    }

    /**
     * Product-specific autoincrement enrichment after the JDBC column read. The generic
     * reader trusts IS_AUTOINCREMENT alone; Oracle adds the 12c identity dictionary view and
     * the pre-12c sequence+trigger heuristic. Failures must stay non-fatal.
     */
    protected void enrichAutoIncrementColumns(Connection conn, String schema, TableMeta table)
            throws SQLException {
        // no-op by default
    }

    private static void normalizeAutoIncrementTypes(TableMeta table) {
        for (ColumnMeta column : table.getColumns()) {
            if (column.isAutoIncrement() && !isIdentityNumeric(column.getJdbcType())) {
                log.debug("Ignoring auto-increment on non-numeric column {} ({})",
                        column.getName(), column.getTypeName());
                column.setAutoIncrement(false);
            }
        }
    }

    private static boolean isIdentityNumeric(int jdbcType) {
        return jdbcType == Types.TINYINT || jdbcType == Types.SMALLINT
                || jdbcType == Types.INTEGER || jdbcType == Types.BIGINT
                || jdbcType == Types.NUMERIC || jdbcType == Types.DECIMAL;
    }

    /**
     * Whether the current JDBC column row is a computed/generated column. Defaults false;
     * SQL Server overrides this using the standard IS_GENERATEDCOLUMN metadata column.
     */
    protected boolean readGeneratedColumn(ResultSet rs) throws SQLException {
        return false;
    }

    /** {@code IS_AUTOINCREMENT} is optional in JDBC; absence is not an error. */
    private boolean readAutoIncrement(ResultSet rs) {
        try {
            return "YES".equalsIgnoreCase(rs.getString("IS_AUTOINCREMENT"));
        } catch (SQLException e) {
            return false;
        }
    }

    protected List<IndexMeta> readIndexes(Connection conn, String schema, String tableName,
                                          Set<String> pkColumnsUpper) {
        Map<String, IndexMeta> byName = new LinkedHashMap<>();
        try (ResultSet rs = conn.getMetaData().getIndexInfo(
                catalogFor(conn, schema), schemaPattern(schema), tableName, false, true)) {
            while (rs.next()) {
                // tableIndexStatistic rows carry cardinality, not an index.
                if (rs.getShort("TYPE") == DatabaseMetaData.tableIndexStatistic) {
                    continue;
                }
                // Same LIKE-pattern guard as getPrimaryKeys: the third argument may match more
                // than the one table requested, so discard rows belonging to another table.
                if (!isRequestedObject(rs.getString("TABLE_NAME"), tableName,
                        rs.getString("TABLE_SCHEM"), schema)) {
                    continue;
                }
                String indexName = rs.getString("INDEX_NAME");
                String columnName = rs.getString("COLUMN_NAME");
                if (indexName == null || columnName == null) {
                    continue;
                }
                IndexMeta index = byName.computeIfAbsent(indexName, n -> {
                    IndexMeta m = new IndexMeta();
                    m.setName(n);
                    m.setTableName(tableName);
                    return m;
                });
                try {
                    index.setUnique(!rs.getBoolean("NON_UNIQUE"));
                } catch (SQLException ignored) {
                    // Some drivers omit NON_UNIQUE; assume non-unique.
                }
                index.getColumns().add(columnName);
            }
        } catch (SQLException e) {
            log.debug("getIndexInfo failed for {}: {}", tableName, e.getMessage());
        }

        // Mark the index that implements the primary key so it is not created twice.
        for (IndexMeta index : byName.values()) {
            Set<String> cols = new LinkedHashSet<>();
            index.getColumns().forEach(c -> cols.add(c.toUpperCase()));
            if (!pkColumnsUpper.isEmpty() && cols.equals(pkColumnsUpper) && index.isUnique()) {
                index.setPrimaryKey(true);
            }
            if ("PRIMARY".equalsIgnoreCase(index.getName())) {
                index.setPrimaryKey(true);
            }
        }
        return new ArrayList<>(byName.values());
    }

    protected List<TableMeta.ForeignKeyMeta> readForeignKeys(Connection conn, String schema, String tableName) {
        List<TableMeta.ForeignKeyMeta> fks = new ArrayList<>();
        try (ResultSet rs = conn.getMetaData().getImportedKeys(
                catalogFor(conn, schema), schemaPattern(schema), tableName)) {
            while (rs.next()) {
                // LIKE-pattern guard again: the rows describing this table are its imported
                // (foreign) keys, so match on the FKTABLE_* columns, not the referenced table.
                if (!isRequestedObject(rs.getString("FKTABLE_NAME"), tableName,
                        rs.getString("FKTABLE_SCHEM"), schema)) {
                    continue;
                }
                TableMeta.ForeignKeyMeta fk = new TableMeta.ForeignKeyMeta();
                fk.setName(rs.getString("FK_NAME"));
                fk.setColumnName(rs.getString("FKCOLUMN_NAME"));
                fk.setReferencedTable(rs.getString("PKTABLE_NAME"));
                fk.setReferencedColumn(rs.getString("PKCOLUMN_NAME"));
                fks.add(fk);
            }
        } catch (SQLException e) {
            log.debug("getImportedKeys failed for {}: {}", tableName, e.getMessage());
        }
        return fks;
    }

    @Override
    public ViewMeta readView(Connection conn, String schema, String viewName) throws SQLException {
        ViewMeta view = new ViewMeta();
        view.setName(viewName);
        view.setSchema(schema);
        // JDBC has no portable way to read a view body, but INFORMATION_SCHEMA.VIEWS is part
        // of the SQL standard and is present on most products — including ones without a
        // dedicated reader here. Trying it means an unrecognized database often still gets
        // working view sync instead of silently having its views skipped.
        view.setDefinition(readViewDefinitionFromInformationSchema(conn, schema, viewName));
        return view;
    }

    /** Reads a view body from the standard catalog. Returns null when unavailable. */
    protected String readViewDefinitionFromInformationSchema(Connection conn, String schema,
                                                             String viewName) {
        String sql = "SELECT VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS "
                + "WHERE TABLE_NAME = ? AND (? IS NULL OR TABLE_SCHEMA = ?)";
        try (java.sql.PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            String schemaArg = schema == null || schema.isBlank() ? null : schema;
            ps.setString(1, viewName);
            ps.setString(2, schemaArg);
            ps.setString(3, schemaArg);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    String definition = rs.getString(1);
                    if (definition != null && !definition.isBlank()) {
                        return definition;
                    }
                }
            }
        } catch (SQLException e) {
            // No INFORMATION_SCHEMA, or a different column layout. Not an error: the caller
            // treats a null definition as "cannot sync this view" and reports it.
            log.debug("INFORMATION_SCHEMA.VIEWS lookup failed for {}: {}", viewName, e.getMessage());
        }
        // Retry unqualified: some products reject the schema predicate above.
        String fallback = "SELECT VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_NAME = ?";
        try (java.sql.PreparedStatement ps = conn.prepareStatement(fallback)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, viewName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getString(1);
                }
            }
        } catch (SQLException e) {
            log.debug("Unqualified INFORMATION_SCHEMA.VIEWS lookup failed for {}: {}",
                    viewName, e.getMessage());
        }
        return null;
    }

    @Override
    public ProcedureMeta readProcedure(Connection conn, String schema, String procedureName) throws SQLException {
        ProcedureMeta proc = new ProcedureMeta();
        proc.setName(procedureName);
        proc.setSchema(schema);
        try (ResultSet rs = conn.getMetaData().getProcedureColumns(
                catalogFor(conn, schema), schemaPattern(schema), procedureName, "%")) {
            while (rs.next()) {
                // The name argument is a pattern; overloaded package routines may also be
                // reported with their package prefix, which listProcedureNames stripped.
                if (!procedureName.equals(stripPackagePrefix(rs.getString("PROCEDURE_NAME")))) {
                    continue;
                }
                ProcedureMeta.ParamMeta p = new ProcedureMeta.ParamMeta();
                p.setName(rs.getString("COLUMN_NAME"));
                p.setTypeName(rs.getString("TYPE_NAME"));
                int size = rs.getInt("PRECISION");
                p.setSize(rs.wasNull() ? null : size);
                p.setOrdinalPosition(rs.getInt("ORDINAL_POSITION"));
                p.setMode(paramMode(rs.getShort("COLUMN_TYPE")));
                proc.getParameters().add(p);
            }
        } catch (SQLException e) {
            log.debug("getProcedureColumns failed for {}: {}", procedureName, e.getMessage());
        }
        return proc;
    }

    private String paramMode(short columnType) {
        switch (columnType) {
            case DatabaseMetaData.procedureColumnOut:
                return "OUT";
            case DatabaseMetaData.procedureColumnInOut:
                return "INOUT";
            case DatabaseMetaData.procedureColumnReturn:
                return "RETURN";
            default:
                return "IN";
        }
    }

    @Override
    public DatabaseMeta readAll(Connection conn, String schema,
                                List<String> tables, List<String> views, List<String> procedures,
                                boolean includeViews, boolean includeProcedures) throws SQLException {
        return readAll(conn, schema, tables, views, procedures, includeViews, includeProcedures,
                true, true);
    }

    /**
     * Hook for a product reader to open/close per-pass caches (for example PostgreSQL's
     * schema-wide pg_index lookup and KingbaseES extension membership). Called once around
     * the whole readAll pass, including views and procedures.
     */
    protected void beginMetadataPass(Connection conn, String schema) {
    }

    protected void endMetadataPass() {
    }

    /**
     * Hook for a product reader to skip an object that belongs to a database extension
     * rather than to the application schema. The object is marked unreadable so change
     * detection never mistakes the deliberate skip for a source-side DROP.
     */
    protected boolean isExcludedObject(Connection conn, String schema, ObjectType type,
                                       String name) {
        return false;
    }

    /**
     * Whether an object is excluded from both listings and explicit selections: either a
     * product extension/system-generated object or a database-engine object that
     * {@link #isSystemObject} recognises. Explicit selections from older configs or
     * hand-edited imports are filtered here too so built-in objects never participate in
     * sync.
     */
    protected boolean isUnselectable(Connection conn, String schema, ObjectType type,
                                     String name) {
        String catalog = null;
        try {
            catalog = catalogFor(conn, schema);
        } catch (RuntimeException ignored) {
            // A driver that cannot report its catalog still gets schema/name filtering.
        }
        return isUnselectable(conn, schema, catalog, type, name);
    }

    /** Same as {@link #isUnselectable(Connection, String, ObjectType, String)} with a
     *  pre-resolved catalog, so a readAll pass does not call JDBC getCatalog per object. */
    protected boolean isUnselectable(Connection conn, String schema, String catalog,
                                     ObjectType type, String name) {
        if (isExcludedObject(conn, schema, type, name)) {
            return true;
        }
        return isSystemObject(catalog, schema, name);
    }

    @Override
    public DatabaseMeta readAllForData(Connection conn, String schema,
                                       List<String> tables, List<String> views,
                                       List<String> procedures, boolean includeViews,
                                       boolean includeProcedures) throws SQLException {
        return readAll(conn, schema, tables, views, procedures, includeViews, includeProcedures,
                false, false);
    }

    @Override
    public DatabaseMeta readAllForDataWithForeignKeys(Connection conn, String schema,
                                                      List<String> tables, List<String> views,
                                                      List<String> procedures,
                                                      boolean includeViews,
                                                      boolean includeProcedures)
            throws SQLException {
        return readAll(conn, schema, tables, views, procedures, includeViews, includeProcedures,
                false, true);
    }

    private DatabaseMeta readAll(Connection conn, String schema,
                                 List<String> tables, List<String> views, List<String> procedures,
                                 boolean includeViews, boolean includeProcedures,
                                 boolean includeTableDetail, boolean includeForeignKeys)
            throws SQLException {
        DatabaseMeta meta = new DatabaseMeta();
        meta.setSchema(schema);
        beginMetadataPass(conn, schema);
        try {
            return readAllPass(conn, schema, tables, views, procedures, includeViews,
                    includeProcedures, includeTableDetail, includeForeignKeys, meta);
        } finally {
            endMetadataPass();
        }
    }

    private DatabaseMeta readAllPass(Connection conn, String schema,
                                     List<String> tables, List<String> views,
                                     List<String> procedures, boolean includeViews,
                                     boolean includeProcedures, boolean includeTableDetail,
                                     boolean includeForeignKeys, DatabaseMeta meta)
            throws SQLException {
        // null = "all discovered"; an EMPTY list = "none". The two must stay distinct or an
        // unchecked picker silently syncs everything again.
        List<String> tableNames = tables != null ? tables : listTableNames(conn, schema);
        String systemCatalog = null;
        try {
            systemCatalog = catalogFor(conn, schema);
        } catch (RuntimeException ignored) {
            // Catalog unavailable: schema/name rules still filter.
        }
        if (includeTableDetail && !tableNames.isEmpty()) {
            preloadTableComments(conn, schema, tableNames);
        }
        try {
            for (String name : tableNames) {
                if (isUnselectable(conn, schema, systemCatalog, ObjectType.TABLE, name)) {
                    meta.addUnreadableTable(name);
                    continue;
                }
                try {
                    meta.getTables().add(readTable(conn, schema, name, includeTableDetail,
                            includeForeignKeys));
                } catch (SQLException e) {
                    // One unreadable table (e.g. permissions) must not abort the whole pass.
                    // Record it as unreadable (not absent): it demonstrably exists, so the change
                    // detector must not read its absence here as a source-side DROP.
                    log.warn("Skipping table {} — could not read metadata: {}", name, e.getMessage());
                    meta.addUnreadableTable(name);
                }
            }
        } finally {
            clearPreloadedTableComments();
        }

        // Explicit selection: the only way to tell "dropped at the source" from "this pass
        // could not read it". Runs AFTER the per-table reads (only they reveal a zero-column
        // table) and only when one of them came back that way — see recordAbsentTables. A
        // data-only pass never runs drop detection and skips the query entirely.
        if (tables != null && !tables.isEmpty() && includeTableDetail) {
            recordAbsentTables(conn, schema, tables, meta);
        }

        if (includeViews) {
            List<String> viewNames = views != null ? views : listViewNames(conn, schema);
            for (String name : viewNames) {
                if (isUnselectable(conn, schema, systemCatalog, ObjectType.VIEW, name)) {
                    meta.addUnreadableView(name);
                    continue;
                }
                try {
                    meta.getViews().add(readView(conn, schema, name));
                } catch (SQLException e) {
                    // Marked unreadable, not absent: a view the dictionary fails to return this
                    // pass must not be dropped at the target under allowDrop.
                    log.warn("Skipping view {} — could not read definition: {}", name, e.getMessage());
                    meta.addUnreadableView(name);
                }
            }
        }

        if (includeProcedures) {
            List<String> procNames = procedures != null ? procedures
                    : listProcedureNames(conn, schema);
            for (String name : procNames) {
                if (isUnselectable(conn, schema, systemCatalog, ObjectType.PROCEDURE, name)) {
                    meta.addUnreadableProcedure(name);
                    continue;
                }
                try {
                    meta.getProcedures().add(readProcedure(conn, schema, name));
                } catch (SQLException e) {
                    // Same unreadable-not-absent contract as tables/views above.
                    log.warn("Skipping routine {} — could not read definition: {}", name, e.getMessage());
                    meta.addUnreadableProcedure(name);
                }
            }
        }
        return meta;
    }

    /**
     * Optional per-pass preload hook. The SQL Server reader uses it to read all
     * {@code MS_Description} properties for the schema in one query instead of once per table.
     * The default is a no-op so other databases keep their existing read pattern.
     */
    protected void preloadTableComments(Connection conn, String schema, List<String> tableNames) {
        // no-op by default
    }

    /** Releases any per-pass comment cache; called even when a table read throws. */
    protected void clearPreloadedTableComments() {
        // no-op by default
    }

    @Override
    public String resolveDefaultSchema(Connection conn) throws SQLException {
        String schema = conn.getSchema();
        if (schema != null && !schema.isBlank()) {
            return schema;
        }
        String catalog = conn.getCatalog();
        if (catalog != null && !catalog.isBlank()) {
            return catalog;
        }
        return conn.getMetaData().getUserName();
    }

    @Override
    public long estimateRowCount(Connection conn, String schema, String tableName) throws SQLException {
        // Keyed by JDBC URL as well: one reader instance serves every project of its product,
        // and the same schema.table name means different tables on different servers. A
        // driver that reports no URL (the spec allows null, and some custom drivers do)
        // gets no caching at all: without the URL component two servers' tables would share
        // one key, and a wrong count is worse than a repeated COUNT(*).
        String url = conn.getMetaData().getURL();
        String cacheKey = url == null ? null : url + "|" + schema + "|" + tableName;
        long now = System.currentTimeMillis();
        if (cacheKey != null) {
            TimedCount cached = countCache.get(cacheKey);
            if (cached != null && now - cached.at() < COUNT_CACHE_TTL_MS) {
                return cached.count();
            }
        }

        long count;
        try (Statement st = conn.createStatement()) {
            MetadataTimeouts.apply(st);
            try (ResultSet rs = st.executeQuery(rowCountSql(conn, schema, tableName))) {
                count = rs.next() ? rs.getLong(1) : 0L;
            }
        }

        if (cacheKey == null) {
            return count;
        }
        if (countCache.size() >= COUNT_CACHE_MAX) {
            // 上限只防无界增长：先清过期项，仍超就全清——重建代价不过是下一轮再 COUNT 一次。
            countCache.entrySet().removeIf(e -> now - e.getValue().at() >= COUNT_CACHE_TTL_MS);
            if (countCache.size() >= COUNT_CACHE_MAX) {
                countCache.clear();
            }
        }
        countCache.put(cacheKey, new TimedCount(now, count));
        return count;
    }

    /**
     * The statement behind {@link #estimateRowCount}'s fallback, so a reader whose product
     * needs more than the generic qualified name overrides the SQL but keeps the shared TTL
     * cache. TDengine is the one such product: its schema is the database name, which the
     * reader resolves itself when the configured schema is blank.
     */
    protected String rowCountSql(Connection conn, String schema, String tableName)
            throws SQLException {
        return "SELECT COUNT(*) FROM "
                + JdbcUtil.qualifiedName(JdbcUtil.identifierQuote(conn), schema, tableName);
    }

    /**
     * Runs one product statistics query and parses the shape every override produces:
     * {@code TABLE_NAME}, {@code ROW_EST} and {@code TOTAL_BYTES}, one row per table.
     *
     * <p>Shared so that the five overrides differ only in their SQL — the "unknown" rules stay
     * in one place: null and negative mean the dictionary has no usable value (Oracle's
     * {@code NUM_ROWS} before ANALYZE, PostgreSQL's {@code reltuples = -1}, DB2's
     * {@code CARD = -1}), and an unreadable dictionary yields an empty map. An unreadable
     * dictionary is not an exception: a planner page listing thousands of tables must render
     * rather than fail, and must never be tempted to fall back to {@code COUNT(*)} behind the
     * user's back.
     *
     * <p>Zero is more delicate. Where the catalog says 0 only after it has statistics —
     * Oracle's {@code NUM_ROWS}, SQL Server's exact partition sum, DB2's {@code CARD} after
     * RUNSTATS — it means an empty table and is kept, because weighting it at the median
     * would skew the binning the same way the exact {@code COUNT(*)} path already fixed.
     * MySQL's InnoDB {@code TABLE_ROWS} and PostgreSQL's {@code reltuples} (before v14, which
     * introduced -1) also read 0 for a table that has simply never been analyzed, so there 0
     * cannot be told apart from "no estimate" and stays unknown.
     *
     * @param zeroRowEstimateIsEmpty true when this product reports 0 only for tables it has
     *     statistics for — a constant per product, except PostgreSQL, where the reader
     *     switches it on from v14
     */
    protected Map<String, MetadataReader.TableStat> queryTableStats(Connection conn, String sql,
                                                                   String schemaParam,
                                                                   boolean zeroRowEstimateIsEmpty) {
        Map<String, MetadataReader.TableStat> stats = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaParam);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString("TABLE_NAME");
                    if (name == null) {
                        continue;
                    }
                    stats.put(name, new MetadataReader.TableStat(
                            nonNegativeOrNull(rs, "ROW_EST", zeroRowEstimateIsEmpty),
                            nonNegativeOrNull(rs, "TOTAL_BYTES", true)));
                }
            }
        } catch (SQLException e) {
            log.debug("Catalog statistics unavailable ({}); every table reports unknown",
                    e.getMessage());
            return Map.of();
        }
        return stats;
    }

    /**
     * A statistics column as the planner reads it: null when unset or negative ("not
     * analyzed"), and null for zero unless the caller vouches that this product's zero is a
     * real size. See {@link #queryTableStats}.
     */
    private static Long nonNegativeOrNull(ResultSet rs, String column, boolean zeroIsKnown)
            throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() || value < 0 || (value == 0 && !zeroIsKnown) ? null : value;
    }

    /**
     * Catalog argument for {@link DatabaseMetaData} calls. MySQL treats the catalog as the
     * database and ignores schema, so subclasses override the pairing as needed.
     */
    protected String catalogFor(Connection conn, String schema) {
        try {
            return conn.getCatalog();
        } catch (SQLException e) {
            return null;
        }
    }

    protected String schemaPattern(String schema) {
        return schema == null || schema.isBlank() ? null : schema;
    }

    /**
     * True when a result-set row is really the object that was asked for.
     *
     * <p>The name arguments of {@code getTables}/{@code getColumns} are <em>patterns</em>:
     * {@code _} matches any single character, so reading {@code user_info} also returns rows
     * for {@code user-info} or {@code userXinfo}, and merging those columns would silently
     * corrupt the table's shape. The schema is checked the same way (a schema name is also a
     * pattern), but tolerated when the driver reports none — MySQL, for instance, carries the
     * database in the catalog and leaves TABLE_SCHEM null.
     */
    protected boolean isRequestedObject(String reportedName, String requestedName,
                                        String reportedSchema, String requestedSchema) {
        if (!requestedName.equals(reportedName)) {
            return false;
        }
        boolean schemaRequested = requestedSchema != null && !requestedSchema.isBlank();
        // The driver is queried with schemaPattern(requestedSchema), which subclasses may
        // normalize (Oracle/DB2 uppercase it). The reported schema then matches the
        // PATTERN, not the raw request — compare against both or a lowercase request
        // would filter out every row on a case-normalizing driver.
        return !schemaRequested || reportedSchema == null
                || reportedSchema.equals(requestedSchema)
                || reportedSchema.equals(schemaPattern(requestedSchema));
    }

    /**
     * Catalogs the MySQL-family server itself owns ({@code mysql}, {@code sys},
     * {@code information_schema}, {@code performance_schema}). A business database never
     * has these names, and {@code getTables} with a null catalog can otherwise return rows
     * from all of them.
     */
    private static final Set<String> SYSTEM_CATALOGS = Set.of(
            "MYSQL", "SYS", "INFORMATION_SCHEMA", "PERFORMANCE_SCHEMA",
            // OceanBase / TiDB / Doris built-in databases (MySQL-wire products).
            "OCEANBASE", "METRICS_SCHEMA", "INSPECTION_SCHEMA");

    /**
     * Schemas/owners that ship database-engine objects rather than user data.
     *
     * <p>Membership is deliberately by <em>schema/owner</em>, never by table-name prefix:
     * business schemas are full of tables like RuoYi's {@code sys_user}, {@code sys_role},
     * {@code pg_...}, and filtering those by name both skipped them on sync and, worse,
     * dropped them at the target under allowDrop.
     */
    private static final Set<String> SYSTEM_SCHEMAS = Set.of(
            // Cross-product standard catalog views.
            "INFORMATION_SCHEMA",
            // SQL Server built-in schemas.
            "SYS", "GUEST",
            // PostgreSQL-family: the pg_catalog namespace (pg_temp/pg_toast are prefixes).
            "PG_CATALOG",
            // Oracle-family built-in administrative users.
            "SYSTEM", "OUTLN", "DBSNMP", "APPQOSSYS", "AUDSYS",
            "GSMADMIN_INTERNAL", "GSMUSER", "GSMROOTUSER",
            "SYSBACKUP", "SYSDG", "SYSKM", "SYSRAC", "REMOTE_SCHEDULER_AGENT",
            "MDSYS", "XDB", "CTXSYS", "WMSYS", "EXFSYS", "OLAPSYS",
            "ORDSYS", "ORDPLUGINS", "ORDDATA", "SI_INFORMTN_SCHEMA",
            "DVSYS", "DVF", "LBACSYS", "ANONYMOUS", "SYSMAN", "MGMT_VIEW",
            "OWBSYS", "OWBSYS_AUDIT", "ORACLE_OCM", "SYS$UMF",
            "FLOWS_FILES", "APEX_PUBLIC_USER", "APEX_INSTANCE_ADMIN_USER",
            "OJVMSYS", "DBSFWUSER", "GSMCATUSER", "GGSYS",
            "DIP", "MDDATA", "SPATIAL_CSW_ADMIN_USR", "SPATIAL_WFS_ADMIN_USR",
            "WKSYS", "WK_TEST", "WKPROXY", "OLAP_USER", "XS$NULL",
            "BAASSYS", "DGPDB_INT", "GGSHAREDCAP", "VECSYS", "OPS$ORACLE",
            // Dameng / YashanDB built-in administrative schemas (SYSDBA is intentionally
            // absent: it is commonly the user's own working schema).
            "SYSAUDITOR", "SYSSSO", "CTISYS",
            "AUDITOR", "SECURITOR", "XA_SYS",
            // KingbaseES / openGauss built-in schemas.
            "SYS_CATALOG", "SYS_HM", "SYSAUDIT", "SYSMAC", "XLOG_RECORD_READ",
            "DBE_PERF", "DBE_PLDEBUGGER", "DBE_SQL_UTIL", "PKG_SERVICE", "SQLADVISOR",
            "CSTORE", "DB4AI", "BLOCKCHAIN", "PG_BITMAPINDEX", "ANON", "PERF",
            "PERFORMANCE_SCHEMA",
            // DB2 built-in schemas.
            "SYSIBM", "SYSCAT", "SYSSTAT", "SYSFUN", "SYSPROC",
            "SYSIBMADM", "SYSTOOLS", "SQLJ", "SYSIBMTS", "NULLID", "SYSPUBLIC");

    /** Oracle APEX versioned schemas ({@code APEX_030200}, {@code APEX_040200}…) and
     *  old HTMLDB {@code FLOWS_} schemas. */
    private static final List<String> SYSTEM_SCHEMA_PREFIXES = List.of(
            "APEX_", "FLOWS_",
            // PostgreSQL session temp schemas (pg_temp_<oid>) and TOAST namespaces; pg_toast
            // is covered by the same prefix. The un-suffixed pg_catalog is in the set.
            "PG_TEMP", "PG_TOAST",
            // SAP HANA internal repository/BI/statistics schemas.
            "_SYS_");

    /**
     * Filters out recycle-bin and engine-owned objects that must never be synced.
     *
     * <p>Engine ownership is judged from the catalog/schema the row was reported in; the
     * only name-prefix filters left are objects the database itself generates inside a
     * user schema: Oracle's recycle bin ({@code BIN$}), materialized-view logs
     * ({@code MLOG$}) and SQLite's internal tables ({@code sqlite_}).
     */
    protected boolean isSystemObject(String catalog, String schema, String name) {
        if (name == null) {
            return true;
        }
        // Locale.ROOT throughout: a default-locale uppercase maps 'i' to 'İ' under tr-TR,
        // so "information_schema" would stop matching the constants below and the engine's
        // own tables would be listed — and synced — as business tables.
        String upperName = name.toUpperCase(java.util.Locale.ROOT);
        if (upperName.startsWith("SQLITE_")) { // SQLite internal tables
            return true;
        }
        if (catalog != null
                && SYSTEM_CATALOGS.contains(catalog.toUpperCase(java.util.Locale.ROOT))) {
            return true;
        }
        if (schema != null) {
            String upperSchema = schema.toUpperCase(java.util.Locale.ROOT);
            if (SYSTEM_SCHEMAS.contains(upperSchema)) {
                return true;
            }
            for (String prefix : SYSTEM_SCHEMA_PREFIXES) {
                if (upperSchema.startsWith(prefix)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Oracle reports package routines as {@code PKG.PROC}. */
    protected String stripPackagePrefix(String name) {
        // PROCEDURE_NAME is nullable per the JDBC spec; some drivers report a null row.
        if (name == null) {
            return null;
        }
        int dot = name.lastIndexOf('.');
        return dot >= 0 ? name.substring(dot + 1) : name;
    }

    /**
     * Whether a JDBC-reported routine name denotes a standalone routine.
     *
     * <p>Oracle (and DM/Yashan) report members of a package as {@code PKG.PROC}. They are not
     * independently creatable on targets without packages (MySQL, SQL Server), and listing them
     * under the stripped name collides with same-named members of other packages and with the
     * standalone routine — the body lookup then returns nothing and the object silently skips.
     * Exclude them from selection instead; package member tests (line 351) still use
     * {@link #stripPackagePrefix} for configs saved before this change.
     */
    protected boolean isStandaloneRoutine(String name) {
        return name.indexOf('.') < 0;
    }
}
