package com.qqmu.jync.service.metadata;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;

import lombok.extern.slf4j.Slf4j;

/**
 * SQL Server reader. Bodies come from {@code sys.sql_modules}, which returns the original
 * {@code CREATE} text including the header.
 */
@Component
@Slf4j
public class SqlServerMetadataReader extends GenericMetadataReader {

    @Override
    public boolean supports(DatabaseType type) {
        return type == DatabaseType.SQLSERVER;
    }

    @Override
    protected String schemaPattern(String schema) {
        return schema == null || schema.isBlank() ? "dbo" : schema;
    }

    @Override
    protected boolean isSystemObject(String catalog, String schema, String name) {
        if (super.isSystemObject(catalog, schema, name)) {
            return true;
        }
        // SQL Server Management Studio's database-diagram table lives in dbo and is not
        // application data.
        return name != null && "SYSDIAGRAMS".equalsIgnoreCase(name);
    }

    /** Microsoft-shipped objects in one schema, keyed by upper-case name per object family. */
    private record MsShipped(java.util.Set<String> tables, java.util.Set<String> views,
                             java.util.Set<String> routines) {
        static final MsShipped EMPTY = new MsShipped(java.util.Set.of(), java.util.Set.of(),
                java.util.Set.of());

        boolean contains(ObjectType type, String name) {
            if (name == null) {
                return false;
            }
            String upper = name.toUpperCase(Locale.ROOT);
            return switch (type) {
                case TABLE -> tables.contains(upper);
                case VIEW -> views.contains(upper);
                case PROCEDURE, FUNCTION -> routines.contains(upper);
                default -> false;
            };
        }
    }

    private final ThreadLocal<java.util.Map<String, MsShipped>> passMsShipped =
            new ThreadLocal<>();

    private record DirectMsShippedCache(MsShipped objects, long loadedAt) {
    }

    private static final long DIRECT_MS_SHIPPED_TTL_MS = 60_000L;
    private final java.util.Map<Connection, java.util.Map<String, DirectMsShippedCache>>
            directMsShippedCache = java.util.Collections.synchronizedMap(
                    new java.util.WeakHashMap<>());

    @Override
    protected void beginMetadataPass(Connection conn, String schema) {
        super.beginMetadataPass(conn, schema);
        passMsShipped.set(new HashMap<>());
    }

    @Override
    protected void endMetadataPass() {
        passMsShipped.remove();
        super.endMetadataPass();
    }

    @Override
    protected boolean isExcludedObject(Connection conn, String schema, ObjectType type,
                                       String name) {
        return msShipped(conn, schema).contains(type, name);
    }

    private MsShipped msShipped(Connection conn, String schema) {
        String key = schemaPattern(schema).toUpperCase(Locale.ROOT);
        java.util.Map<String, MsShipped> pass = passMsShipped.get();
        if (pass != null) {
            MsShipped cached = pass.get(key);
            if (cached != null) {
                return cached;
            }
        }
        if (pass == null) {
            long now = System.currentTimeMillis();
            synchronized (directMsShippedCache) {
                java.util.Map<String, DirectMsShippedCache> bySchema =
                        directMsShippedCache.get(conn);
                DirectMsShippedCache cached = bySchema == null ? null : bySchema.get(key);
                if (cached != null && now - cached.loadedAt() < DIRECT_MS_SHIPPED_TTL_MS) {
                    return cached.objects();
                }
            }
        }
        MsShipped loaded = loadMsShipped(conn, schema);
        if (pass != null) {
            pass.put(key, loaded);
        } else {
            synchronized (directMsShippedCache) {
                java.util.Map<String, DirectMsShippedCache> bySchema =
                        directMsShippedCache.computeIfAbsent(conn,
                                ignored -> new java.util.HashMap<>());
                if (bySchema.size() >= 32) {
                    bySchema.clear();
                }
                bySchema.put(key, new DirectMsShippedCache(loaded,
                        System.currentTimeMillis()));
            }
        }
        return loaded;
    }

    private MsShipped loadMsShipped(Connection conn, String schema) {
        if (conn == null) {
            return MsShipped.EMPTY;
        }
        java.util.Set<String> tables = new java.util.HashSet<>();
        java.util.Set<String> views = new java.util.HashSet<>();
        java.util.Set<String> routines = new java.util.HashSet<>();
        String sql = "SELECT o.name, o.type FROM sys.objects o "
                + "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                + "WHERE s.name = ? AND o.is_ms_shipped = 1";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            if (ps == null) {
                return MsShipped.EMPTY;
            }
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String type = rs.getString(2);
                    if (name == null || type == null) {
                        continue;
                    }
                    String upper = name.toUpperCase(Locale.ROOT);
                    switch (type.trim().toUpperCase(Locale.ROOT)) {
                        case "U" -> tables.add(upper);
                        case "V" -> views.add(upper);
                        case "P", "PC", "FN", "IF", "TF", "FS", "FT" -> routines.add(upper);
                        default -> { }
                    }
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read SQL Server ms-shipped objects for {}: {}", schema,
                    e.toString());
            return MsShipped.EMPTY;
        }
        return new MsShipped(java.util.Set.copyOf(tables), java.util.Set.copyOf(views),
                java.util.Set.copyOf(routines));
    }

    private List<String> filterMsShipped(Connection conn, String schema, List<String> names,
                                         ObjectType type) {
        MsShipped shipped = msShipped(conn, schema);
        List<String> kept = new java.util.ArrayList<>(names.size());
        for (String name : names) {
            if (!shipped.contains(type, name)) {
                kept.add(name);
            }
        }
        return kept;
    }

    @Override
    public List<String> listTableNames(Connection conn, String schema) throws SQLException {
        return filterMsShipped(conn, schema, super.listTableNames(conn, schema),
                ObjectType.TABLE);
    }

    @Override
    public List<String> listViewNames(Connection conn, String schema) throws SQLException {
        return filterMsShipped(conn, schema, super.listViewNames(conn, schema),
                ObjectType.VIEW);
    }

    @Override
    public List<String> listProcedureNames(Connection conn, String schema) throws SQLException {
        return filterMsShipped(conn, schema, super.listProcedureNames(conn, schema),
                ObjectType.PROCEDURE);
    }

    /** Same trade-off as the PostgreSQL reader: one schema-wide query, five-second cache. */
    private static final long INDEX_CATALOG_TTL_MS = 5_000L;
    /** Bound the per-connection catalog cache; long-running multi-source deployments rotate URLs. */
    private static final int INDEX_CATALOG_MAX_ENTRIES = 64;

    private record FilterInfo(String predicate, boolean unavailable) {
    }

    private record IndexCatalog(java.util.Map<String, java.util.Map<String, FilterInfo>> byTable,
                                long loadedAt) {
    }

    private final java.util.Map<String, IndexCatalog> indexCatalogCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * {@inheritDoc}
     *
     * <p>SQL Server hides metadata for objects the account has no permission on, but
     * {@code VIEW DEFINITION} at database scope (also implied by {@code db_owner}) reveals
     * every object. {@code HAS_PERMS_BY_NAME} answers for the current security context,
     * including role membership. Without it the answer stays conservative.
     */
    @Override
    public boolean schemaListingIsComplete(Connection conn, String schema) {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'VIEW DEFINITION')")) {
            MetadataTimeouts.apply(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) == 1;
            }
        } catch (SQLException e) {
            log.debug("Could not probe SQL Server metadata visibility; drops stay conservative: {}",
                    e.getMessage());
            return false;
        }
    }

    @Override
    public String resolveDefaultSchema(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT SCHEMA_NAME()")) {
            MetadataTimeouts.apply(ps);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    String s = rs.getString(1);
                    if (s != null && !s.isBlank()) {
                        return s;
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("SCHEMA_NAME() failed: {}", e.getMessage());
        }
        return "dbo";
    }

    /**
     * JDBC {@code getIndexInfo} drops the filter, so a source filtered unique index would be
     * recreated as a full unique index and reject rows the source allows. Merge
     * {@code sys.indexes.filter_definition} into the generic result by index name.
     */
    @Override
    protected List<IndexMeta> readIndexes(Connection conn, String schema, String tableName,
                                          Set<String> pkColumnsUpper) {
        List<IndexMeta> indexes = super.readIndexes(conn, schema, tableName, pkColumnsUpper);
        if (indexes.isEmpty()) {
            return indexes;
        }
        Map<String, IndexMeta> byName = new HashMap<>();
        for (IndexMeta index : indexes) {
            if (index.getName() != null) {
                byName.putIfAbsent(index.getName().toLowerCase(Locale.ROOT), index);
            }
        }
        String schemaName = schema == null || schema.isBlank() ? "dbo" : schema;
        Map<String, FilterInfo> info = filterInfoFor(conn, schemaName)
                .getOrDefault(tableName.toLowerCase(Locale.ROOT), Map.of());
        for (Map.Entry<String, FilterInfo> entry : info.entrySet()) {
            IndexMeta index = byName.get(entry.getKey());
            if (index != null) {
                if (entry.getValue().unavailable()) {
                    // has_filter=1 but the predicate is hidden by metadata permissions:
                    // rebuilding it as a plain index would be stricter than the source.
                    index.setDefinitionUnavailable(true);
                } else {
                    index.setPredicate(entry.getValue().predicate());
                }
            }
        }
        return indexes;
    }

    /** Schema-wide filtered-index facts, cached for a few seconds per schema. */
    private Map<String, Map<String, FilterInfo>> filterInfoFor(Connection conn, String schema) {
        String key = indexCatalogKey(conn, schema);
        IndexCatalog cached = indexCatalogCache.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.loadedAt() < INDEX_CATALOG_TTL_MS) {
            return cached.byTable();
        }
        Map<String, Map<String, FilterInfo>> byTable = readIndexCatalog(conn, schema);
        if (byTable == null) {
            return Map.of();
        }
        if (indexCatalogCache.size() >= INDEX_CATALOG_MAX_ENTRIES) {
            indexCatalogCache.entrySet().removeIf(
                    entry -> now - entry.getValue().loadedAt() >= INDEX_CATALOG_TTL_MS);
            if (indexCatalogCache.size() >= INDEX_CATALOG_MAX_ENTRIES) {
                indexCatalogCache.clear();
            }
        }
        indexCatalogCache.put(key, new IndexCatalog(byTable, now));
        return byTable;
    }

    private static String indexCatalogKey(Connection conn, String schema) {
        String url;
        try {
            url = conn.getMetaData().getURL();
        } catch (SQLException e) {
            url = "conn@" + System.identityHashCode(conn);
        }
        String catalog;
        try {
            catalog = conn.getCatalog();
        } catch (SQLException e) {
            catalog = "";
        }
        return url + "|" + catalog + "|" + schema;
    }

    private Map<String, Map<String, FilterInfo>> readIndexCatalog(Connection conn, String schema) {
        String sql = "SELECT i.name AS index_name, t.name AS table_name, i.filter_definition "
                + "FROM sys.indexes i "
                + "JOIN sys.tables t ON i.object_id = t.object_id "
                + "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                + "WHERE s.name = ? AND i.has_filter = 1";
        Map<String, Map<String, FilterInfo>> byTable = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String indexName = rs.getString(1);
                    String table = rs.getString(2);
                    if (indexName == null || table == null) {
                        continue;
                    }
                    String filter = rs.getString(3);
                    boolean unavailable = filter == null || filter.isBlank();
                    byTable.computeIfAbsent(table.toLowerCase(Locale.ROOT),
                                    ignored -> new HashMap<>())
                            .put(indexName.toLowerCase(Locale.ROOT),
                                    new FilterInfo(filter, unavailable));
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read filtered-index catalog for {}: {}", schema, e.getMessage());
            return null;
        }
        return byTable;
    }

    @Override
    public ViewMeta readView(Connection conn, String schema, String viewName) throws SQLException {
        ViewMeta view = new ViewMeta();
        view.setName(viewName);
        view.setSchema(schema);
        String sql = "SELECT m.definition FROM sys.sql_modules m "
                + "JOIN sys.views v ON v.object_id = m.object_id "
                + "JOIN sys.schemas s ON s.schema_id = v.schema_id "
                + "WHERE s.name = ? AND v.name = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, viewName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    view.setDefinition(rs.getString(1));
                }
            }
        } catch (SQLException e) {
            log.warn("Could not read SQL Server view definition for {}: {}", viewName, e.getMessage());
        }
        return view;
    }

    @Override
    public ProcedureMeta readProcedure(Connection conn, String schema, String procedureName) throws SQLException {
        ProcedureMeta proc = super.readProcedure(conn, schema, procedureName);
        String sql = "SELECT m.definition, o.type_desc FROM sys.sql_modules m "
                + "JOIN sys.objects o ON o.object_id = m.object_id "
                + "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                + "WHERE s.name = ? AND o.name = ? "
                + "AND o.type IN ('P','FN','IF','TF')";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, procedureName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    proc.setDefinition(rs.getString("definition"));
                    String typeDesc = rs.getString("type_desc");
                    proc.setRoutineType(typeDesc != null && typeDesc.contains("FUNCTION")
                            ? "FUNCTION" : "PROCEDURE");
                }
            }
        } catch (SQLException e) {
            log.warn("Could not read SQL Server routine definition for {}: {}",
                    procedureName, e.getMessage());
        }
        return proc;
    }

    /**
     * SQL Server has no native table/column comments: SSMS stores them as the
     * {@code MS_Description} extended property. The JDBC driver does not surface those rows
     * through {@code getTables}/{@code getColumns} REMARKS, so a structure sync from SQL Server
     * would otherwise create a comment-less target. The dialect layer can carry comments on
     * MySQL-family, Oracle-family, PostgreSQL-family, DB2, HANA and SQL Server targets.
     *
     * <p>The dictionary read is deliberately best-effort: an account without
     * {@code VIEW DEFINITION} may not see {@code sys.extended_properties}, and a missing
     * comment must never fail the metadata read. A blank property is treated like no
     * comment, matching the Oracle reader.
     */
    /**
     * mssql-jdbc reports computed columns through the standard JDBC
     * {@code IS_GENERATEDCOLUMN} metadata column. A driver or proxy that does not expose it
     * degrades to false; missing metadata must never fail the table read.
     */
    @Override
    protected boolean readGeneratedColumn(ResultSet rs) {
        try {
            String flag = rs.getString("IS_GENERATEDCOLUMN");
            if (flag == null) {
                return false;
            }
            String trimmed = flag.trim();
            return "YES".equalsIgnoreCase(trimmed) || "TRUE".equalsIgnoreCase(trimmed)
                    || "1".equals(trimmed);
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    @Override
    protected TableMeta readTable(Connection conn, String schema, String tableName,
                                  boolean includeDetail, boolean includeForeignKeys)
            throws SQLException {
        if (msShipped(conn, schema).contains(ObjectType.TABLE, tableName)) {
            TableMeta skipped = new TableMeta();
            skipped.setName(tableName);
            skipped.setSchema(schema);
            return skipped;
        }
        TableMeta table = super.readTable(conn, schema, tableName, includeDetail,
                includeForeignKeys);
        if (table != null && includeDetail) {
            readComments(conn, schema, tableName, table);
        }
        return table;
    }

    /**
     * Per-thread cache populated by {@link #preloadTableComments} during a {@code readAll}
     * pass. Keeping it thread-local is essential: one reader bean serves concurrent projects.
     */
    private final ThreadLocal<Map<String, TableComments>> preloadedComments =
            new ThreadLocal<>();

    private static final class TableComments {
        private String tableComment;
        private final Map<String, String> columnComments = new HashMap<>();
    }

    @Override
    protected void preloadTableComments(Connection conn, String schema, List<String> tableNames) {
        String schemaName = schemaPattern(schema);
        String sql = "SELECT comments.table_name, comments.column_name, comments.comment_text "
                + "FROM ("
                + "SELECT o.name AS table_name, CAST(NULL AS NVARCHAR(128)) AS column_name, "
                + "CONVERT(NVARCHAR(MAX), ep.value) AS comment_text "
                + "FROM sys.objects o "
                + "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                + "JOIN sys.extended_properties ep ON ep.class = 1 "
                + "AND ep.major_id = o.object_id AND ep.minor_id = 0 "
                + "AND ep.name = 'MS_Description' "
                + "WHERE s.name = ? AND o.type IN ('U','V') "
                + "UNION ALL "
                + "SELECT o.name, c.name, CONVERT(NVARCHAR(MAX), ep.value) "
                + "FROM sys.objects o "
                + "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                + "JOIN sys.columns c ON c.object_id = o.object_id "
                + "JOIN sys.extended_properties ep ON ep.class = 1 "
                + "AND ep.major_id = c.object_id AND ep.minor_id = c.column_id "
                + "AND ep.name = 'MS_Description' "
                + "WHERE s.name = ? AND o.type IN ('U','V')"
                + ") comments";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaName);
            ps.setString(2, schemaName);
            Map<String, TableComments> cache = new HashMap<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String tableName = rs.getString(1);
                    String columnName = rs.getString(2);
                    String comment = rs.getString(3);
                    if (tableName == null || comment == null || comment.isBlank()) {
                        continue;
                    }
                    TableComments entry = cache.computeIfAbsent(
                            tableName.toUpperCase(Locale.ROOT), k -> new TableComments());
                    if (columnName == null || columnName.isBlank()) {
                        entry.tableComment = comment;
                    } else {
                        entry.columnComments.put(columnName, comment);
                    }
                }
            }
            preloadedComments.set(cache);
        } catch (SQLException | RuntimeException e) {
            // Leave the thread-local empty so the per-table fallback still reads comments.
            log.debug("SQL Server schema comment preload failed for {}: {}",
                    schemaName, e.getMessage());
        }
    }

    @Override
    protected void clearPreloadedTableComments() {
        preloadedComments.remove();
    }

    /**
     * Reads {@code MS_Description} for the table and each of its columns. A {@code readAll}
     * pass preloads the whole schema in one query; direct {@code readTable} callers fall back
     * to one query for this table. Kept package-private so the mapping can be tested without a
     * live SQL Server.
     *
     * <p>The first branch produces a row with a null column name for the table comment; the
     * second produces one row per commented column.
     */
    void readComments(Connection conn, String schema, String tableName, TableMeta table) {
        Map<String, TableComments> cache = preloadedComments.get();
        if (cache != null) {
            TableComments entry = cache.get(tableName.toUpperCase(Locale.ROOT));
            if (entry != null) {
                if (entry.tableComment != null && !entry.tableComment.isBlank()) {
                    table.setRemarks(entry.tableComment);
                }
                for (Map.Entry<String, String> column : entry.columnComments.entrySet()) {
                    table.column(column.getKey()).ifPresent(
                            col -> col.setRemarks(column.getValue()));
                }
            }
            return;
        }
        String schemaName = schemaPattern(schema);
        String sql = "SELECT comments.column_name, comments.comment_text FROM ("
                + "SELECT CAST(NULL AS NVARCHAR(128)) AS column_name, "
                + "CONVERT(NVARCHAR(MAX), ep.value) AS comment_text "
                + "FROM sys.objects o "
                + "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                + "JOIN sys.extended_properties ep ON ep.class = 1 "
                + "AND ep.major_id = o.object_id AND ep.minor_id = 0 "
                + "AND ep.name = 'MS_Description' "
                + "WHERE s.name = ? AND o.name = ? AND o.type IN ('U','V') "
                + "UNION ALL "
                + "SELECT c.name, CONVERT(NVARCHAR(MAX), ep.value) "
                + "FROM sys.objects o "
                + "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                + "JOIN sys.columns c ON c.object_id = o.object_id "
                + "JOIN sys.extended_properties ep ON ep.class = 1 "
                + "AND ep.major_id = c.object_id AND ep.minor_id = c.column_id "
                + "AND ep.name = 'MS_Description' "
                + "WHERE s.name = ? AND o.name = ? AND o.type IN ('U','V')"
                + ") comments";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaName);
            ps.setString(2, tableName);
            ps.setString(3, schemaName);
            ps.setString(4, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String comment = rs.getString(2);
                    if (comment == null || comment.isBlank()) {
                        continue;
                    }
                    if (name == null || name.isBlank()) {
                        table.setRemarks(comment);
                    } else {
                        table.column(name).ifPresent(col -> col.setRemarks(comment));
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("SQL Server comment read failed for {}: {}",
                    tableName, e.getMessage());
        }
    }

    @Override
    public long estimateRowCount(Connection conn, String schema, String tableName) throws SQLException {
        // Sum over partitions of the heap/clustered index (index_id 0 or 1).
        String sql = "SELECT SUM(p.rows) FROM sys.partitions p "
                + "JOIN sys.tables t ON t.object_id = p.object_id "
                + "JOIN sys.schemas s ON s.schema_id = t.schema_id "
                + "WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long rows = rs.getLong(1);
                    if (!rs.wasNull() && rows > 0) {
                        return rows;
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("sys.partitions estimate failed for {}: {}", tableName, e.getMessage());
        }
        return super.estimateRowCount(conn, schema, tableName);
    }

    @Override
    public boolean reportsTableStats() {
        return true;
    }

    @Override
    public Map<String, MetadataReader.TableStat> estimateTableStats(Connection conn, String schema) {
        // One row per table: partition rows summed over index_id 0/1 (heap or clustered index,
        // which is the row count), pages summed over that partition's allocation units. The
        // allocation units are aggregated first: a partition usually owns more than one
        // (in-row, LOB, row-overflow), and joining them directly would count its rows once per
        // unit and report a table as several times larger than it is. The LEFT JOIN matters —
        // a table with no allocated pages yet still lists, with an unknown size rather than a
        // zero that would rank it as empty.
        return queryTableStats(conn,
                "SELECT t.name AS TABLE_NAME, SUM(p.rows) AS ROW_EST,"
                        + " SUM(a.total_pages) * 8192 AS TOTAL_BYTES"
                        + " FROM sys.tables t"
                        + " JOIN sys.schemas s ON s.schema_id = t.schema_id"
                        + " JOIN sys.partitions p ON p.object_id = t.object_id"
                        + " AND p.index_id IN (0, 1)"
                        + " LEFT JOIN (SELECT container_id, SUM(total_pages) AS total_pages"
                        + " FROM sys.allocation_units GROUP BY container_id) a"
                        + " ON a.container_id = p.partition_id"
                        + " WHERE s.name = ?"
                        + " GROUP BY t.name",
                schemaPattern(schema), true);
    }
}
