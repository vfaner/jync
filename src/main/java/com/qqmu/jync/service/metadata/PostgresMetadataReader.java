package com.qqmu.jync.service.metadata;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;

import lombok.extern.slf4j.Slf4j;

/**
 * PostgreSQL reader, also used for OpenGauss, 人大金仓 (KingBase), 神通 (Oscar),
 * 瀚高 (HighGo) and 海量 (Vastbase), which are all PostgreSQL-derived and keep the same
 * catalog layout ({@code pg_class}, {@code pg_proc}, {@code pg_get_viewdef}…).
 */
@Component
@Slf4j
public class PostgresMetadataReader extends GenericMetadataReader {

    @Override
    public boolean supports(DatabaseType type) {
        return type == DatabaseType.POSTGRESQL
                || type == DatabaseType.OPENGAUSS
                || type == DatabaseType.GAUSSDB
                || type == DatabaseType.KINGBASE
                || type == DatabaseType.OSCAR
                || type == DatabaseType.HIGHGO
                || type == DatabaseType.VASTBASE
                || type == DatabaseType.RASESQL
                || type == DatabaseType.SEABOXSQL;
    }

    /**
     * A structure scan reads every table of a schema in one pass. Asking pg_index once per
     * table added one catalog query per table (200+ on a large schema); cache the whole
     * schema's partial/expression index facts briefly so a scan pays one query, while a DDL
     * change is still seen by the next cycle.
     */
    private static final long INDEX_CATALOG_TTL_MS = 5_000L;
    /** Bound the per-connection catalog cache; long-running multi-source deployments rotate URLs. */
    private static final int INDEX_CATALOG_MAX_ENTRIES = 64;

    private record IndexInfo(String predicate, boolean expression) {
    }

    private record IndexCatalog(java.util.Map<String, java.util.Map<String, IndexInfo>> byTable,
                                long loadedAt) {
    }

    private final java.util.Map<String, IndexCatalog> indexCatalogCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** One WARN per expression index per JVM; a 2-second poll would otherwise flood the log. */
    private final java.util.Set<String> warnedExpressionIndexes =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    @Override
    protected String schemaPattern(String schema) {
        return schema == null || schema.isBlank() ? "public" : schema;
    }

    /**
     * JDBC {@code getIndexInfo} reports neither the partial-index predicate nor whether a key
     * is an expression. Both decide whether a unique index can be recreated faithfully: a
     * partial unique index copied as a full one rejects rows the source allows, and an
     * expression index cannot be expressed as a column list at all. The PostgreSQL catalog
     * exposes both, so merge them into the generic result by index name.
     */
    @Override
    protected List<IndexMeta> readIndexes(Connection conn, String schema, String tableName,
                                          Set<String> pkColumnsUpper) {
        List<IndexMeta> indexes = super.readIndexes(conn, schema, tableName, pkColumnsUpper);
        Map<String, IndexMeta> byName = new java.util.HashMap<>();
        for (IndexMeta index : indexes) {
            if (index.getName() != null) {
                byName.putIfAbsent(index.getName().toLowerCase(Locale.ROOT), index);
            }
        }
        String schemaName = schema == null || schema.isBlank() ? "public" : schema;
        Map<String, IndexInfo> info = indexInfoFor(conn, schemaName)
                .getOrDefault(tableName.toLowerCase(Locale.ROOT), Map.of());
        for (Map.Entry<String, IndexInfo> entry : info.entrySet()) {
            IndexMeta index = byName.get(entry.getKey());
            if (index == null) {
                if (entry.getValue().expression() && warnedExpressionIndexes.add(
                        schemaName + "|" + tableName + "|" + entry.getKey())) {
                    // Expression-only index: getIndexInfo returns no column name, so it never
                    // became an IndexMeta. Say so once instead of dropping it silently (or
                    // repeating the warning on every metadata poll).
                    log.warn("Expression index '{}' on {}.{} cannot be recreated from column"
                                    + " metadata and will not be created on the target",
                            entry.getKey(), schemaName, tableName);
                }
                continue;
            }
            index.setPredicate(entry.getValue().predicate());
            index.setExpression(entry.getValue().expression());
        }
        return indexes;
    }

    /** Schema-wide partial/expression index facts, cached for a few seconds per schema. */
    private Map<String, Map<String, IndexInfo>> indexInfoFor(Connection conn, String schema) {
        String key = indexCatalogKey(conn, schema);
        IndexCatalog cached = indexCatalogCache.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.loadedAt() < INDEX_CATALOG_TTL_MS) {
            return cached.byTable();
        }
        Map<String, Map<String, IndexInfo>> byTable = readIndexCatalog(conn, schema);
        if (byTable == null) {
            return Map.of();
        }
        // Cache an empty result too: a schema with no partial/filtered indexes would
        // otherwise pay one catalog query per table for exactly the same answer.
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

    private Map<String, Map<String, IndexInfo>> readIndexCatalog(Connection conn, String schema) {
        try {
            return readIndexCatalog(conn, schema, true);
        } catch (SQLException e) {
            // Older forks may not expose pg_index.indkey as an array. Retry without the
            // expression flag: the predicate is what keeps a partial UNIQUE index from
            // being recreated as a stricter full one, so losing only expression detection
            // is far safer than losing both.
            log.debug("Full index catalog query failed for {} ({}); retrying without the"
                    + " expression flag", schema, e.getMessage());
            try {
                return readIndexCatalog(conn, schema, false);
            } catch (SQLException fallbackFailure) {
                log.warn("Could not read partial/expression index catalog for {}: {}",
                        schema, fallbackFailure.getMessage());
                return null;
            }
        }
    }

    private Map<String, Map<String, IndexInfo>> readIndexCatalog(Connection conn, String schema,
                                                                 boolean withExpression)
            throws SQLException {
        String sql = "SELECT i.relname AS index_name, t.relname AS table_name, "
                + "pg_get_expr(ix.indpred, ix.indrelid) AS predicate, "
                + (withExpression
                        ? "(0 = ANY (ix.indkey::smallint[])) AS has_expression"
                        : "FALSE AS has_expression")
                + " FROM pg_index ix "
                + "JOIN pg_class i ON i.oid = ix.indexrelid "
                + "JOIN pg_class t ON t.oid = ix.indrelid "
                + "JOIN pg_namespace n ON n.oid = t.relnamespace "
                + "WHERE n.nspname = ?";
        Map<String, Map<String, IndexInfo>> byTable = new java.util.HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schema);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String indexName = rs.getString(1);
                    String table = rs.getString(2);
                    if (indexName == null || table == null) {
                        continue;
                    }
                    byTable.computeIfAbsent(table.toLowerCase(Locale.ROOT),
                                    ignored -> new java.util.HashMap<>())
                            .put(indexName.toLowerCase(Locale.ROOT),
                                    new IndexInfo(rs.getString(3), rs.getBoolean(4)));
                }
            }
        }
        return byTable;
    }

    /**
     * pgjdbc maps each JDBC type to exactly one {@code relkind} ("TABLE" → 'r',
     * "VIEW" → 'v'). Asking for those alone would hide declarative partitioned tables
     * ('p') and materialized views ('m') from discovery entirely — the picker is a
     * checkbox list, so a user could never select them. {@code getColumns} already
     * accepts both kinds, so widening the listing is enough.
     */
    @Override
    protected String[] tableTypes() {
        return new String[]{"TABLE", "PARTITIONED TABLE"};
    }

    @Override
    protected String[] viewTypes() {
        return new String[]{"VIEW", "MATERIALIZED VIEW"};
    }

    /**
     * The widened type names are understood by pgjdbc; a pgjdbc-derived fork whose
     * {@code getTables} rejects an unknown type must not lose discovery altogether, so
     * the classic listing answers instead of failing the whole cycle.
     */
    @Override
    public List<String> listTableNames(Connection conn, String schema)
            throws SQLException {
        try {
            return super.listTableNames(conn, schema);
        } catch (SQLException e) {
            log.debug("Widened PostgreSQL table listing failed ({}); listing plain tables",
                    e.getMessage());
            return listNames(conn, schema, new String[]{"TABLE"});
        }
    }

    @Override
    public List<String> listViewNames(Connection conn, String schema)
            throws SQLException {
        try {
            return super.listViewNames(conn, schema);
        } catch (SQLException e) {
            log.debug("Widened PostgreSQL view listing failed ({}); listing plain views",
                    e.getMessage());
            return listNames(conn, schema, new String[]{"VIEW"});
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>Always complete: {@code pg_class}/{@code pg_attribute} carry no row-level privilege
     * filter, so every table and every column is listed whatever the account may read.
     */
    @Override
    public boolean schemaListingIsComplete(Connection conn, String schema) {
        return true;
    }

    @Override
    public String resolveDefaultSchema(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT current_schema()")) {
            MetadataTimeouts.apply(ps);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    String schema = rs.getString(1);
                    if (schema != null && !schema.isBlank()) {
                        return schema;
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("current_schema() failed: {}", e.getMessage());
        }
        return "public";
    }

    @Override
    public ViewMeta readView(Connection conn, String schema, String viewName) throws SQLException {
        ViewMeta view = new ViewMeta();
        view.setName(viewName);
        view.setSchema(schema);
        // pg_get_viewdef reproduces the normalized body the server actually stores.
        String sql = "SELECT pg_get_viewdef(c.oid, true) FROM pg_class c "
                + "JOIN pg_namespace n ON n.oid = c.relnamespace "
                + "WHERE n.nspname = ? AND c.relname = ? AND c.relkind IN ('v','m')";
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
            log.warn("Could not read PostgreSQL view definition for {}: {}", viewName, e.getMessage());
        }
        return view;
    }

    @Override
    public ProcedureMeta readProcedure(Connection conn, String schema, String procedureName) throws SQLException {
        ProcedureMeta proc = super.readProcedure(conn, schema, procedureName);
        // prokind: 'f' function, 'p' procedure, 'a' aggregate, 'w' window.
        String sql = "SELECT p.prosrc, pg_get_function_result(p.oid) AS result_type, "
                + "pg_get_functiondef(p.oid) AS full_def, "
                + "CASE WHEN p.prokind = 'p' THEN 'PROCEDURE' ELSE 'FUNCTION' END AS routine_type "
                + "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                + "WHERE n.nspname = ? AND p.proname = ? LIMIT 1";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, procedureName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    proc.setRoutineType(rs.getString("routine_type"));
                    proc.setReturnType(rs.getString("result_type"));
                    // Prefer the complete CREATE statement; it carries the language and volatility.
                    String fullDef = rs.getString("full_def");
                    proc.setDefinition(fullDef != null ? fullDef : rs.getString("prosrc"));
                }
            }
        } catch (SQLException e) {
            // Older PostgreSQL and some forks lack prokind; retry without it.
            log.debug("pg_proc query with prokind failed ({}), retrying legacy form", e.getMessage());
            readProcedureLegacy(conn, schema, procedureName, proc);
        }
        return proc;
    }

    private void readProcedureLegacy(Connection conn, String schema, String procedureName,
                                     ProcedureMeta proc) {
        String sql = "SELECT p.prosrc, pg_get_function_result(p.oid) AS result_type "
                + "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                + "WHERE n.nspname = ? AND p.proname = ? LIMIT 1";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, procedureName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    proc.setRoutineType("FUNCTION");
                    proc.setReturnType(rs.getString("result_type"));
                    proc.setDefinition(rs.getString("prosrc"));
                }
            }
        } catch (SQLException e) {
            log.warn("Could not read routine source for {}: {}", procedureName, e.getMessage());
        }
    }

    @Override
    public long estimateRowCount(Connection conn, String schema, String tableName) throws SQLException {
        String sql = "SELECT c.reltuples::bigint FROM pg_class c "
                + "JOIN pg_namespace n ON n.oid = c.relnamespace "
                + "WHERE n.nspname = ? AND c.relname = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long rows = rs.getLong(1);
                    // reltuples is -1 on a never-analyzed table.
                    if (!rs.wasNull() && rows > 0) {
                        return rows;
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("reltuples estimate failed for {}: {}", tableName, e.getMessage());
        }
        return super.estimateRowCount(conn, schema, tableName);
    }

    @Override
    public boolean reportsTableStats() {
        return true;
    }

    @Override
    public Map<String, MetadataReader.TableStat> estimateTableStats(Connection conn, String schema) {
        // 'r' is a plain table, 'p' a declarative partitioned parent (its size includes the
        // children, so binning by it is right). reltuples is -1 until the table is analyzed
        // on PostgreSQL 14+, which the shared parser reports as unknown rather than as
        // "empty"; on 9.4-13 the same never-analyzed table reads 0, so there a zero stays
        // unknown too.
        return queryTableStats(conn,
                "SELECT c.relname AS TABLE_NAME, c.reltuples::bigint AS ROW_EST,"
                        + " pg_total_relation_size(c.oid) AS TOTAL_BYTES"
                        + " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                        + " WHERE n.nspname = ? AND c.relkind IN ('r', 'p')",
                schemaPattern(schema), zeroRelTuplesMeansEmpty(conn));
    }

    /**
     * True from PostgreSQL 14 on, where a never-analyzed table reports -1 and a zero can only
     * mean an empty table. Unknown or older servers keep the conservative reading (zero is
     * not a usable estimate).
     */
    private static boolean zeroRelTuplesMeansEmpty(Connection conn) {
        try {
            DatabaseMetaData metaData = conn.getMetaData();
            return metaData != null && metaData.getDatabaseMajorVersion() >= 14;
        } catch (SQLException e) {
            return false;
        }
    }
}
