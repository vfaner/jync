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
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;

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

    private record IndexInfo(String predicate, boolean expression, int keyCount,
                             String accessMethod, boolean nullsNotDistinct) {
    }

    private record IndexCatalog(java.util.Map<String, java.util.Map<String, IndexInfo>> byTable,
                                boolean usable) {
    }

    /**
     * Pass-scoped cache: GenericMetadataReader.readAll() reads every table of a schema in
     * one pass, and asking pg_index once per table would add one catalog query per table
     * (200+ on a large schema). The cache lives only for that pass (cleared in finally),
     * never across polls: a DDL that recreates a partial index must be visible immediately,
     * otherwise a stale null predicate would recreate it as a stricter full unique index.
     */
    private final ThreadLocal<java.util.Map<String, IndexCatalog>> passIndexCatalogs =
            new ThreadLocal<>();

    /**
     * PG-family kernels install built-in extensions such as KingbaseES sys_stat_statements
     * (or PostgreSQL pg_stat_statements) into public. Their views/functions are not
     * application objects and cannot normally be recreated on other targets (SETOF record,
     * internal functions). Detect extension membership through pg_depend/pg_extension and
     * exclude those objects from selection and metadata passes for every PG-family source.
     */
    private record ExtensionObjects(Set<String> tables, Set<String> views, Set<String> routines) {
        static final ExtensionObjects EMPTY = new ExtensionObjects(Set.of(), Set.of(), Set.of());

        boolean contains(ObjectType type, String name) {
            if (name == null) {
                return false;
            }
            String lower = name.toLowerCase(Locale.ROOT);
            return switch (type) {
                case TABLE -> tables.contains(lower);
                case VIEW -> views.contains(lower);
                case PROCEDURE, FUNCTION -> routines.contains(lower);
                default -> false;
            };
        }
    }

    private final ThreadLocal<java.util.Map<String, ExtensionObjects>> passExtensionObjects =
            new ThreadLocal<>();

    private record DirectExtensionCache(ExtensionObjects objects, long loadedAt) {
    }

    private static final long DIRECT_EXTENSION_TTL_MS = 30_000L;
    private final java.util.Map<Connection, java.util.Map<String, DirectExtensionCache>>
            directExtensionCache = java.util.Collections.synchronizedMap(
                    new java.util.WeakHashMap<>());

    @Override
    protected void beginMetadataPass(Connection conn, String schema) {
        passIndexCatalogs.set(new java.util.HashMap<>());
        passExtensionObjects.set(new java.util.HashMap<>());
    }

    @Override
    protected void endMetadataPass() {
        passIndexCatalogs.remove();
        passExtensionObjects.remove();
    }

    @Override
    protected boolean isExcludedObject(Connection conn, String schema, ObjectType type,
                                       String name) {
        return extensionObjects(conn, schema).contains(type, name);
    }

    private List<String> withoutExtensionObjects(Connection conn, String schema,
                                                 List<String> names, ObjectType type) {
        ExtensionObjects ext = extensionObjects(conn, schema);
        List<String> kept = new java.util.ArrayList<>(names.size());
        for (String name : names) {
            if (!ext.contains(type, name)) {
                kept.add(name);
            }
        }
        return kept;
    }

    private ExtensionObjects extensionObjects(Connection conn, String schema) {
        String schemaName = schema == null || schema.isBlank() ? "public" : schema;
        java.util.Map<String, ExtensionObjects> pass = passExtensionObjects.get();
        if (pass != null) {
            ExtensionObjects cached = pass.get(schemaName);
            if (cached != null) {
                return cached;
            }
        }
        if (!isPgFamily(conn)) {
            if (pass != null) {
                pass.put(schemaName, ExtensionObjects.EMPTY);
            }
            return ExtensionObjects.EMPTY;
        }
        if (pass == null) {
            long now = System.currentTimeMillis();
            synchronized (directExtensionCache) {
                java.util.Map<String, DirectExtensionCache> bySchema =
                        directExtensionCache.get(conn);
                DirectExtensionCache cached = bySchema == null ? null : bySchema.get(schemaName);
                if (cached != null && now - cached.loadedAt() < DIRECT_EXTENSION_TTL_MS) {
                    return cached.objects();
                }
            }
        }
        ExtensionObjects loaded = readExtensionObjects(conn, schemaName);
        if (pass != null) {
            pass.put(schemaName, loaded);
        } else {
            synchronized (directExtensionCache) {
                java.util.Map<String, DirectExtensionCache> bySchema =
                        directExtensionCache.computeIfAbsent(conn,
                                ignored -> new java.util.HashMap<>());
                if (bySchema.size() >= 32) {
                    bySchema.clear();
                }
                bySchema.put(schemaName, new DirectExtensionCache(loaded,
                        System.currentTimeMillis()));
            }
        }
        return loaded;
    }

    private static boolean isPgFamily(Connection conn) {
        try {
            DatabaseMetaData md = conn.getMetaData();
            String product = md == null ? null : md.getDatabaseProductName();
            if (product == null) {
                return false;
            }
            String lower = product.toLowerCase(Locale.ROOT);
            return lower.contains("postgres") || lower.contains("kingbase")
                    || lower.contains("opengauss") || lower.contains("gauss")
                    || lower.contains("highgo") || lower.contains("vastbase")
                    || lower.contains("oscar") || lower.contains("rasesql")
                    || lower.contains("seabox") || lower.contains("enterprisedb");
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    private ExtensionObjects readExtensionObjects(Connection conn, String schema) {
        Set<String> tables = new java.util.HashSet<>();
        Set<String> views = new java.util.HashSet<>();
        Set<String> routines = new java.util.HashSet<>();
        String relationSql = "SELECT c.relname, c.relkind FROM pg_depend d"
                + " JOIN pg_class c ON c.oid = d.objid"
                + " JOIN pg_namespace n ON n.oid = c.relnamespace"
                + " JOIN pg_extension e ON e.oid = d.refobjid"
                + " WHERE d.deptype = 'e' AND d.classid = 'pg_class'::regclass"
                + " AND n.nspname = ?";
        try (PreparedStatement ps = conn.prepareStatement(relationSql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schema);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String kind = rs.getString(2);
                    if (name == null || kind == null) {
                        continue;
                    }
                    String lower = name.toLowerCase(Locale.ROOT);
                    if ("v".equals(kind) || "m".equals(kind)) {
                        views.add(lower);
                    } else if ("r".equals(kind) || "p".equals(kind)) {
                        tables.add(lower);
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read PG-family extension relations for {}: {}", schema,
                    e.getMessage());
        }
        String routineSql = "SELECT p.proname FROM pg_depend d"
                + " JOIN pg_proc p ON p.oid = d.objid"
                + " JOIN pg_namespace n ON n.oid = p.pronamespace"
                + " JOIN pg_extension e ON e.oid = d.refobjid"
                + " WHERE d.deptype = 'e' AND d.classid = 'pg_proc'::regclass"
                + " AND n.nspname = ?";
        try (PreparedStatement ps = conn.prepareStatement(routineSql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schema);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    if (name != null) {
                        routines.add(name.toLowerCase(Locale.ROOT));
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read PG-family extension routines for {}: {}", schema,
                    e.getMessage());
        }
        return new ExtensionObjects(tables, views, routines);
    }

    /** One WARN per expression index per JVM; a 2-second poll would otherwise flood the log. */
    private final java.util.Set<String> warnedExpressionIndexes =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** One WARN per overloaded routine per JVM (metadata polls repeat the same read). */
    private final java.util.Set<String> warnedOverloadedRoutines =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    private void warnOverloadedRoutine(String schema, String name) {
        String key = schemaPattern(schema) + "|" + name;
        if (warnedOverloadedRoutines.size() > 512) {
            warnedOverloadedRoutines.clear();
        }
        if (warnedOverloadedRoutines.add(key)) {
            log.warn("PostgreSQL routine {}.{} has multiple overloads; Jync's object model is"
                    + " keyed by routine name and syncs only one signature (lowest OID) —"
                    + " create the other overloads manually on the target if needed",
                    schemaPattern(schema), name);
        }
    }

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
    protected TableMeta readTable(Connection conn, String schema, String tableName,
                                  boolean includeDetail, boolean includeForeignKeys)
            throws SQLException {
        if (isExcludedObject(conn, schema, ObjectType.TABLE, tableName)) {
            TableMeta skipped = new TableMeta();
            skipped.setName(tableName);
            skipped.setSchema(schema);
            return skipped;
        }
        return super.readTable(conn, schema, tableName, includeDetail, includeForeignKeys);
    }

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
        IndexCatalog catalog = indexInfoFor(conn, schemaName);
        if (!catalog.usable()) {
            // Without the catalog we cannot tell a partial/expression index from a full
            // one. Creating a full UNIQUE index from a partial source definition would be
            // stricter than the source and cause "duplicate key" failures later; mark the
            // definitions unavailable so StructureSyncService skips them safely instead.
            for (IndexMeta index : indexes) {
                index.setDefinitionUnavailable(true);
            }
            return indexes;
        }
        Map<String, IndexInfo> info = catalog.byTable()
                .getOrDefault(tableName.toLowerCase(Locale.ROOT), Map.of());
        for (IndexMeta index : indexes) {
            IndexInfo catalogInfo = index.getName() == null ? null
                    : info.get(index.getName().toLowerCase(Locale.ROOT));
            if (catalogInfo == null) {
                // The JDBC index list names an index the catalog query did not return: we
                // cannot prove it is not partial/expression, so never fabricate a full
                // unique index from incomplete metadata.
                index.setDefinitionUnavailable(true);
                continue;
            }
            index.setPredicate(catalogInfo.predicate());
            index.setExpression(catalogInfo.expression());
            int keyCount = catalogInfo.keyCount();
            if (keyCount > 0 && keyCount < index.getColumns().size()) {
                // pgjdbc's getIndexInfo returns INCLUDE columns as ordinary key columns;
                // splitting them keeps the unique constraint on the real key columns only.
                index.setIncludeColumns(new java.util.ArrayList<>(
                        index.getColumns().subList(keyCount, index.getColumns().size())));
                index.setColumns(new java.util.ArrayList<>(
                        index.getColumns().subList(0, keyCount)));
            }
            String method = catalogInfo.accessMethod();
            if (method != null && !method.isBlank()
                    && !"btree".equalsIgnoreCase(method.trim())) {
                index.setAccessMethod(method.trim().toLowerCase(Locale.ROOT));
            }
            if (catalogInfo.nullsNotDistinct()) {
                index.setNullsNotDistinct(true);
            }
        }
        for (Map.Entry<String, IndexInfo> entry : info.entrySet()) {
            if (byName.containsKey(entry.getKey())) {
                continue;
            }
            if (entry.getValue().expression() && warnedExpressionIndexes.add(
                    schemaName + "|" + tableName + "|" + entry.getKey())) {
                // Expression-only index: getIndexInfo returns no column name, so it never
                // became an IndexMeta. Say so once instead of dropping it silently (or
                // repeating the warning on every metadata poll).
                log.warn("Expression index '{}' on {}.{} cannot be recreated from column"
                                + " metadata and will not be created on the target",
                        entry.getKey(), schemaName, tableName);
            }
        }
        return indexes;
    }

    /** Schema-wide partial/expression index facts, cached only for one metadata pass. */
    private IndexCatalog indexInfoFor(Connection conn, String schema) {
        java.util.Map<String, IndexCatalog> pass = passIndexCatalogs.get();
        if (pass != null) {
            IndexCatalog cached = pass.get(schema);
            if (cached != null) {
                return cached;
            }
        }
        Map<String, Map<String, IndexInfo>> byTable = readIndexCatalog(conn, schema);
        // A failed (unavailable) catalog is cached for the rest of this pass too, so a
        // schema scan does not retry the same broken query once per table; every such
        // table's indexes are marked unavailable and skipped safely instead.
        IndexCatalog fresh = new IndexCatalog(byTable == null ? Map.of() : byTable,
                byTable != null);
        if (pass != null) {
            pass.put(schema, fresh);
        }
        return fresh;
    }

    private Map<String, Map<String, IndexInfo>> readIndexCatalog(Connection conn, String schema) {
        SQLException first = null;
        // Variant 2: full query (PG15+ / PG11+ / KingbaseES). Variant 1: without
        // indnullsnotdistinct (PG11-14). Variant 0: without expression/key-width columns for
        // older PG-family forks that lack castable indkey or indnkeyatts.
        for (int variant = 2; variant >= 0; variant--) {
            try {
                return readIndexCatalog(conn, schema, variant);
            } catch (SQLException e) {
                if (first == null) {
                    first = e;
                }
                log.debug("Index catalog query variant {} failed for {} ({}); trying a"
                        + " narrower variant", variant, schema, e.getMessage());
            }
        }
        log.warn("Could not read partial/expression index catalog for {}: {}",
                schema, first == null ? "unknown error" : first.getMessage());
        return null;
    }

    private Map<String, Map<String, IndexInfo>> readIndexCatalog(Connection conn, String schema,
                                                                 int variant)
            throws SQLException {
        boolean rich = variant >= 1;
        String sql = "SELECT i.relname AS index_name, t.relname AS table_name, "
                + "pg_get_expr(ix.indpred, ix.indrelid) AS predicate, "
                + (rich ? "(0 = ANY (ix.indkey::smallint[])) AS has_expression"
                        : "FALSE AS has_expression")
                + ", "
                + (rich ? "ix.indnkeyatts AS key_count" : "0 AS key_count")
                + ", "
                + (rich ? "am.amname AS access_method" : "'btree' AS access_method")
                + ", "
                + (variant >= 2 ? "ix.indnullsnotdistinct AS nulls_not_distinct"
                        : "FALSE AS nulls_not_distinct")
                + " FROM pg_index ix "
                + "JOIN pg_class i ON i.oid = ix.indexrelid "
                + (rich ? "JOIN pg_am am ON am.oid = i.relam " : "")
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
                                    new IndexInfo(rs.getString(3), rs.getBoolean(4),
                                            rs.getInt(5), rs.getString(6), rs.getBoolean(7)));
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
        List<String> names;
        try {
            names = super.listTableNames(conn, schema);
        } catch (SQLException e) {
            log.debug("Widened PostgreSQL table listing failed ({}); listing plain tables",
                    e.getMessage());
            names = listNames(conn, schema, new String[]{"TABLE"});
        }
        return withoutExtensionObjects(conn, schema, names, ObjectType.TABLE);
    }

    @Override
    public List<String> listViewNames(Connection conn, String schema)
            throws SQLException {
        List<String> names;
        try {
            names = super.listViewNames(conn, schema);
        } catch (SQLException e) {
            log.debug("Widened PostgreSQL view listing failed ({}); listing plain views",
                    e.getMessage());
            names = listNames(conn, schema, new String[]{"VIEW"});
        }
        return withoutExtensionObjects(conn, schema, names, ObjectType.VIEW);
    }

    @Override
    public List<String> listProcedureNames(Connection conn, String schema) throws SQLException {
        return withoutExtensionObjects(conn, schema,
                super.listProcedureNames(conn, schema), ObjectType.PROCEDURE);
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
        String sql = "SELECT pg_get_viewdef(c.oid, true), c.relkind FROM pg_class c "
                + "JOIN pg_namespace n ON n.oid = c.relnamespace "
                + "WHERE n.nspname = ? AND c.relname = ? AND c.relkind IN ('v','m')";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, viewName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    view.setDefinition(rs.getString(1));
                    view.setMaterialized("m".equalsIgnoreCase(rs.getString(2)));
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
                + "WHERE n.nspname = ? AND p.proname = ? ORDER BY p.oid LIMIT 2";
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
                    if (rs.next()) {
                        warnOverloadedRoutine(schema, procedureName);
                    }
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
                + "WHERE n.nspname = ? AND p.proname = ? ORDER BY p.oid LIMIT 2";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, schemaPattern(schema));
            ps.setString(2, procedureName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    proc.setRoutineType("FUNCTION");
                    proc.setReturnType(rs.getString("result_type"));
                    proc.setDefinition(rs.getString("prosrc"));
                    if (rs.next()) {
                        warnOverloadedRoutine(schema, procedureName);
                    }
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
