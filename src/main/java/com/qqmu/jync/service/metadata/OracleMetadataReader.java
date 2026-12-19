package com.qqmu.jync.service.metadata;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;

import lombok.extern.slf4j.Slf4j;

/**
 * Oracle-family reader: Oracle, 达梦 (DM) and 崖山 (YashanDB), which keep the same
 * dictionary layout ({@code ALL_VIEWS}, {@code ALL_SOURCE}, {@code ALL_OBJECTS}).
 *
 * <p>Oracle has no catalogs, so the catalog argument is always null and the schema is the
 * owner. View text lives in {@code ALL_VIEWS.TEXT} and routine source in
 * {@code ALL_SOURCE}, which must be reassembled line by line.
 */
@Component
@Slf4j
public class OracleMetadataReader extends GenericMetadataReader {

    /** Schema-wide comment cache for one readAll pass; thread-local per reader bean. */
    private static final class PreloadedComments {
        private final Map<String, String> tableComments = new HashMap<>();
        private final Map<String, Map<String, String>> columnComments = new HashMap<>();
    }

    private final ThreadLocal<PreloadedComments> preloadedComments = new ThreadLocal<>();

    /**
     * DM installs internal temp tables ({@code ##PLAN_TABLE}, {@code ##HISTOGRAMS_TABLE})
     * and system-generated procedures in the default SYSDBA schema with {@code GENERATED='Y'}.
     * They are not application objects; exclude them from listings and legacy selections.
     */
    private record DmExcluded(boolean dm, Set<String> routines) {
        static final DmExcluded NOT_DM = new DmExcluded(false, Set.of());

        boolean excludes(ObjectType type, String name) {
            if (!dm || name == null) {
                return false;
            }
            if (type == ObjectType.TABLE) {
                return name.startsWith("##");
            }
            if (type == ObjectType.PROCEDURE || type == ObjectType.FUNCTION) {
                return routines.contains(name.toUpperCase(Locale.ROOT));
            }
            return false;
        }
    }

    private final ThreadLocal<Map<String, DmExcluded>> passDmExcluded = new ThreadLocal<>();

    @Override
    protected boolean isSystemObject(String catalog, String schema, String name) {
        if (super.isSystemObject(catalog, schema, name)) {
            return true;
        }
        if (name == null) {
            return false;
        }
        String upper = name.toUpperCase(Locale.ROOT);
        // Engine-generated objects inside a user schema, recognised only for Oracle family.
        return upper.startsWith("BIN$")           // recycle bin
                || upper.startsWith("MLOG$")      // materialized view logs
                || upper.startsWith("RUPD$")      // updatable MV logs
                || upper.startsWith("MVIEW$_")    // MV internals
                || upper.startsWith("SYS_IOT_");  // IOT overflow tables
    }

    @Override
    protected boolean isExcludedObject(Connection conn, String schema, ObjectType type,
                                       String name) {
        if (type != ObjectType.TABLE && type != ObjectType.PROCEDURE
                && type != ObjectType.FUNCTION) {
            return false;
        }
        return dmExcluded(conn, schema).excludes(type, name);
    }

    @Override
    public List<String> listTableNames(Connection conn, String schema) throws SQLException {
        List<String> names = super.listTableNames(conn, schema);
        if (names.isEmpty() || !isDmProduct(conn)) {
            return names;
        }
        List<String> kept = new ArrayList<>(names.size());
        for (String name : names) {
            if (!name.startsWith("##")) {
                kept.add(name);
            }
        }
        return kept;
    }

    @Override
    public List<String> listProcedureNames(Connection conn, String schema) throws SQLException {
        List<String> names = super.listProcedureNames(conn, schema);
        if (names.isEmpty()) {
            return names;
        }
        DmExcluded excluded = dmExcluded(conn, schema);
        if (!excluded.dm() || excluded.routines().isEmpty()) {
            return names;
        }
        List<String> kept = new ArrayList<>(names.size());
        for (String name : names) {
            if (!excluded.excludes(ObjectType.PROCEDURE, name)) {
                kept.add(name);
            }
        }
        return kept;
    }

    private DmExcluded dmExcluded(Connection conn, String schema) {
        String key = schema == null ? "" : schema.toUpperCase(Locale.ROOT);
        Map<String, DmExcluded> pass = passDmExcluded.get();
        if (pass != null) {
            DmExcluded cached = pass.get(key);
            if (cached != null) {
                return cached;
            }
        }
        DmExcluded loaded = loadDmExcluded(conn, schema);
        if (pass != null) {
            pass.put(key, loaded);
        }
        return loaded;
    }

    private DmExcluded loadDmExcluded(Connection conn, String schema) {
        if (!isDmProduct(conn)) {
            return DmExcluded.NOT_DM;
        }
        Set<String> routines = new LinkedHashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT OBJECT_NAME FROM ALL_OBJECTS WHERE OWNER = NVL(?, USER)"
                        + " AND OBJECT_TYPE IN ('PROCEDURE','FUNCTION') AND GENERATED = 'Y'")) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, upperOrNull(schema));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    if (name != null) {
                        routines.add(name.toUpperCase(Locale.ROOT));
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read DM system routines for {}: {}", schema, e.getMessage());
        }
        return new DmExcluded(true, Set.copyOf(routines));
    }

    private boolean isDmProduct(Connection conn) {
        try {
            DatabaseMetaData md = conn.getMetaData();
            String product = md == null ? null : md.getDatabaseProductName();
            return product != null && product.toUpperCase(Locale.ROOT).contains("DM");
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read database product name to filter DM system objects: {}",
                    e.getMessage());
            return false;
        }
    }

    @Override
    protected void preloadTableComments(Connection conn, String schema, List<String> tableNames) {
        try {
            PreloadedComments cache = new PreloadedComments();
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT TABLE_NAME, COMMENTS FROM ALL_TAB_COMMENTS "
                            + "WHERE OWNER = NVL(?, USER)")) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String name = rs.getString(1);
                        if (name != null) {
                            // Store the exact dictionary spelling plus an empty marker for
                            // commentless objects: a case-sensitive DM schema can hold both
                            // `orders` and `ORDERS`, and the marker stops a missing comment on
                            // one from falling back to the other's comment.
                            String comment = rs.getString(2);
                            cache.tableComments.put(name,
                                    comment == null || comment.isBlank() ? "" : comment);
                        }
                    }
                }
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT TABLE_NAME, COLUMN_NAME, COMMENTS FROM ALL_COL_COMMENTS "
                            + "WHERE OWNER = NVL(?, USER)")) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String table = rs.getString(1);
                        String column = rs.getString(2);
                        if (table == null || column == null) {
                            continue;
                        }
                        String comment = rs.getString(3);
                        cache.columnComments
                                .computeIfAbsent(table, k -> new HashMap<>())
                                .put(column, comment == null || comment.isBlank() ? "" : comment);
                    }
                }
            }
            preloadedComments.set(cache);
        } catch (SQLException | RuntimeException e) {
            // Keep direct callers and failed preloads on the per-table fallback.
            preloadedComments.remove();
            log.debug("Oracle-family comment preload failed for {}: {}",
                    upperOrNull(schema), e.getMessage());
        }
    }

    @Override
    protected void clearPreloadedTableComments() {
        preloadedComments.remove();
    }

    @Override
    public boolean supports(DatabaseType type) {
        return type == DatabaseType.ORACLE
                || type == DatabaseType.DM
                || type == DatabaseType.YASHANDB;
    }

    @Override
    protected String catalogFor(Connection conn, String schema) {
        return null;
    }

    @Override
    protected String schemaPattern(String schema) {
        // Oracle stores unquoted identifiers folded to upper case.
        return schema == null || schema.isBlank() ? null : schema.toUpperCase(Locale.ROOT);
    }

    @Override
    public String resolveDefaultSchema(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT USER FROM DUAL")) {
            MetadataTimeouts.apply(ps);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getString(1);
                }
            }
        } catch (SQLException e) {
            log.debug("SELECT USER failed: {}", e.getMessage());
        }
        return super.resolveDefaultSchema(conn);
    }

    /**
     * {@inheritDoc}
     *
     * <p>{@code ALL_TABLES} and {@code ALL_TAB_COLUMNS} are filtered by the account's object
     * privileges, and Oracle answers {@code ORA-00942} for a dropped table and for a revoked
     * grant alike. Two accounts still see the whole schema: its owner, and one holding
     * {@code SELECT ANY TABLE} (role-granted privileges are enabled in the session and
     * appear in {@code SESSION_PRIVS}). Any other account keeps the target table.
     */
    @Override
    public boolean schemaListingIsComplete(Connection conn, String schema) {
        try (PreparedStatement ps = conn.prepareStatement("SELECT USER FROM DUAL")) {
            MetadataTimeouts.apply(ps);
            try (ResultSet rs = ps.executeQuery()) {
                String user = rs.next() ? rs.getString(1) : null;
                if (user != null && user.equalsIgnoreCase(schema)) {
                    return true;                // the schema owner sees all of its tables
                }
            }
            try (PreparedStatement priv = conn.prepareStatement(
                    "SELECT COUNT(*) FROM SESSION_PRIVS WHERE PRIVILEGE = 'SELECT ANY TABLE'")) {
                MetadataTimeouts.apply(priv);
                try (ResultSet rs = priv.executeQuery()) {
                    return rs.next() && rs.getInt(1) > 0;
                }
            }
        } catch (SQLException e) {
            log.debug("Could not probe Oracle schema visibility; drops stay conservative: {}",
                    e.getMessage());
        }
        return false;
    }

    /**
     * Adds the {@code ROWDEPENDENCIES} probe to the generic table read.
     *
     * <p>Only real Oracle is whitelisted: 达梦 and 崖山 mimic the dictionary layout (this
     * reader serves all three), but {@code ORA_ROWSCN} row-level semantics are an Oracle
     * guarantee, so on the look-alikes the flag stays null and the cursor resolver never
     * offers the SCN strategy. The probe failure is non-fatal for the same reason — an
     * unreadable dictionary must not fail the whole metadata read.
     */
    @Override
    protected List<IndexMeta> readIndexes(Connection conn, String schema, String tableName,
                                          Set<String> pkColumnsUpper) {
        List<IndexMeta> indexes = super.readIndexes(conn, schema, tableName, pkColumnsUpper);
        List<IndexMeta> kept = new ArrayList<>(indexes.size());
        for (IndexMeta index : indexes) {
            String name = index.getName();
            if (name != null) {
                String upper = name.toUpperCase(Locale.ROOT);
                if (upper.startsWith("SYS_IL") || upper.startsWith("SYS_IOT")
                        || upper.startsWith("SYS_LOB") || upper.startsWith("BIN$")
                        || upper.startsWith("MLOG$") || upper.startsWith("RUPD$")
                        || upper.startsWith("MVIEW$_")) {
                    continue;
                }
            }
            kept.add(index);
        }
        return kept;
    }

    @Override
    protected TableMeta readTable(Connection conn, String schema, String tableName,
                                  boolean includeDetail, boolean includeForeignKeys)
            throws SQLException {
        if (tableName != null && tableName.startsWith("##") && isDmProduct(conn)) {
            TableMeta skipped = new TableMeta();
            skipped.setName(tableName);
            skipped.setSchema(schema);
            return skipped;
        }
        TableMeta table = super.readTable(conn, schema, tableName, includeDetail,
                includeForeignKeys);
        if (table != null) {
            if (includeDetail) {
                // The dictionary is the only reliable source of comments here: ojdbc returns
                // REMARKS as null unless the connection was opened with remarksReporting=true,
                // and 达梦/崖山 follow the same default. Comments feed only the structural
                // diff, so the reduced data read skips both queries.
                readComments(conn, schema, tableName, table);
            }
            // The row-level probe stays in both modes: CursorStrategyResolver chooses the SCN
            // cursor strategy from it, and the data path runs with structure sync off too.
            if (isOracleProduct(conn)) {
                table.setRowLevelScn(probeRowDependencies(conn, schema, tableName));
            }
        }
        return table;
    }

    /**
     * Fills table and column comments from {@code ALL_TAB_COMMENTS} / {@code ALL_COL_COMMENTS},
     * which all three Oracle-family products implement. A comment found here wins over the
     * driver's REMARKS; a missing or unreadable dictionary leaves the existing values alone
     * and never fails the metadata read.
     */
    void readComments(Connection conn, String schema, String tableName, TableMeta table) {
        PreloadedComments cache = preloadedComments.get();
        if (cache != null) {
            String fallbackTable = tableName.toUpperCase(Locale.ROOT);
            String tableComment = cache.tableComments.containsKey(tableName)
                    ? cache.tableComments.get(tableName)
                    : cache.tableComments.get(fallbackTable);
            if (tableComment != null && !tableComment.isBlank()) {
                table.setRemarks(tableComment);
            }
            if (table.getColumns() != null && !table.getColumns().isEmpty()) {
                Map<String, String> columnComments = cache.columnComments.containsKey(tableName)
                        ? cache.columnComments.get(tableName)
                        : cache.columnComments.get(fallbackTable);
                if (columnComments != null) {
                    for (ColumnMeta column : table.getColumns()) {
                        String name = column.getName();
                        if (name == null) {
                            continue;
                        }
                        String comment = columnComments.containsKey(name)
                                ? columnComments.get(name)
                                : columnComments.get(name.toUpperCase(Locale.ROOT));
                        if (comment != null && !comment.isBlank()) {
                            column.setRemarks(comment);
                        }
                    }
                }
            }
            return;
        }
        String tableSql = "SELECT COMMENTS FROM ALL_TAB_COMMENTS "
                + "WHERE OWNER = NVL(?, USER) AND TABLE_NAME = ?";
        for (String candidate : nameCandidates(tableName)) {
            try (PreparedStatement ps = conn.prepareStatement(tableSql)) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                ps.setString(2, candidate);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        String comment = rs.getString(1);
                        if (comment != null && !comment.isBlank()) {
                            table.setRemarks(comment);
                        }
                        // The row proves this exact spelling exists; do not fall back to a
                        // differently-cased sibling just because its comment is empty.
                        break;
                    }
                }
            } catch (SQLException e) {
                log.debug("ALL_TAB_COMMENTS read failed for {}: {}", tableName, e.getMessage());
                break;
            }
        }

        if (table.getColumns() == null || table.getColumns().isEmpty()) {
            return;
        }
        String columnSql = "SELECT COLUMN_NAME, COMMENTS FROM ALL_COL_COMMENTS "
                + "WHERE OWNER = NVL(?, USER) AND TABLE_NAME = ?";
        for (String candidate : nameCandidates(tableName)) {
            try (PreparedStatement ps = conn.prepareStatement(columnSql)) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                ps.setString(2, candidate);
                boolean found = false;
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        found = true;
                        String name = rs.getString(1);
                        String comment = rs.getString(2);
                        if (name == null || comment == null || comment.isBlank()) {
                            continue;
                        }
                        table.column(name).ifPresent(col -> col.setRemarks(comment));
                    }
                }
                if (found) {
                    break;
                }
            } catch (SQLException e) {
                log.debug("ALL_COL_COMMENTS read failed for {}: {}", tableName, e.getMessage());
                break;
            }
        }
    }

    private boolean isOracleProduct(Connection conn) {
        try {
            String product = conn.getMetaData().getDatabaseProductName();
            return product != null && product.toLowerCase().contains("oracle");
        } catch (SQLException e) {
            log.debug("Could not read database product name: {}", e.getMessage());
            return false;
        }
    }

    /** {@code ALL_TABLES.DEPENDENCIES}: ENABLED = row-level SCN, DISABLED = block-level. */
    private Boolean probeRowDependencies(Connection conn, String schema, String tableName) {
        String sql = "SELECT DEPENDENCIES FROM ALL_TABLES "
                + "WHERE OWNER = NVL(?, USER) AND TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, upperOrNull(schema));
            ps.setString(2, tableName.toUpperCase(Locale.ROOT));
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return "ENABLED".equalsIgnoreCase(rs.getString(1));
                }
            }
        } catch (SQLException e) {
            log.debug("ROWDEPENDENCIES probe failed for {}: {}", tableName, e.getMessage());
        }
        return null;
    }

    @Override
    public ViewMeta readView(Connection conn, String schema, String viewName) throws SQLException {
        ViewMeta view = new ViewMeta();
        view.setName(viewName);
        view.setSchema(schema);
        String sql = "SELECT TEXT FROM ALL_VIEWS WHERE OWNER = NVL(?, USER) AND VIEW_NAME = ?";
        for (String candidate : nameCandidates(viewName)) {
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                ps.setString(2, candidate);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        // TEXT is LONG; the driver surfaces it as a string here.
                        String text = rs.getString(1);
                        if (text != null && !text.isBlank()) {
                            view.setDefinition(text);
                            break;
                        }
                    }
                }
            } catch (SQLException e) {
                log.warn("Could not read Oracle view text for {}: {}", viewName, e.getMessage());
                break;
            }
        }
        return view;
    }

    @Override
    public ProcedureMeta readProcedure(Connection conn, String schema, String procedureName) throws SQLException {
        ProcedureMeta proc = super.readProcedure(conn, schema, procedureName);

        String typeSql = "SELECT OBJECT_TYPE FROM ALL_OBJECTS "
                + "WHERE OWNER = NVL(?, USER) AND OBJECT_NAME = ? "
                + "AND OBJECT_TYPE IN ('PROCEDURE','FUNCTION')";
        String resolvedName = procedureName;
        for (String candidate : nameCandidates(procedureName)) {
            try (PreparedStatement ps = conn.prepareStatement(typeSql)) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                ps.setString(2, candidate);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        proc.setRoutineType(rs.getString(1));
                        resolvedName = candidate;
                        break;
                    }
                }
            } catch (SQLException e) {
                log.debug("ALL_OBJECTS routine lookup failed for {}: {}", procedureName,
                        e.getMessage());
                break;
            }
        }

        // ALL_SOURCE holds one row per source line; LINE ordering must be preserved.
        // DM stores both procedures and functions under TYPE='PROC' (measured on DM8), while
        // Oracle uses PROCEDURE/FUNCTION; accept all four spellings.
        String srcSql = "SELECT TEXT FROM ALL_SOURCE WHERE OWNER = NVL(?, USER) "
                + "AND NAME = ? AND TYPE IN ('PROCEDURE','FUNCTION','PROC','FUNC') "
                + "ORDER BY LINE";
        StringBuilder body = new StringBuilder();
        try (PreparedStatement ps = conn.prepareStatement(srcSql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, upperOrNull(schema));
            ps.setString(2, resolvedName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String line = rs.getString(1);
                    if (line != null) {
                        body.append(line);
                    }
                }
            }
        } catch (SQLException e) {
            log.warn("Could not read Oracle source for {}: {}", procedureName, e.getMessage());
        }
        if (body.length() > 0) {
            proc.setDefinition(body.toString());
        }
        return proc;
    }

    @Override
    public long estimateRowCount(Connection conn, String schema, String tableName) throws SQLException {
        String sql = "SELECT NUM_ROWS FROM ALL_TABLES WHERE OWNER = NVL(?, USER) AND TABLE_NAME = ?";
        for (String candidate : nameCandidates(tableName)) {
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                ps.setString(2, candidate);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        long rows = rs.getLong(1);
                        // NUM_ROWS is null until statistics have been gathered.
                        if (!rs.wasNull() && rows > 0) {
                            return rows;
                        }
                    }
                }
            } catch (SQLException e) {
                log.debug("ALL_TABLES estimate failed for {}: {}", tableName, e.getMessage());
                break;
            }
        }
        return super.estimateRowCount(conn, schema, tableName);
    }

    @Override
    public boolean reportsTableStats() {
        return true;
    }

    @Override
    public Map<String, MetadataReader.TableStat> estimateTableStats(Connection conn, String schema) {
        // NUM_ROWS and AVG_ROW_LEN come from the same dictionary row, so the byte estimate
        // costs nothing extra. Both are null until the table has been analyzed, and the product
        // is selected through ALL_TABLES so a schema the account cannot see simply returns
        // fewer rows rather than failing the whole listing.
        Map<String, MetadataReader.TableStat> stats = queryTableStats(conn,
                "SELECT TABLE_NAME, NUM_ROWS AS ROW_EST,"
                        + " NUM_ROWS * AVG_ROW_LEN AS TOTAL_BYTES"
                        + " FROM ALL_TABLES WHERE OWNER = NVL(?, USER)",
                upperOrNull(schema), true);
        if (!stats.isEmpty()) {
            return stats;
        }
        // DM and YashanDB keep Oracle's ALL_TABLES shape except AVG_ROW_LEN, so the combined
        // query above fails there entirely — losing the row estimate too and silently
        // disabling the small-table fast path and size-based chunking. Retry with the row
        // count alone; the byte budget falls back to the declared column widths.
        return queryTableStats(conn,
                "SELECT TABLE_NAME, NUM_ROWS AS ROW_EST, NULL AS TOTAL_BYTES"
                        + " FROM ALL_TABLES WHERE OWNER = NVL(?, USER)",
                upperOrNull(schema), true);
    }

    private String upperOrNull(String s) {
        return s == null || s.isBlank() ? null : s.toUpperCase(Locale.ROOT);
    }

    /**
     * Oracle stores unquoted identifiers upper-cased, while DM (with CASE_SENSITIVE=1) and
     * quoted Oracle objects keep the exact spelling. Query the reported spelling first, then
     * the upper-case form as the Oracle fallback; identical names are not queried twice.
     */
    private static List<String> nameCandidates(String name) {
        if (name == null || name.isBlank()) {
            return List.of();
        }
        String upper = name.toUpperCase(Locale.ROOT);
        return upper.equals(name) ? List.of(name) : List.of(name, upper);
    }

    /**
     * Finds autoincrement columns JDBC's {@code IS_AUTOINCREMENT} misses on Oracle-family
     * servers:
     * <ul>
     *   <li>12c+ identity columns listed in {@code ALL_TAB_IDENTITY_COLS} (drivers older than
     *       the server may leave IS_AUTOINCREMENT empty);</li>
     *   <li>the pre-12c idiom — an enabled BEFORE-INSERT row trigger that pulls a sequence's
     *       NEXTVAL into {@code :NEW.col}.</li>
     * </ul>
     * Each probe degrades independently: a missing dictionary view (11g, or a look-alike that
     * does not expose it) only disables that probe.
     */
    /** Schema-wide identity/trigger dictionaries loaded once per readAll pass. */
    private record IdentityPass(Map<String, Set<String>> identityColumns,
                                Map<String, List<String>> triggerBodies) {
    }

    private final ThreadLocal<IdentityPass> identityPass = new ThreadLocal<>();

    @Override
    protected void beginMetadataPass(Connection conn, String schema) {
        super.beginMetadataPass(conn, schema);
        identityPass.set(loadIdentityPass(conn, schema));
        preloadedComments.remove();
        passDmExcluded.set(new HashMap<>());
    }

    @Override
    protected void endMetadataPass() {
        identityPass.remove();
        preloadedComments.remove();
        passDmExcluded.remove();
        super.endMetadataPass();
    }

    private IdentityPass loadIdentityPass(Connection conn, String schema) {
        Map<String, Set<String>> identities = null;
        String identitySql = "SELECT TABLE_NAME, COLUMN_NAME FROM ALL_TAB_IDENTITY_COLS "
                + "WHERE OWNER = NVL(?, USER)";
        try (PreparedStatement ps = conn.prepareStatement(identitySql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, upperOrNull(schema));
            identities = new HashMap<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String tableName = rs.getString(1);
                    String column = rs.getString(2);
                    if (tableName != null && column != null) {
                        identities.computeIfAbsent(tableName.toUpperCase(Locale.ROOT),
                                key -> new LinkedHashSet<>())
                                .add(column.toUpperCase(Locale.ROOT));
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("ALL_TAB_IDENTITY_COLS pass probe failed: {}", e.getMessage());
        }
        Map<String, List<String>> triggers = null;
        // No TRIGGER_TYPE here: Oracle stores BEFORE/EACH ROW in it, DM8's ALL_TRIGGERS
        // has TRIGGERING_TYPE instead, and DM reports STATUS='Y' rather than 'ENABLED'.
        // The body heuristic below only accepts a :NEW assignment from NEXTVAL, which a
        // statement-level or AFTER trigger cannot provide.
        String triggerSql = "SELECT TABLE_NAME, TRIGGER_BODY FROM ALL_TRIGGERS "
                + "WHERE OWNER = NVL(?, USER) AND STATUS IN ('ENABLED', 'Y') "
                + "AND INSTR(UPPER(TRIGGERING_EVENT), 'INSERT') > 0";
        try (PreparedStatement ps = conn.prepareStatement(triggerSql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, upperOrNull(schema));
            triggers = new HashMap<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String tableName = rs.getString(1);
                    String body = rs.getString(2);
                    if (tableName != null && body != null && !body.isBlank()) {
                        triggers.computeIfAbsent(tableName.toUpperCase(Locale.ROOT),
                                key -> new ArrayList<>()).add(body);
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("ALL_TRIGGERS pass probe failed: {}", e.getMessage());
        }
        return new IdentityPass(identities, triggers);
    }

    @Override
    protected void enrichAutoIncrementColumns(Connection conn, String schema, TableMeta table) {
        List<ColumnMeta> columns = table.getColumns();
        if (columns == null || columns.isEmpty()) {
            return;
        }
        Set<String> identityColumns = new LinkedHashSet<>();
        identityColumns.addAll(queryIdentityColumns(conn, schema, table.getName()));
        identityColumns.addAll(identityColumnsFromTriggers(
                columnNamesUpperCase(columns), queryInsertTriggerBodies(conn, schema, table.getName())));
        if (identityColumns.isEmpty()) {
            return;
        }
        for (ColumnMeta column : columns) {
            if (column.getName() != null
                    && identityColumns.contains(column.getName().toUpperCase(Locale.ROOT))) {
                column.setAutoIncrement(true);
            }
        }
    }

    private static List<String> columnNamesUpperCase(List<ColumnMeta> columns) {
        return columns.stream()
                .map(ColumnMeta::getName)
                .filter(name -> name != null && !name.isBlank())
                .map(name -> name.toUpperCase(Locale.ROOT))
                .toList();
    }

    /** {@code ALL_TAB_IDENTITY_COLS} (12c+); empty on servers without the view. */
    private Set<String> queryIdentityColumns(Connection conn, String schema, String tableName) {
        IdentityPass pass = identityPass.get();
        if (pass != null && pass.identityColumns() != null) {
            Set<String> cached = pass.identityColumns()
                    .get(tableName == null ? "" : tableName.toUpperCase(Locale.ROOT));
            return cached == null ? Set.of() : cached;
        }
        Set<String> columns = new LinkedHashSet<>();
        String sql = "SELECT COLUMN_NAME FROM ALL_TAB_IDENTITY_COLS "
                + "WHERE OWNER = NVL(?, USER) AND TABLE_NAME = ?";
        for (String candidate : nameCandidates(tableName)) {
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                ps.setString(2, candidate);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String name = rs.getString(1);
                        if (name != null) {
                            columns.add(name.toUpperCase(Locale.ROOT));
                        }
                    }
                }
                if (!columns.isEmpty()) {
                    break;
                }
            } catch (SQLException e) {
                // ORA-00942: view absent on 11g or on look-alikes that do not provide it.
                log.debug("ALL_TAB_IDENTITY_COLS probe failed for {}: {}", tableName,
                        e.getMessage());
                break;
            }
        }
        return columns;
    }

    /**
     * Bodies of enabled BEFORE-INSERT triggers attached to the table. Timing is read from
     * TRIGGER_TYPE ({@code BEFORE ...}) rather than the BEFORE_ROW flag: measured on 26ai,
     * the BEFORE_STATEMENT/BEFORE_ROW/AFTER_* columns are left 'NO' even for a trigger whose
     * TRIGGER_TYPE is 'BEFORE EACH ROW'. This stays precise anyway — a statement-level
     * trigger cannot reference :NEW (it would not compile), so the {@code :NEW.col + NEXTVAL}
     * body heuristic alone admits only row-level before-insert fillers. On a look-alike whose
     * ALL_TRIGGERS lacks TRIGGER_TYPE the whole query fails and this probe silently degrades.
     */
    private List<String> queryInsertTriggerBodies(Connection conn, String schema, String tableName) {
        IdentityPass pass = identityPass.get();
        if (pass != null && pass.triggerBodies() != null) {
            List<String> cached = pass.triggerBodies()
                    .get(tableName == null ? "" : tableName.toUpperCase(Locale.ROOT));
            return cached == null ? List.of() : cached;
        }
        List<String> bodies = new ArrayList<>();
        String sql = "SELECT TRIGGER_BODY FROM ALL_TRIGGERS "
                + "WHERE OWNER = NVL(?, USER) AND TABLE_NAME = ? "
                + "AND STATUS IN ('ENABLED', 'Y') "
                + "AND INSTR(UPPER(TRIGGERING_EVENT), 'INSERT') > 0";
        for (String candidate : nameCandidates(tableName)) {
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                MetadataTimeouts.apply(ps);
                ps.setString(1, upperOrNull(schema));
                ps.setString(2, candidate);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        // TRIGGER_BODY is LONG; the driver surfaces it as a string here.
                        String body = rs.getString(1);
                        if (body != null && !body.isBlank()) {
                            bodies.add(body);
                        }
                    }
                }
                if (!bodies.isEmpty()) {
                    break;
                }
            } catch (SQLException e) {
                log.debug("ALL_TRIGGERS identity probe failed for {}: {}", tableName,
                        e.getMessage());
                break;
            }
        }
        return bodies;
    }

    private static final Pattern NEXTVAL = Pattern.compile("\\.NEXTVAL", Pattern.CASE_INSENSITIVE);

    /**
     * Heuristic behind trigger-based autoincrement detection: among {@code columnNames}, a
     * column is autoincrement when an enabled BEFORE-INSERT trigger body both references a
     * sequence ({@code seq.NEXTVAL}) and assigns it into {@code :NEW.col} — via
     * {@code SELECT ... INTO :NEW.col} or {@code :NEW.col := seq.NEXTVAL}. Audit triggers that
     * touch {@code :NEW} without a sequence, and bodies without NEXTVAL, match nothing.
     *
     * @param columnNames    candidate column names, used verbatim as the result set members
     * @param triggerBodies enabled BEFORE-INSERT trigger source bodies, nulls tolerated
     * @return columns (canonical spelling from {@code columnNames}) filled from a sequence
     */
    public static Set<String> identityColumnsFromTriggers(List<String> columnNames,
                                                          List<String> triggerBodies) {
        Set<String> marked = new LinkedHashSet<>();
        if (columnNames == null || columnNames.isEmpty() || triggerBodies == null) {
            return marked;
        }
        for (String body : triggerBodies) {
            if (body == null || body.isBlank() || !NEXTVAL.matcher(body).find()) {
                continue;
            }
            for (String column : columnNames) {
                if (column == null || column.isBlank() || marked.contains(column)) {
                    continue;
                }
                String quoted = Pattern.quote(column);
                // SELECT seq.NEXTVAL INTO :NEW.col  (optionally double-quoted)
                Pattern into = Pattern.compile(
                        "INTO\\s+:NEW\\.\"?" + quoted + "\"?(?![A-Z0-9_$#])",
                        Pattern.CASE_INSENSITIVE);
                // :NEW.col := seq.NEXTVAL
                Pattern assign = Pattern.compile(
                        ":NEW\\.\"?" + quoted + "\"?\\s*:=[^;]*\\.NEXTVAL",
                        Pattern.CASE_INSENSITIVE);
                if (into.matcher(body).find() || assign.matcher(body).find()) {
                    marked.add(column);
                }
            }
        }
        return marked;
    }
}
