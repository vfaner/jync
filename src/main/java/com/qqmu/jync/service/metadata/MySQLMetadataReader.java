package com.qqmu.jync.service.metadata;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;

import lombok.extern.slf4j.Slf4j;

/**
 * MySQL-family reader: MySQL, MariaDB, OceanBase (MySQL mode), TiDB and GBase, which all
 * speak the MySQL protocol and share its catalog layout.
 *
 * <p>MySQL exposes the database as the JDBC <em>catalog</em> and leaves schema null, so the
 * catalog/schema pairing is inverted relative to the generic reader. View and routine
 * bodies come from {@code information_schema}.
 */
@Component
@Slf4j
public class MySQLMetadataReader extends GenericMetadataReader {

    @Override
    public boolean supports(DatabaseType type) {
        return type == DatabaseType.MYSQL
                || type == DatabaseType.MARIADB
                || type == DatabaseType.GBASE
                || type == DatabaseType.OCEANBASE
                || type == DatabaseType.TIDB
                || type == DatabaseType.GOLDENDB
                || type == DatabaseType.TDSQL
                || type == DatabaseType.POLARDB
                || type == DatabaseType.GREATDB
                || type == DatabaseType.UPDRDB
                || type == DatabaseType.KUNDB;
    }

    /**
     * Connector/J leaves {@code getTables().REMARKS} blank for MySQL 5.7 servers (8.0
     * populates it), while column comments always arrive — the asymmetry users see as
     * "表注释有时不同步". When the driver gave no comment, fall back to
     * {@code information_schema.TABLES.TABLE_COMMENT}. The whole schema is read once per
     * five minutes (one extra query per schema, not one per table per cycle), and a source
     * that cannot answer keeps today's blank comment instead of failing the table read.
     */
    private static final long COMMENT_TTL_MS = 5 * 60 * 1000L;
    /** Bound the per-connection schema caches; long-running multi-source deployments rotate URLs. */
    private static final int CACHE_MAX_ENTRIES = 64;

    private record CommentCache(Map<String, String> comments, long loadedAt) {
    }

    private final java.util.Map<String, CommentCache> commentCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    private record ColumnExtrasCache(java.util.Map<String, java.util.Map<String, String>> extras,
                                     long loadedAt) {
    }

    private final java.util.Map<String, ColumnExtrasCache> columnExtrasCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Table-level charset/collation share the same five-minute schema-wide cache: one extra
     * query per schema (not per table) is what lets generated DDL keep the source's storage
     * widths and comparison rules instead of hardcoding utf8mb4.
     */
    private record CollationCache(java.util.Map<String, String> collations, long loadedAt) {
    }

    private final java.util.Map<String, CollationCache> collationCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Column-level character set/collation pair read from information_schema.COLUMNS. */
    record ColumnCollation(String charset, String collation) {
    }

    private record ColumnCollationCache(
            Map<String, Map<String, ColumnCollation>> columns, long loadedAt) {
    }

    private final java.util.Map<String, ColumnCollationCache> columnCollationCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    @Override
    protected TableMeta readTable(Connection conn, String schema, String tableName,
                                  boolean includeDetail, boolean includeForeignKeys)
            throws SQLException {
        TableMeta table = super.readTable(conn, schema, tableName, includeDetail,
                includeForeignKeys);
        // Resolve the table collation before comments: a brand-new table inserted after the
        // schema-wide caches were populated is absent from them, and refreshing here must
        // invalidate the comment/column/mixed caches too.
        String collation = resolveTableCollation(conn, schema, tableName);
        if (collation != null && !collation.isBlank()) {
            String tableCharset = charsetOf(collation);
            // A mixed-charset table cannot be represented by one target default: inheriting
            // latin1/gbk while a column is explicitly utf8mb4 makes Chinese/emoji values
            // fail on the target. Fall back to utf8mb4 for that table (the pre-feature
            // behavior); uniform tables keep their source charset/collation.
            if (hasMixedColumnCharsets(conn, schema, tableName, tableCharset)) {
                log.debug("MySQL table {}.{} mixes column charsets; target keeps utf8mb4"
                        + " instead of inheriting {}", schema, tableName, tableCharset);
            } else {
                table.setCollation(collation);
                table.setCharset(tableCharset);
            }
        }
        String remarks = table.getRemarks();
        if (remarks == null || remarks.isBlank()) {
            Map<String, String> comments = commentsFor(conn, schema);
            String comment = lookupTable(comments, tableName);
            if (comment != null && !comment.isBlank()) {
                table.setRemarks(comment);
            }
        }
        applyColumnCollations(conn, schema, tableName, table);
        normalizeRawLiteralDefaults(schema, tableName, table,
                columnExtrasFor(conn, schema, tableName), usesQuotedLiteralDefaults(conn),
                trustsDefaultGeneratedMarker(conn));
        return table;
    }

    /**
     * Connector/J returns MySQL literal defaults without SQL quotes (VARCHAR DEFAULT 'N'
     * arrives as {@code N}, DATE DEFAULT '2026-12-24' as {@code 2026-12-24}, DEFAULT '' as
     * the empty string). Without quoting, {@code renderDefaultValue} treated them as
     * non-portable expressions and dropped every literal default on a MySQL-family source.
     * Expression defaults are marked {@code DEFAULT_GENERATED} in information_schema and
     * must stay unquoted so the renderer drops them instead of turning a function call into
     * a string literal; current-timestamp defaults are also left for the renderer.
     */
    private void normalizeRawLiteralDefaults(String schema, String tableName, TableMeta table,
                                             Map<String, String> extras,
                                             boolean quotedLiteralDriver,
                                             boolean trustGeneratedMarker) {
        if (table == null || table.getColumns() == null || table.getColumns().isEmpty()) {
            return;
        }
        for (ColumnMeta column : table.getColumns()) {
            String raw = column.getDefaultValue();
            if (raw == null || column.isGenerated() || column.isAutoIncrement()
                    || !needsLiteralQuoting(column)) {
                continue;
            }
            if (quotedLiteralDriver) {
                // MariaDB Connector/J returns a literal default as an SQL string literal
                // ('hello', 'it''s'); expression/current-time defaults stay unquoted.
                // Parse the MySQL literal to its actual value and re-quote in standard SQL
                // form so backslashes are not double-escaped on another target.
                if (raw.startsWith("'")) {
                    String actual = parseMySqlQuotedLiteral(raw);
                    if (actual != null) {
                        column.setDefaultValue(quoteLiteral(actual));
                    }
                }
                continue;
            }
            if (raw.isEmpty()) {
                column.setDefaultValue("''");
                continue;
            }
            if (looksLikeCurrentTimeDefault(raw.trim(), column)) {
                // Older MySQL/MariaDB/OceanBase builds may not mark CURRENT_TIMESTAMP with
                // DEFAULT_GENERATED. Leave a temporal function unquoted for the renderer.
                continue;
            }
            boolean generated = extras != null && extras.getOrDefault(
                    column.getName().toUpperCase(java.util.Locale.ROOT), "")
                    .toUpperCase(java.util.Locale.ROOT).contains("DEFAULT_GENERATED");
            if (generated || (!extrasAvailable(extras, column) || !trustGeneratedMarker)
                    && looksLikeSqlExpression(raw)) {
                // CURRENT_TIMESTAMP and expression defaults both carry DEFAULT_GENERATED
                // with official Connector/J; some drivers leave EXTRA blank for expression
                // defaults. Leave expressions unquoted so the renderer drops them instead
                // of turning a function call into a string literal.
                continue;
            }
            column.setDefaultValue(quoteLiteral(raw));
        }
    }

    /**
     * Connector/J and OceanBase Connector/J return raw literal values without quotes;
     * MariaDB Connector/J returns SQL-quoted literals. The driver name/URL distinguishes
     * them so a raw value that merely starts with a quote (for example a default value
     * consisting of quote-abc-quote) is not mistaken for an already-quoted literal.
     */
    private static boolean extrasAvailable(Map<String, String> extras, ColumnMeta column) {
        return extras != null && extras.containsKey(
                column.getName() == null ? "" : column.getName().toUpperCase(java.util.Locale.ROOT));
    }

    /** Official Connector/J reliably marks expression / timestamp defaults with DEFAULT_GENERATED. */
    private static boolean trustsDefaultGeneratedMarker(Connection conn) {
        try {
            String driver = conn.getMetaData().getDriverName();
            return driver != null && driver.toLowerCase(java.util.Locale.ROOT)
                    .contains("mysql connector");
        } catch (SQLException e) {
            return false;
        }
    }

    private static boolean usesQuotedLiteralDefaults(Connection conn) {
        try {
            java.sql.DatabaseMetaData md = conn.getMetaData();
            String url = md.getURL();
            String driver = md.getDriverName();
            if (url != null && url.toLowerCase(java.util.Locale.ROOT).startsWith("jdbc:mariadb:")) {
                return true;
            }
            return driver != null
                    && driver.toLowerCase(java.util.Locale.ROOT).contains("mariadb");
        } catch (SQLException e) {
            return false;
        }
    }

    /** Decodes one MySQL-style single-quoted literal, or returns null if it is not one. */
    static String parseMySqlQuotedLiteral(String raw) {
        if (raw == null || raw.length() < 2 || raw.charAt(0) != '\'') {
            return null;
        }
        StringBuilder out = new StringBuilder(raw.length());
        for (int i = 1; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '\'') {
                if (i + 1 == raw.length()) {
                    return out.toString();
                }
                if (raw.charAt(i + 1) == '\'') {
                    out.append('\'');
                    i++;
                    continue;
                }
                return null;
            }
            if (c == '\\' && i + 1 < raw.length()) {
                char e = raw.charAt(++i);
                switch (e) {
                    case '0' -> out.append('\0');
                    case 'b' -> out.append('\b');
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case 't' -> out.append('\t');
                    case 'Z' -> out.append('\u001a');
                    case '\\', '\'', '"' -> out.append(e);
                    case '%', '_' -> out.append('\\').append(e);
                    default -> out.append(e);
                }
                continue;
            }
            out.append(c);
        }
        return null;
    }

    private static String quoteLiteral(String actual) {
        return "'" + actual.replace("'", "''") + "'";
    }

    /** Heuristic for raw defaults that are SQL expressions rather than literal text. */
    private static boolean looksLikeSqlExpression(String raw) {
        if (raw == null) {
            return false;
        }
        String s = raw.trim();
        if (s.isEmpty()) {
            return false;
        }
        if (s.startsWith("(")) {
            return true;
        }
        return s.matches("^[A-Za-z_][A-Za-z0-9_$.]*\\s*\\(.*");
    }

    private static boolean looksLikeCurrentTimeDefault(String raw, ColumnMeta column) {
        if (raw == null || column == null) {
            return false;
        }
        int jdbc = column.getJdbcType();
        if (jdbc != java.sql.Types.DATE && jdbc != java.sql.Types.TIME
                && jdbc != java.sql.Types.TIMESTAMP
                && jdbc != java.sql.Types.TIME_WITH_TIMEZONE
                && jdbc != java.sql.Types.TIMESTAMP_WITH_TIMEZONE) {
            return false;
        }
        String upper = raw.toUpperCase(java.util.Locale.ROOT);
        return upper.startsWith("CURRENT_TIMESTAMP") || upper.startsWith("NOW(")
                || upper.startsWith("CURRENT_DATE") || upper.startsWith("CURDATE(");
    }

    private static boolean needsLiteralQuoting(ColumnMeta column) {
        if (column == null) {
            return false;
        }
        if (column.isCharacterType()) {
            return true;
        }
        int jdbc = column.getJdbcType();
        return jdbc == java.sql.Types.DATE || jdbc == java.sql.Types.TIME
                || jdbc == java.sql.Types.TIMESTAMP
                || jdbc == java.sql.Types.TIME_WITH_TIMEZONE
                || jdbc == java.sql.Types.TIMESTAMP_WITH_TIMEZONE;
    }

    /**
     * One schema-wide read of COLUMN EXTRA (DEFAULT_GENERATED marks expression / current-time
     * defaults), cached like comments and collations so reading a table does not add a query.
     */
    private Map<String, String> columnExtrasFor(Connection conn, String schema,
                                                String tableName) {
        String catalog = catalogFor(conn, schema);
        String key = metadataCacheKey(conn, catalog);
        Map<String, Map<String, String>> all = columnExtrasFor(conn, schema, key, catalog, false);
        Map<String, String> extras = lookupExtras(all, tableName);
        if (extras == null && all != null) {
            // A table created after the schema-wide cache was populated is absent; refresh
            // once so its expression defaults still carry DEFAULT_GENERATED.
            all = columnExtrasFor(conn, schema, key, catalog, true);
            extras = lookupExtras(all, tableName);
        }
        return extras;
    }

    private static Map<String, String> lookupExtras(Map<String, Map<String, String>> all,
                                                    String tableName) {
        if (all == null || all.isEmpty() || tableName == null) {
            return null;
        }
        Map<String, String> exact = all.get(tableName);
        return exact != null ? exact
                : all.get(tableName.toLowerCase(java.util.Locale.ROOT));
    }

    private Map<String, Map<String, String>> columnExtrasFor(Connection conn, String schema,
                                                              String key, String catalog,
                                                              boolean force) {
        ColumnExtrasCache cached = columnExtrasCache.get(key);
        long now = System.currentTimeMillis();
        if (!force && cached != null && now - cached.loadedAt() < COMMENT_TTL_MS) {
            return cached.extras();
        }
        Map<String, Map<String, String>> extras = readColumnExtras(conn, catalog == null ? "" : catalog);
        if (extras != null) {
            putBounded(columnExtrasCache, key, new ColumnExtrasCache(extras, now), now,
                    ColumnExtrasCache::loadedAt);
        }
        return extras == null ? Map.of() : extras;
    }

    private static Map<String, Map<String, String>> readColumnExtras(Connection conn,
                                                                     String catalog) {
        Map<String, Map<String, String>> byTable = new java.util.HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT TABLE_NAME, COLUMN_NAME, EXTRA FROM information_schema.COLUMNS"
                        + " WHERE TABLE_SCHEMA = ?")) {
            ps.setString(1, catalog);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String table = rs.getString(1);
                    String column = rs.getString(2);
                    if (table == null || column == null) {
                        continue;
                    }
                    String extra = rs.getString(3) == null ? "" : rs.getString(3);
                    Map<String, String> cols = byTable.computeIfAbsent(table,
                            k -> new java.util.HashMap<>());
                    cols.put(column.toUpperCase(java.util.Locale.ROOT), extra);
                    byTable.putIfAbsent(table.toLowerCase(java.util.Locale.ROOT), cols);
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read column EXTRA from information_schema for {}: {}",
                    catalog, e.getMessage());
            return null;
        }
        return byTable;
    }

    private static String lookupTable(Map<String, String> values, String tableName) {
        if (values == null || values.isEmpty()) {
            return null;
        }
        String value = values.get(tableName);
        return value != null ? value : values.get(tableName.toLowerCase(java.util.Locale.ROOT));
    }

    /**
     * Table collation from the schema-wide cache, refreshing the schema-wide caches once
     * when the table is absent. The absence is the signature of a table created after the
     * cache read (a really absent table will still miss after the refresh).
     */
    String resolveTableCollation(Connection conn, String schema, String tableName) {
        Map<String, String> collations = collationsFor(conn, schema);
        String collation = lookupTable(collations, tableName);
        if (collation == null) {
            invalidateSchemaCaches(conn, schema);
            collation = lookupTable(collationsFor(conn, schema), tableName);
        }
        return collation;
    }

    /**
     * Drops the schema-wide metadata caches for this server+schema. Called when a table is
     * missing from the cached table-collation map: the map was read before a new table was
     * created (or the table appeared via a DDL), and reusing the older column/comment/mixed
     * entries would build the target table without its real charset/collation overrides.
     */
    private void invalidateSchemaCaches(Connection conn, String schema) {
        String catalog = catalogFor(conn, schema);
        String key = metadataCacheKey(conn, catalog);
        collationCache.remove(key);
        columnCollationCache.remove(key);
        mixedCharsetCache.remove(key);
        commentCache.remove(key);
        columnExtrasCache.remove(key);
    }

    /**
     * Copies each character column's own charset/collation from the cached schema-wide
     * information_schema read. Failures are advisory: null columns simply inherit the table
     * default as before. If a character column is still unresolved (a table/column created
     * after the cached read), the column cache is refreshed once and applied again.
     */
    private void applyColumnCollations(Connection conn, String schema, String tableName,
                                       TableMeta table) {
        if (table.getColumns().stream()
                .noneMatch(com.qqmu.jync.dto.meta.ColumnMeta::isCharacterType)) {
            return;
        }
        if (!applyColumnCollationsFrom(conn, schema, tableName, table)) {
            String catalog = catalogFor(conn, schema);
            columnCollationCache.remove(metadataCacheKey(conn, catalog));
            applyColumnCollationsFrom(conn, schema, tableName, table);
        }
    }

    /** @return false when a character column has no cached collation entry yet */
    private boolean applyColumnCollationsFrom(Connection conn, String schema, String tableName,
                                              TableMeta table) {
        Map<String, Map<String, ColumnCollation>> byTable =
                columnCollationsFor(conn, schema);
        if (byTable == null || byTable.isEmpty()) {
            return false;
        }
        Map<String, ColumnCollation> columns = byTable.get(tableName);
        if (columns == null) {
            columns = byTable.get(tableName.toLowerCase(java.util.Locale.ROOT));
        }
        if (columns == null) {
            return false;
        }
        boolean complete = true;
        for (var column : table.getColumns()) {
            if (!column.isCharacterType()) {
                continue;
            }
            ColumnCollation cc = columns.get(
                    column.getName().toUpperCase(java.util.Locale.ROOT));
            if (cc != null) {
                column.setCharset(cc.charset());
                column.setCollation(cc.collation());
            } else {
                complete = false;
            }
        }
        return complete;
    }

    private Map<String, Map<String, ColumnCollation>> columnCollationsFor(Connection conn,
                                                                           String schema) {
        String catalog = catalogFor(conn, schema);
        String key = metadataCacheKey(conn, catalog);
        ColumnCollationCache cached = columnCollationCache.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.loadedAt() < COMMENT_TTL_MS) {
            return cached.columns();
        }
        Map<String, Map<String, ColumnCollation>> columns = readColumnCollations(
                conn, catalog == null ? "" : catalog);
        if (columns == null) {
            return Map.of();
        }
        putBounded(columnCollationCache, key, new ColumnCollationCache(columns, now), now,
                ColumnCollationCache::loadedAt);
        return columns;
    }

    /**
     * One schema-wide read of every character column's charset/collation. Keys are both the
     * exact and lower-case table spelling, with columns upper-cased like JDBC metadata names.
     * Returns null when the source cannot answer so a transient failure is not cached.
     */
    static Map<String, Map<String, ColumnCollation>> readColumnCollations(Connection conn,
                                                                          String catalog) {
        Map<String, Map<String, ColumnCollation>> byTable = new java.util.HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT TABLE_NAME, COLUMN_NAME, CHARACTER_SET_NAME, COLLATION_NAME"
                        + " FROM information_schema.COLUMNS"
                        + " WHERE TABLE_SCHEMA = ? AND COLLATION_NAME IS NOT NULL")) {
            ps.setString(1, catalog);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String table = rs.getString(1);
                    String column = rs.getString(2);
                    String charset = rs.getString(3);
                    String collation = rs.getString(4);
                    if (table == null || column == null || collation == null
                            || collation.isBlank()) {
                        continue;
                    }
                    ColumnCollation pair = new ColumnCollation(
                            charset == null || charset.isBlank() ? charsetOf(collation)
                                    : charset,
                            collation);
                    Map<String, ColumnCollation> columns =
                            byTable.computeIfAbsent(table, k -> new java.util.HashMap<>());
                    columns.put(column.toUpperCase(java.util.Locale.ROOT), pair);
                    byTable.putIfAbsent(table.toLowerCase(java.util.Locale.ROOT), columns);
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read column collations from information_schema for {}: {}",
                    catalog, e.getMessage());
            return null;
        }
        return byTable;
    }

    /** Tables with at least one column charset differing from the table default. */
    private record MixedCharsetCache(java.util.Set<String> tables, long loadedAt) {
    }

    private final java.util.Map<String, MixedCharsetCache> mixedCharsetCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Any character column whose charset differs from the table default. */
    private boolean hasMixedColumnCharsets(Connection conn, String schema,
                                                  String tableName, String tableCharset) {
        java.util.Set<String> mixed = mixedCharsetTables(conn, schema);
        if (mixed != null) {
            return mixed.contains(tableName)
                    || mixed.contains(tableName.toLowerCase(java.util.Locale.ROOT));
        }
        // The schema-wide read failed: fall back to the per-table check so a mixed-charset
        // table still keeps utf8mb4 instead of inheriting a charset its columns reject.
        String catalog = catalogFor(conn, schema);
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT COUNT(*) FROM information_schema.COLUMNS"
                        + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?"
                        + " AND CHARACTER_SET_NAME IS NOT NULL"
                        + " AND CHARACTER_SET_NAME <> ?")) {
            ps.setString(1, catalog == null ? schema : catalog);
            ps.setString(2, tableName);
            ps.setString(3, tableCharset);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1) > 0;
            }
        } catch (SQLException e) {
            log.debug("Could not inspect column charsets of {}.{} ({}); keeping the table"
                    + " charset", schema, tableName, e.getMessage());
            return false;
        }
    }

    /**
     * One schema-wide read for the mixed-charset answer (the per-table COUNT ran once per
     * table on every metadata refresh). Returns null when the source cannot answer, in
     * which case the caller falls back to the per-table probe.
     */
    private java.util.Set<String> mixedCharsetTables(Connection conn, String schema) {
        String catalog = catalogFor(conn, schema);
        String schemaName = catalog == null ? "" : catalog;
        String key = metadataCacheKey(conn, catalog);
        MixedCharsetCache cached = mixedCharsetCache.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.loadedAt() < COMMENT_TTL_MS) {
            return cached.tables();
        }
        java.util.Set<String> mixed = readMixedCharsetTables(conn, schemaName);
        if (mixed != null) {
            putBounded(mixedCharsetCache, key, new MixedCharsetCache(mixed, now), now,
                    MixedCharsetCache::loadedAt);
        }
        return mixed;
    }

    /** One query per schema: columns whose charset differs from their table's default. */
    static java.util.Set<String> readMixedCharsetTables(Connection conn, String catalog) {
        java.util.Set<String> mixed = new java.util.HashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT c.TABLE_NAME FROM information_schema.COLUMNS c"
                        + " JOIN information_schema.TABLES t"
                        + " ON c.TABLE_SCHEMA = t.TABLE_SCHEMA"
                        + " AND c.TABLE_NAME = t.TABLE_NAME"
                        + " WHERE c.TABLE_SCHEMA = ? AND c.CHARACTER_SET_NAME IS NOT NULL"
                        + " AND c.CHARACTER_SET_NAME <>"
                        + " SUBSTRING_INDEX(t.TABLE_COLLATION, '_', 1)"
                        + " GROUP BY c.TABLE_NAME")) {
            ps.setString(1, catalog);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    if (name != null) {
                        mixed.add(name);
                        mixed.add(name.toLowerCase(java.util.Locale.ROOT));
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read mixed-charset tables from information_schema for {}:"
                    + " {}", catalog, e.getMessage());
            return null;
        }
        return mixed;
    }

    /** MySQL names a collation after its charset: utf8mb4_0900_ai_ci -> utf8mb4. */
    static String charsetOf(String collation) {
        int underscore = collation.indexOf('_');
        return underscore > 0 ? collation.substring(0, underscore) : collation;
    }

    Map<String, String> collationsFor(Connection conn, String schema) {
        String catalog = catalogFor(conn, schema);
        String key = metadataCacheKey(conn, catalog);
        CollationCache cached = collationCache.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.loadedAt() < COMMENT_TTL_MS) {
            return cached.collations();
        }
        Map<String, String> collations = readTableCollations(
                conn, catalog == null ? "" : catalog);
        putBounded(collationCache, key, new CollationCache(collations, now), now,
                CollationCache::loadedAt);
        return collations;
    }

    /** One schema-wide read of table collations; a source that cannot answer keeps null. */
    static Map<String, String> readTableCollations(Connection conn, String catalog) {
        Map<String, String> collations = new java.util.HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT TABLE_NAME, TABLE_COLLATION FROM information_schema.TABLES "
                        + "WHERE TABLE_SCHEMA = ? AND TABLE_COLLATION IS NOT NULL")) {
            ps.setString(1, catalog);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String collation = rs.getString(2);
                    if (name != null && collation != null && !collation.isBlank()) {
                        collations.put(name, collation);
                        collations.putIfAbsent(name.toLowerCase(java.util.Locale.ROOT), collation);
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read table collations from information_schema for {}: {}",
                    catalog, e.getMessage());
        }
        return collations;
    }

    private Map<String, String> commentsFor(Connection conn, String schema) {
        String catalog = catalogFor(conn, schema);
        String key = metadataCacheKey(conn, catalog);
        CommentCache cached = commentCache.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.loadedAt() < COMMENT_TTL_MS) {
            return cached.comments();
        }
        Map<String, String> comments = readTableComments(
                conn, catalog == null ? "" : catalog);
        putBounded(commentCache, key, new CommentCache(comments, now), now,
                CommentCache::loadedAt);
        return comments;
    }

    /**
     * Cache key: the catalog name alone collides across two MySQL servers that both have a
     * {@code school} database. Include the connection URL so a project pointed at another
     * server does not reuse this server's comments or collations.
     */
    private static String metadataCacheKey(Connection conn, String catalog) {
        String url;
        try {
            url = conn.getMetaData().getURL();
        } catch (SQLException e) {
            url = "conn@" + System.identityHashCode(conn);
        }
        return url + "|" + (catalog == null ? "" : catalog);
    }

    /** Keeps a schema-level cache from growing forever across rotated source connections. */
    private static <V> void putBounded(java.util.Map<String, V> cache, String key, V value,
                                       long now, java.util.function.ToLongFunction<V> loadedAt) {
        if (cache.size() >= CACHE_MAX_ENTRIES) {
            cache.entrySet().removeIf(
                    entry -> now - loadedAt.applyAsLong(entry.getValue()) >= COMMENT_TTL_MS);
            if (cache.size() >= CACHE_MAX_ENTRIES) {
                cache.clear();
            }
        }
        cache.put(key, value);
    }

    /** One schema-wide read of non-empty table comments; exact name first, then lower-case. */
    static Map<String, String> readTableComments(Connection conn, String catalog) {
        Map<String, String> comments = new java.util.HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT TABLE_NAME, TABLE_COMMENT FROM information_schema.TABLES "
                        + "WHERE TABLE_SCHEMA = ? AND TABLE_COMMENT <> ''")) {
            ps.setString(1, catalog);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String comment = rs.getString(2);
                    if (name != null && comment != null && !comment.isBlank()) {
                        comments.put(name, comment);
                        comments.putIfAbsent(name.toLowerCase(java.util.Locale.ROOT), comment);
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read table comments from information_schema for {}: {}",
                    catalog, e.getMessage());
        }
        return comments;
    }

    /** MySQL-wire products' internal/system databases reported as JDBC catalogs. */
    private static final java.util.Set<String> EXTRA_SYSTEM_DATABASES = java.util.Set.of(
            "PERFORMANCE_SCHEMA", "TIDB_MONITOR", "OCEANBASE_CDB", "OCEANBASE_META",
            "__INTERNAL_SCHEMA", "__RECYCLEBIN", "__LIBOBDBA", "__CDC_INNER",
            "__OCEANBASE_INNER_DRC_USER", "__TENANT_VIRTUAL", "__ALL_VIRTUAL",
            "__TENCENTDB__");

    @Override
    protected boolean isSystemObject(String catalog, String schema, String name) {
        if (super.isSystemObject(catalog, schema, name)) {
            return true;
        }
        if (catalog != null
                && EXTRA_SYSTEM_DATABASES.contains(catalog.toUpperCase(java.util.Locale.ROOT))) {
            return true;
        }
        return false;
    }

    @Override
    protected String catalogFor(Connection conn, String schema) {
        // In MySQL the "schema" the user configured is really the catalog.
        return schema == null || schema.isBlank() ? currentCatalog(conn) : schema;
    }

    @Override
    protected String schemaPattern(String schema) {
        return null;
    }

    private String currentCatalog(Connection conn) {
        try {
            return conn.getCatalog();
        } catch (SQLException e) {
            return null;
        }
    }

    @Override
    public String resolveDefaultSchema(Connection conn) throws SQLException {
        String catalog = conn.getCatalog();
        return catalog != null && !catalog.isBlank() ? catalog : super.resolveDefaultSchema(conn);
    }

    @Override
    public List<String> listTableNames(Connection conn, String schema) throws SQLException {
        if (isSystemObject(catalogFor(conn, schema), null, "table")) {
            return List.of();
        }
        return super.listTableNames(conn, schema);
    }

    @Override
    public List<String> listViewNames(Connection conn, String schema) throws SQLException {
        if (isSystemObject(catalogFor(conn, schema), null, "view")) {
            return List.of();
        }
        return super.listViewNames(conn, schema);
    }

    /**
     * MySQL's stored routines are precisely the rows of information_schema.ROUTINES for the
     * configured database; built-in SQL functions are not stored routines and JDBC drivers
     * sometimes fold user-defined built-ins into getFunctions(). Query the dictionary
     * directly so only business routines in this database are listed.
     */
    @Override
    public List<String> listProcedureNames(Connection conn, String schema) throws SQLException {
        String catalog = catalogFor(conn, schema);
        if (isSystemObject(catalog, null, "routine")) {
            return List.of();
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT DISTINCT ROUTINE_NAME FROM information_schema.ROUTINES "
                        + "WHERE ROUTINE_SCHEMA = COALESCE(?, DATABASE()) "
                        + "ORDER BY ROUTINE_NAME")) {
            com.qqmu.jync.service.metadata.MetadataTimeouts.apply(ps);
            ps.setString(1, blankToNull(catalog));
            java.util.Set<String> names = new java.util.LinkedHashSet<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    if (name != null && !name.isBlank()
                            && isStandaloneRoutine(name)
                            && !isSystemObject(catalog, null, name)) {
                        names.add(name);
                    }
                }
            }
            List<String> sorted = new java.util.ArrayList<>(names);
            java.util.Collections.sort(sorted);
            return sorted;
        } catch (SQLException | RuntimeException e) {
            log.debug("MySQL routine listing failed ({}); falling back to JDBC metadata",
                    e.getMessage());
            List<String> fallback = super.listProcedureNames(conn, schema);
            List<String> kept = new java.util.ArrayList<>(fallback.size());
            for (String name : fallback) {
                if (!isSystemObject(catalog, null, name)) {
                    kept.add(name);
                }
            }
            return kept;
        }
    }

    @Override
    public ViewMeta readView(Connection conn, String schema, String viewName) throws SQLException {
        ViewMeta view = new ViewMeta();
        view.setName(viewName);
        view.setSchema(schema);
        String sql = "SELECT VIEW_DEFINITION FROM information_schema.VIEWS "
                + "WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, blankToNull(schema));
            ps.setString(2, viewName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    view.setDefinition(rs.getString(1));
                }
            }
        }
        if (view.getDefinition() == null) {
            log.debug("No definition found for MySQL view {}", viewName);
        }
        return view;
    }

    @Override
    public ProcedureMeta readProcedure(Connection conn, String schema, String procedureName) throws SQLException {
        ProcedureMeta proc = super.readProcedure(conn, schema, procedureName);
        String sql = "SELECT ROUTINE_TYPE, ROUTINE_DEFINITION, DTD_IDENTIFIER "
                + "FROM information_schema.ROUTINES "
                + "WHERE ROUTINE_SCHEMA = COALESCE(?, DATABASE()) AND ROUTINE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, blankToNull(schema));
            ps.setString(2, procedureName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    proc.setRoutineType(rs.getString("ROUTINE_TYPE"));
                    proc.setDefinition(rs.getString("ROUTINE_DEFINITION"));
                    proc.setReturnType(rs.getString("DTD_IDENTIFIER"));
                }
            }
        }
        return proc;
    }

    @Override
    public long estimateRowCount(Connection conn, String schema, String tableName) throws SQLException {
        // TABLE_ROWS is an estimate for InnoDB but avoids a full scan on large tables.
        String sql = "SELECT TABLE_ROWS FROM information_schema.TABLES "
                + "WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            MetadataTimeouts.apply(ps);
            ps.setString(1, blankToNull(schema));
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
            log.debug("information_schema row estimate failed for {}: {}", tableName, e.getMessage());
        }
        return super.estimateRowCount(conn, schema, tableName);
    }

    @Override
    public boolean reportsTableStats() {
        return true;
    }

    @Override
    public Map<String, MetadataReader.TableStat> estimateTableStats(Connection conn, String schema) {
        // TABLE_ROWS is InnoDB's estimate — good enough to rank and bin tables, and free.
        // Views are excluded: their TABLE_ROWS is null and they are not sync targets here.
        // Zero is not trusted as "empty": InnoDB's statistics read 0 until the table is
        // analyzed, which can be long after it holds data, so a 0 stays unknown.
        return queryTableStats(conn,
                "SELECT TABLE_NAME, TABLE_ROWS AS ROW_EST,"
                        + " COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0) AS TOTAL_BYTES"
                        + " FROM information_schema.TABLES"
                        + " WHERE TABLE_SCHEMA = COALESCE(?, DATABASE())"
                        + " AND TABLE_TYPE = 'BASE TABLE'",
                blankToNull(schema), false);
    }

    static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }

    /**
     * {@inheritDoc}
     *
     * <p>{@code SHOW GRANTS} is readable by the account itself and names every grant, so a
     * schema-wide ({@code ON *.*} or {@code ON db.*}) SELECT proves the listing is not
     * filtered. A table-level grant is the hazardous case — it can be revoked, and the
     * table then disappears from {@code SHOW FULL TABLES} exactly as a drop would — so it
     * never counts. Grants inherited through roles are not expanded here; the answer then
     * stays conservative.
     */
    @Override
    public boolean schemaListingIsComplete(Connection conn, String schema) {
        // A plain Statement: SHOW cannot be server-prepared, and some MySQL-family drivers
        // reject it through prepareStatement.
        try (Statement st = conn.createStatement()) {
            MetadataTimeouts.apply(st);
            try (ResultSet rs = st.executeQuery("SHOW GRANTS")) {
                while (rs.next()) {
                    if (grantCoversWholeSchema(rs.getString(1), schema)) {
                        return true;
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Could not read the MySQL grants; source-side drops stay conservative: {}",
                    e.getMessage());
        }
        return false;
    }

    /** Whether one {@code SHOW GRANTS} line grants SELECT over the whole schema. */
    static boolean grantCoversWholeSchema(String grant, String schema) {
        if (grant == null) {
            return false;
        }
        String line = grant.trim();
        String upper = line.toUpperCase(java.util.Locale.ROOT);
        int on = upper.indexOf(" ON ");
        int to = upper.indexOf(" TO ");
        // A role assignment ("GRANT `r`@`%` TO ...") carries no ON clause.
        if (!upper.startsWith("GRANT ") || on < 0 || to <= on) {
            return false;
        }
        if (!grantsSelect(upper.substring("GRANT ".length(), on))) {
            return false;
        }
        String target = line.substring(on + " ON ".length(), to).trim();
        if (!target.endsWith(".*")) {
            return false;                       // table- or column-scoped grant
        }
        String scope = target.substring(0, target.length() - 2).trim();
        if (scope.equals("*")) {
            return true;                        // global grant
        }
        if (scope.length() >= 2 && scope.startsWith("`") && scope.endsWith("`")) {
            scope = scope.substring(1, scope.length() - 1).replace("``", "`");
        }
        return unescapeGrantIdentifier(scope).equalsIgnoreCase(schema);
    }

    /**
     * Undoes the escaping {@code SHOW GRANTS} applies to the database name.
     *
     * <p>A grant target is itself a LIKE pattern, so MySQL prints a literal {@code _},
     * {@code %} or {@code \} as {@code \_}, {@code \%} or {@code \\}. Comparing the raw text
     * would leave every database whose name contains an underscore looking unfiltered — which
     * silently disables source-side drop detection for it, since the listing is then never
     * considered authoritative.
     */
    private static String unescapeGrantIdentifier(String scope) {
        StringBuilder sb = new StringBuilder(scope.length());
        for (int i = 0; i < scope.length(); i++) {
            char c = scope.charAt(i);
            if (c == '\\' && i + 1 < scope.length()) {
                sb.append(scope.charAt(++i));
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static boolean grantsSelect(String privileges) {
        for (String privilege : privileges.split(",")) {
            String token = privilege.trim();
            if (token.equals("SELECT") || token.equals("ALL") || token.equals("ALL PRIVILEGES")) {
                return true;
            }
        }
        return false;
    }
}
