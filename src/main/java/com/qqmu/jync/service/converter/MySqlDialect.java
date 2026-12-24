package com.qqmu.jync.service.converter;

import java.sql.Types;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;

import lombok.extern.slf4j.Slf4j;

/** MySQL / MariaDB dialect. */
@Slf4j
@Component
public class MySqlDialect extends AbstractSqlDialect {

    /** MySQL rejects a longer column comment (error 1629). */
    private static final int MAX_COMMENT_LENGTH = 1024;

    /** MySQL rejects a longer table comment (error 1629). */
    private static final int MAX_TABLE_COMMENT_LENGTH = 2048;

    /** InnoDB's 65535-byte row limit minus room for the row header and length bytes. */
    private static final long ROW_SIZE_BUDGET = 60000L;

    /**
     * In-row cost of an off-page TEXT/BLOB value in InnoDB's default DYNAMIC row format:
     * a 20-byte pointer. (COMPACT would need 9-12; charging the larger value keeps the
     * estimate safe on both.)
     */
    private static final long LOB_ROW_BYTES = 20L;

    /**
     * Characters of a LONGTEXT column an index covers. InnoDB's default row format allows
     * 3072-byte keys (768 utf8mb4 characters), but 767 bytes / 191 characters is the only
     * limit every supported server version and row format accepts.
     */
    private static final int INDEX_PREFIX_CHARS = 191;

    /**
     * Which columns a narrowing pass may take, cheapest sacrifice first: unindexed columns,
     * then columns of ordinary indexes (their index survives as a prefix index), then
     * UNIQUE columns (their index is skipped).
     */
    private static final int PASS_UNINDEXED = 1;
    private static final int PASS_INDEXED = 2;
    private static final int PASS_UNIQUE = 3;

    @Override
    public DatabaseType.DialectFamily family() {
        return DatabaseType.DialectFamily.MYSQL;
    }

    /** Table and column names; MariaDB and the MySQL-compatible products share the limit. */
    @Override
    public int maxIdentifierBytes() {
        return 64;
    }

    /** MySQL documents 64 <em>characters</em>, not bytes. */
    @Override
    public boolean identifierLimitInBytes() {
        return false;
    }

    /**
     * Whether reads through this dialect need Connector/J's streaming sentinel. The
     * {@link DatabaseType} handed to {@link #forProduct(DatabaseType)} decides: every
     * MySQL-family preset except MariaDB connects through Connector/J.
     */
    private final boolean connectorJSentinel;

    /**
     * The connected server's major version, or null when it could not be read. MySQL 5.7 and
     * 8.0 differ on window functions and expression defaults, and both differences fail the
     * statement outright rather than degrading, so the version decides what is emitted.
     */
    private final Integer majorVersion;

    public MySqlDialect() {
        this(true, null);
    }

    private MySqlDialect(boolean connectorJSentinel, Integer majorVersion) {
        this.connectorJSentinel = connectorJSentinel;
        this.majorVersion = majorVersion;
    }

    @Override
    public SqlDialect isolatedCopy() {
        MySqlDialect copy = new MySqlDialect(connectorJSentinel, majorVersion);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withServerMajorVersion(Integer majorVersion) {
        MySqlDialect copy = new MySqlDialect(connectorJSentinel, majorVersion);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    @Override
    public SqlDialect withTargetIdentifierCase(TargetIdentifierCase identifierCase) {
        MySqlDialect copy = new MySqlDialect(connectorJSentinel, majorVersion);
        copy.targetIdentifierCase = identifierCase == null
                ? TargetIdentifierCase.AUTO : identifierCase;
        return copy;
    }

    /**
     * MySQL Connector/J — and the MySQL-protocol forks this family covers (OceanBase, TiDB,
     * GBase) — only stream a result set row-by-row when the fetch size is
     * {@code Integer.MIN_VALUE}; any other value silently buffers the whole set in the
     * client, which a multi-million-row full load would not survive.
     *
     * <p>MariaDB is not one of them at the wire level: its own Connector/J rejects any
     * negative fetch size outright ("invalid fetch size") and streams on an ordinary
     * positive one, so {@link #forProduct(DatabaseType)} drops the sentinel for it.
     *
     * <p>Streaming requires a forward-only, read-only statement (the default here) and
     * blocks the connection for other statements until the result set closes — safe in
     * the sync path, where the source connection runs exactly one SELECT at a time and
     * every write goes to a different connection.
     */
    @Override
    public int streamingFetchSize(int configured) {
        return connectorJSentinel ? Integer.MIN_VALUE : configured;
    }

    @Override
    public SqlDialect forProduct(DatabaseType type) {
        MySqlDialect copy = new MySqlDialect(
                type == null || type.needsConnectorJStreamingSentinel(), majorVersion);
        copy.targetIdentifierCase = targetIdentifierCase;
        return copy;
    }

    /**
     * MySQL gained window functions in 8.0 and MariaDB in 10.2, so a single threshold works
     * for the whole family: every server reporting 8 or higher has them. The preset is
     * deliberately not consulted — it names the driver, and a "MariaDB" connection can point
     * at MySQL (or the reverse); the server's own number is the honest signal. MariaDB
     * 10.0/10.1 are the one hole (they report 10 but predate the feature): they are long EOL,
     * and there the attempt fails and the load falls back exactly as it did before this
     * check existed. With no known version the answer is true: attempting once is cheaper
     * than turning off key sampling for a server that would have accepted it.
     */
    @Override
    public boolean supportsWindowFunctions() {
        if (majorVersion == null || majorVersion <= 0) {
            return true;
        }
        return majorVersion >= 8;
    }

    @Override
    protected char quoteChar() {
        return '`';
    }

    /**
     * MySQL refuses a DEFAULT on TEXT/BLOB/JSON/GEOMETRY columns (error 1101; 8.0 accepts an
     * expression default only). The row-size plan turns wide VARCHARs into LONGTEXT, so a
     * source default on such a column must be dropped rather than copied — otherwise the
     * CREATE TABLE fails outright.
     */
    @Override
    protected boolean defaultClauseAllowed(String targetType) {
        if (targetType == null) {
            return true;
        }
        String type = targetType.toUpperCase(Locale.ROOT);
        return !(type.contains("TEXT") || type.contains("BLOB") || type.contains("JSON")
                || type.contains("GEOMETRY"));
    }

    @Override
    protected String booleanType() {
        return "TINYINT(1)";
    }

    @Override
    protected String tinyIntType() {
        return "TINYINT";
    }

    @Override
    protected String smallIntType() {
        return "SMALLINT";
    }

    @Override
    protected String intType() {
        return "INT";
    }

    @Override
    protected String bigIntType() {
        return "BIGINT";
    }

    @Override
    protected String unsignedBigIntType() {
        // Native unsigned type holds 2^64-1 directly; no need to widen to DECIMAL.
        return "BIGINT UNSIGNED";
    }

    @Override
    protected String floatType() {
        return "FLOAT";
    }

    @Override
    protected String doubleType() {
        return "DOUBLE";
    }

    @Override
    protected String dateType() {
        return "DATE";
    }

    @Override
    protected String timeType() {
        // Same reason as timestampType(): bare TIME means scale 0 in MySQL, so a
        // fractional-second value from PostgreSQL, SQL Server or a MySQL TIME(6) source
        // would be truncated on every synced row.
        return "TIME(6)";
    }

    /**
     * MySQL → MySQL keeps the source column's fractional-second precision. The generic
     * {@link #timestampType()} widens every TIMESTAMP bind to DATETIME(6) so a source from
     * another family is not truncated, but applying that to a same-family source rewrites a
     * plain {@code DATETIME} into {@code DATETIME(6)}: the target schema no longer matches
     * the source, and structure sync then keeps "fixing" a column that was never wrong.
     */
    @Override
    public String mapType(ColumnMeta column, DatabaseType sourceType) {
        String preserved = preservedMySqlType(column, sourceType);
        return preserved != null ? preserved : super.mapType(column, sourceType);
    }

    /**
     * Same-family MySQL types keep their source shape where that shape is valid target DDL.
     *
     * <p>The generic mapping widens temporal values to (6) and turns every large text/blob
     * into LONGTEXT/LONGBLOB. Correct for a cross-family source that may carry more precision
     * or bytes, but for MySQL → MySQL it silently rewrites the target schema, so structure
     * sync keeps seeing a difference the user never asked for.
     */
    private static String preservedMySqlType(ColumnMeta column, DatabaseType sourceType) {
        if (sourceType == null || sourceType.getFamily() != DatabaseType.DialectFamily.MYSQL
                || column.getTypeName() == null) {
            return null;
        }
        String type = column.getTypeName().trim().toUpperCase(Locale.ROOT);
        // The server's own COLUMN_TYPE is the most faithful same-family declaration: it keeps
        // ENUM/SET label lists, BIT widths, spatial types, unsigned/zerofill and the exact
        // fractional-second precision (the JDBC metadata alone mis-derived DATETIME(3) as
        // DATETIME(4) when DECIMAL_DIGITS was absent). Values still bind as before: the
        // numeric BIT image accepts the numeric bind, geometry accepts its bytes, and
        // ENUM/SET accept their label text.
        String declaration = column.getTypeDeclaration();
        if (declaration != null && !declaration.isBlank()) {
            String trimmed = declaration.trim();
            String lower = trimmed.toLowerCase(Locale.ROOT);
            if (lower.startsWith("timestamp")) {
                // The reader hands a MySQL TIMESTAMP over as the session wall clock string.
                // Landing it in another TIMESTAMP makes the target server reinterpret that
                // wall clock in its own session zone, shifting the stored instant when the
                // two servers disagree. Keep the source precision but land as DATETIME.
                String precision = lower.substring("timestamp".length());
                return precision.startsWith("(") ? "DATETIME" + precision : "DATETIME";
            }
            return trimmed;
        }
        switch (type) {
            case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "JSON",
                    "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB" -> {
                return type;
            }
            case "BINARY" -> {
                int size = column.getSize() == null ? 0 : column.getSize();
                return size > 0 ? "BINARY(" + size + ")" : null;
            }
            default -> {
                // Fall through to the precision-aware temporal branch below.
            }
        }
        if (type.startsWith("TIME") && !type.startsWith("TIMESTAMP")) {
            // A missing DECIMAL_DIGITS must not silently become TIME(0): a source TIME(6)
            // would lose its fractional seconds on every row. Connector/J normally reports
            // the fsp, and this fallback deliberately widens when it does not.
            int digits = column.getDecimalDigits() == null ? 6
                    : Math.max(0, Math.min(6, column.getDecimalDigits()));
            return digits == 0 ? "TIME" : "TIME(" + digits + ")";
        }
        int digits;
        if (column.getDecimalDigits() != null) {
            digits = Math.max(0, Math.min(6, column.getDecimalDigits()));
        } else {
            // DATETIME/TIMESTAMP's rendered width is 19 + fsp; drivers that omit
            // DECIMAL_DIGITS still carry it (Connector/J: 19 for DATETIME, 20–26 for
            // (1)–(6)). TIME has a different width, handled above.
            int size = column.getSize() == null ? 0 : column.getSize();
            digits = Math.max(0, Math.min(6, size > 19 ? size - 19 : 0));
        }
        String suffix = digits == 0 ? "" : "(" + digits + ")";
        if (type.startsWith("TIMESTAMP") || type.startsWith("DATETIME")) {
            // MySQL reports both as DATETIME (Jync's portable timestamp target type).
            return "DATETIME" + suffix;
        }
        return null;
    }

    @Override
    protected String timestampType() {
        // DATETIME(6), not DATETIME: scale 0 silently truncates fractional seconds on
        // every synced row, and a truncated cursor column skews the row-count audit's
        // "<= watermark" comparison. MySQL 5.6+ and MariaDB 10+ both support (6).
        return "DATETIME(6)";
    }

    /**
     * MySQL requires a temporal default's fractional precision to match the column's:
     * {@code DATETIME(6) DEFAULT CURRENT_TIMESTAMP} is rejected with "Invalid default
     * value" (error 1067), {@code CURRENT_TIMESTAMP(6)} is accepted. {@link #timestampType()}
     * always maps to DATETIME(6), so the default must always carry the (6).
     */
    @Override
    protected String currentTimestampFunction() {
        return "CURRENT_TIMESTAMP(6)";
    }

    @Override
    protected String blobType() {
        return "LONGBLOB";
    }

    @Override
    protected String clobType() {
        return "LONGTEXT";
    }

    @Override
    protected String jsonType() {
        // Native JSON: PG json/jsonb text is valid JSON input.
        return "JSON";
    }

    /** Splits a mapped declaration into its base name and up to two parenthesized numbers. */
    private static final Pattern CAST_TYPE_HEAD = Pattern.compile(
            "^([A-Z ]+?)(?:\\s*\\(\\s*(\\d+)\\s*(?:,\\s*(\\d+)\\s*)?\\))?\\s*$");

    /**
     * T1: MySQL accepts AUTO_INCREMENT only on integer (and floating) types. An Oracle NUMBER
     * or SQL Server DECIMAL identity maps to DECIMAL, which MySQL rejects with
     * ER_WRONG_FIELD_SPEC (1063); force the smallest integer band covering the declared
     * precision. An unconstrained NUMBER (no precision) is treated as 19 digits/BIGINT.
     */
    @Override
    protected String autoIncrementColumnType(ColumnMeta col, DatabaseType sourceType) {
        int jdbcType = col.getJdbcType();
        if (jdbcType != Types.NUMERIC && jdbcType != Types.DECIMAL) {
            return null;
        }
        int digits = col.getSize() == null ? 19 : col.getSize();
        // Bands follow the signed integer maxima: 2 digits fit TINYINT(127), 4 fit
        // SMALLINT(32767), 9 fit INT(2.1e9), anything wider BIGINT.
        if (digits <= 2) {
            return "TINYINT";
        }
        if (digits <= 4) {
            return "SMALLINT";
        }
        if (digits <= 9) {
            return "INT";
        }
        return "BIGINT";
    }

    /**
     * MySQL's default SQL mode treats backslash as an escape inside string literals; source
     * defaults carry the literal value (e.g. {@code a\b}), so double backslashes when
     * rendering for a MySQL-family target. Otherwise a Microsoft/PostgreSQL/Oracle literal
     * containing a backslash is silently changed on MySQL.
     */
    @Override
    protected String normalizeQuotedDefault(String value) {
        String normalized = super.normalizeQuotedDefault(value);
        if (normalized == null || normalized.length() < 2
                || !normalized.startsWith("'") || !normalized.endsWith("'")) {
            return normalized;
        }
        String inner = normalized.substring(1, normalized.length() - 1)
                .replace("\\", "\\\\");
        return "'" + inner + "'";
    }

    /**
     * T2: MySQL allows a CURRENT_TIMESTAMP default only on TIMESTAMP/DATETIME. A DATE column
     * whose source default was SYSDATE/GETDATE() must carry the parenthesized expression
     * form CURRENT_DATE (MySQL 8.0.13+) instead, which is ER_INVALID_DEFAULT (1067) otherwise.
     * Every other non-temporal target type (VARCHAR/CHAR/TEXT/numeric/binary, e.g. an Oracle
     * {@code VARCHAR2(20) DEFAULT SYSDATE} column) must not receive a current-time default at
     * all: MySQL-family products reject it with "Invalid default value" (1067), while the
     * source column itself is still a string column and must keep its mapped VARCHAR type.
     */
    @Override
    protected String adjustDefaultForType(String renderedDefault, String targetType) {
        if (renderedDefault == null) {
            return null;
        }
        String def = renderedDefault.trim().toUpperCase(Locale.ROOT);
        if (!def.startsWith("CURRENT_TIMESTAMP")) {
            return renderedDefault;
        }
        String type = targetType.trim().toUpperCase(Locale.ROOT);
        if ("DATE".equals(type)) {
            if (majorVersion != null && majorVersion > 0 && majorVersion < 8) {
                // Expression defaults (DATE DEFAULT (CURRENT_DATE)) are 8.0.13+; MySQL 5.7
                // rejects the clause, and losing a default is recoverable where a rejected
                // CREATE TABLE is not. MariaDB accepts the parenthesized form from 10.2, and
                // its version number (10+) never lands in this branch — 10.0/10.1 (EOL) are
                // treated the same as 10.2, i.e. exactly as they were before this check.
                return null;
            }
            return "(CURRENT_DATE)";
        }
        // A DATETIME(0) column cannot take CURRENT_TIMESTAMP(6): MySQL compares the
        // fractional precision of the default with the column and rejects the mismatch.
        if (type.startsWith("DATETIME") || type.startsWith("TIMESTAMP")) {
            int open = type.indexOf('(');
            int close = type.indexOf(')', open + 1);
            String digits = open >= 0 && close > open
                    ? type.substring(open + 1, close).trim() : "0";
            return "0".equals(digits) ? "CURRENT_TIMESTAMP"
                    : "CURRENT_TIMESTAMP(" + digits + ")";
        }
        log.debug("Skipping current-time default {} on non-temporal MySQL column type {}",
                renderedDefault, targetType);
        return null;
    }

    /**
     * MySQL's {@code CAST(... AS type)} accepts a fixed allowlist that does not match column
     * DDL: no VARCHAR (CHAR/NCHAR instead), no INT/BIGINT (SIGNED/UNSIGNED), no TIMESTAMP
     * (DATETIME), no VARBINARY (BINARY, and the width is mandatory because bare BINARY means
     * BINARY(1)). LOB/JSON text becomes a width-less CHAR, which returns the full value on
     * the supported versions.
     */
    @Override
    public String castType(String declaration) {
        if (declaration == null || declaration.isBlank()) {
            return null;
        }
        String t = declaration.trim().toUpperCase(Locale.ROOT).replaceAll("\\s+", " ");
        boolean unsigned = false;
        if (t.endsWith(" UNSIGNED")) {
            unsigned = true;
            t = t.substring(0, t.length() - " UNSIGNED".length()).trim();
        }
        Matcher m = CAST_TYPE_HEAD.matcher(t);
        if (!m.matches()) {
            return null;
        }
        String base = m.group(1).trim();
        String width = m.group(2);
        String scale = m.group(3);
        switch (base) {
            case "VARCHAR", "CHAR VARYING", "CHARACTER VARYING", "CHAR", "CHARACTER" -> {
                return charCastType("CHAR", width);
            }
            case "NVARCHAR", "NATIONAL CHAR VARYING", "NATIONAL CHARACTER VARYING",
                    "NCHAR", "NATIONAL CHAR", "NATIONAL CHARACTER" -> {
                return charCastType("NCHAR", width);
            }
            case "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "TEXT", "CLOB", "NCLOB",
                    "LONG", "NTEXT", "JSON" -> {
                return "CHAR";
            }
            case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT",
                    "BIT", "BOOLEAN", "BOOL" -> {
                return unsigned ? "UNSIGNED" : "SIGNED";
            }
            case "DECIMAL", "DEC", "NUMERIC", "FIXED" -> {
                return "DECIMAL" + (width == null ? ""
                        : "(" + width + (scale == null ? "" : "," + scale) + ")");
            }
            case "FLOAT", "REAL", "DOUBLE", "DOUBLE PRECISION" -> {
                // Accepted spellings on MySQL 8.0.17+; the mapper renders only FLOAT/DOUBLE.
                return base;
            }
            case "DATE" -> {
                return "DATE";
            }
            case "TIME" -> {
                // Keep the fractional precision the column mapping asked for; a bare TIME
                // cast would silently round the bound value to whole seconds.
                return "TIME" + (width == null ? "" : "(" + width + ")");
            }
            case "TIMESTAMP", "DATETIME", "SMALLDATETIME" -> {
                return "DATETIME" + (width == null ? "" : "(" + width + ")");
            }
            case "BINARY", "VARBINARY", "BINARY VARYING" -> {
                return width == null ? null : "BINARY(" + width + ")";
            }
            default -> {
                // ENUM, SET, YEAR, UUID, GEOMETRY and friends have no CAST form.
                return null;
            }
        }
    }

    /** CHAR(N)/NCHAR(N) in a MySQL CAST caps the width at 255; a width-less form is legal. */
    private static String charCastType(String name, String width) {
        if (width == null) {
            return name;
        }
        int n = Integer.parseInt(width);
        return n > 255 ? null : name + "(" + n + ")";
    }

    @Override
    protected int maxVarcharLength() {
        // The real ceiling depends on row size and charset; 16383 is safe for utf8mb4.
        return 16383;
    }

    @Override
    protected int maxNumericPrecision() {
        // MySQL 8 / MariaDB DECIMAL: precision up to 65, scale up to 30.
        return 65;
    }

    @Override
    protected int maxDecimalScale() {
        return 30;
    }

    @Override
    protected int maxIdentifierLength() {
        return 64;
    }

    @Override
    protected String autoIncrementClause() {
        return "AUTO_INCREMENT";
    }

    /**
     * MySQL rejects a table whose AUTO_INCREMENT column is not any kind of key
     * (ER_WRONG_AUTO_KEY, 1075). A source identity/serial column without a primary key
     * (legal on PostgreSQL, Oracle and DB2) therefore needs an explicit UNIQUE KEY.
     */
    @Override
    protected String additionalTableConstraint(TableMeta table, String targetTable) {
        ColumnMeta ai = autoIncrementColumnWithoutKey(table);
        if (ai == null) {
            return null;
        }
        return "UNIQUE KEY " + quoteIdentifier(autoKeyName(targetTable, ai.getName()))
                + " (" + quoteIdentifier(ai.getName()) + ")";
    }

    @Override
    public String getAddColumnSql(String schema, String table, ColumnMeta column,
                                  DatabaseType sourceType) {
        return addColumnSql(schema, table, column, sourceType, null, true);
    }

    @Override
    public String getAddColumnSqlWithoutCharset(String schema, String table, ColumnMeta column,
                                                 DatabaseType sourceType) {
        return addColumnSql(schema, table, column, sourceType, null, false);
    }

    /**
     * {@inheritDoc}
     *
     * <p>The narrowing plan is recomputed for the whole table: a column the CREATE TABLE
     * narrowed to LONGTEXT must be added that way too, and a wide column arriving on a
     * table that already sits at the row-size budget may itself have to be narrowed.
     */
    @Override
    public String getAddColumnSql(String schema, String table, ColumnMeta column,
                                  DatabaseType sourceType, TableMeta sourceTable) {
        return addColumnSql(schema, table, column, sourceType, sourceTable, true);
    }

    @Override
    public String getAddColumnSqlWithoutCharset(String schema, String table, ColumnMeta column,
                                                 DatabaseType sourceType, TableMeta sourceTable) {
        return addColumnSql(schema, table, column, sourceType, sourceTable, false);
    }

    private String addColumnSql(String schema, String table, ColumnMeta column,
                                DatabaseType sourceType, TableMeta sourceTable,
                                boolean includeCharset) {
        // The unique key must be part of the SAME ALTER statement: MySQL rejects a standalone
        // ADD COLUMN of an AUTO_INCREMENT column without a key (ER_WRONG_AUTO_KEY, 1075), so a
        // follow-up companion statement would arrive too late.
        String sql = "ALTER TABLE " + qualify(schema, table) + " ADD COLUMN "
                + columnDefinition(column, sourceType, narrowedType(sourceTable, sourceType,
                        column), true, includeCharset);
        if (column.isAutoIncrement() && !column.isPrimaryKey()) {
            sql += ", ADD UNIQUE KEY " + quoteIdentifier(autoKeyName(table, column.getName()))
                    + " (" + quoteIdentifier(column.getName()) + ")";
        }
        return sql;
    }

    private static ColumnMeta autoIncrementColumnWithoutKey(TableMeta table) {
        if (table.getColumns() == null) {
            return null;
        }
        List<String> pk = table.getPrimaryKeys() == null ? List.of()
                : table.getPrimaryKeys().stream()
                        .map(n -> n == null ? null : n.toUpperCase(java.util.Locale.ROOT))
                        .collect(Collectors.toList());
        for (ColumnMeta col : table.getColumns()) {
            if (col.isAutoIncrement()
                    && (col.getName() == null
                        || !pk.contains(col.getName().toUpperCase(java.util.Locale.ROOT)))) {
                return col;
            }
        }
        return null;
    }

    private String autoKeyName(String table, String column) {
        return truncateIdentifier("uk_" + table + "_" + column);
    }

    /** Charset and collation names are catalog identifiers, never free-form SQL. */
    private static final Pattern CHARSET_NAME = Pattern.compile("[A-Za-z0-9_]+");

    /**
     * INNODB plus the source table's own charset/collation when the catalog reported them.
     *
     * <p>Creating every MySQL target table as utf8mb4 silently changed the schema when the
     * source used gbk / utf8mb3 or a different utf8mb4 collation: index key widths, string
     * comparison and unique-key behaviour all follow the table charset. Older targets that
     * do not know a source collation are handled by
     * {@link #createTableSuffixWithoutCharset} at execution time.
     */
    @Override
    protected String createTableSuffix(TableMeta table) {
        StringBuilder sb = new StringBuilder(" ENGINE=InnoDB");
        String charset = table.getCharset();
        String collation = table.getCollation();
        if (charset != null && CHARSET_NAME.matcher(charset).matches()) {
            sb.append(" DEFAULT CHARSET=").append(charset);
            if (collation != null && CHARSET_NAME.matcher(collation).matches()
                    && collation.startsWith(charset + "_")) {
                sb.append(" COLLATE=").append(collation);
            }
        } else {
            sb.append(" DEFAULT CHARSET=utf8mb4");
        }
        appendComment(sb, table);
        return sb.toString();
    }

    /**
     * Keeps a source column's explicit charset/collation override on a MySQL -> MySQL
     * target. Table-level defaults do not cover columns declared with their own
     * {@code COLLATE} (commonly {@code _bin} business keys): copying such a column as the
     * table's case-insensitive default changes unique-index semantics, and MySQL's
     * {@code ON DUPLICATE KEY UPDATE} then merges distinct source rows without any error.
     */
    @Override
    protected String columnCharsetClause(ColumnMeta col, DatabaseType sourceType) {
        if (col == null || sourceType == null
                || sourceType.getFamily() != DatabaseType.DialectFamily.MYSQL) {
            return null;
        }
        if (!col.isCharacterType()) {
            return null;
        }
        String charset = col.getCharset();
        String collation = col.getCollation();
        if (charset == null || !CHARSET_NAME.matcher(charset).matches()) {
            return null;
        }
        StringBuilder sb = new StringBuilder(" CHARACTER SET ").append(charset);
        if (collation != null && CHARSET_NAME.matcher(collation).matches()
                && collation.startsWith(charset + "_")) {
            sb.append(" COLLATE ").append(collation);
        }
        return sb.toString();
    }

    /**
     * Charsets and collations in common use long before MySQL 8. Used by the old-target
     * fallback so a column's explicit {@code _bin}/{@code _cs} override survives when the
     * table-level default collation (for example {@code utf8mb4_0900_ai_ci}) is unknown on
     * the target. Dropping a binary override silently changes unique-index equality and
     * makes {@code ON DUPLICATE KEY UPDATE} merge distinct source keys.
     */
    private static final Set<String> LEGACY_FALLBACK_CHARSETS = Set.of(
            "utf8mb4", "utf8", "latin1", "ascii", "gbk", "big5", "gb2312", "gb18030",
            "sjis", "ujis", "euckr", "cp932", "ucs2", "utf16", "utf16le", "utf32");

    private static final Set<String> LEGACY_FALLBACK_COLLATIONS = Set.of(
            "utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci",
            "utf8_bin", "utf8_general_ci", "utf8_unicode_ci",
            "latin1_bin", "latin1_swedish_ci", "latin1_general_ci", "latin1_general_cs",
            "ascii_bin", "ascii_general_ci",
            "gbk_bin", "gbk_chinese_ci",
            "big5_bin", "big5_chinese_ci",
            "gb2312_bin", "gb2312_chinese_ci",
            "gb18030_bin", "gb18030_chinese_ci",
            "sjis_bin", "sjis_japanese_ci",
            "ujis_bin", "ujis_japanese_ci",
            "euckr_bin", "euckr_korean_ci",
            "cp932_bin", "cp932_japanese_ci",
            "ucs2_bin", "ucs2_general_ci", "ucs2_unicode_ci",
            "utf16_bin", "utf16_general_ci", "utf16_unicode_ci",
            "utf32_bin", "utf32_general_ci", "utf32_unicode_ci");

    @Override
    protected String columnCharsetClauseWithoutCharset(ColumnMeta col,
                                                       DatabaseType sourceType) {
        if (col == null || sourceType == null
                || sourceType.getFamily() != DatabaseType.DialectFamily.MYSQL
                || !col.isCharacterType()) {
            return null;
        }
        String charset = col.getCharset();
        String collation = col.getCollation();
        if (charset == null || !CHARSET_NAME.matcher(charset).matches()
                || !LEGACY_FALLBACK_CHARSETS.contains(charset.toLowerCase(Locale.ROOT))) {
            return null;
        }
        if (collation == null || collation.isBlank()) {
            return " CHARACTER SET " + charset;
        }
        String normalized = collation.toLowerCase(Locale.ROOT);
        String charsetPrefix = charset.toLowerCase(Locale.ROOT) + "_";
        if (!CHARSET_NAME.matcher(collation).matches()
                || !normalized.startsWith(charsetPrefix)
                || !LEGACY_FALLBACK_COLLATIONS.contains(normalized)) {
            // The collation itself may be the name the target rejected. Keep the legacy
            // charset so a column that differs from the table default keeps its encoding,
            // and let the target's default collation for that charset take over.
            return " CHARACTER SET " + charset;
        }
        return " CHARACTER SET " + charset + " COLLATE " + collation;
    }

    @Override
    protected String createTableSuffixWithoutCharset(TableMeta table) {
        String charset = table == null ? null : table.getCharset();
        String fallbackCharset = charset != null
                && CHARSET_NAME.matcher(charset).matches()
                && LEGACY_FALLBACK_CHARSETS.contains(charset.toLowerCase(Locale.ROOT))
                ? charset : "utf8mb4";
        StringBuilder sb = new StringBuilder(" ENGINE=InnoDB DEFAULT CHARSET=")
                .append(fallbackCharset);
        appendComment(sb, table);
        return sb.toString();
    }

    private void appendComment(StringBuilder sb, TableMeta table) {
        if (table.getRemarks() != null && !table.getRemarks().isBlank()) {
            sb.append(" COMMENT='").append(escape(tableComment(table.getRemarks()))).append('\'');
        }
    }

    /**
     * Updates the comment of a table that already exists. MySQL has no {@code COMMENT ON}
     * statement, but {@code ALTER TABLE ... COMMENT = '...'} is a metadata-only change.
     * A null/blank comment clears it, so a comment removed at the source does not linger.
     */
    @Override
    public String getAlterTableCommentSql(String schema, String table, String comment) {
        return "ALTER TABLE " + qualify(schema, table) + " COMMENT='"
                + escape(tableComment(comment)) + "'";
    }

    /** MySQL rejects table comments longer than 2048 characters (error 1629). */
    private static String tableComment(String comment) {
        if (comment == null) {
            return "";
        }
        return comment.length() > MAX_TABLE_COMMENT_LENGTH
                ? comment.substring(0, MAX_TABLE_COMMENT_LENGTH) : comment;
    }

    private String escape(String s) {
        return s.replace("\\", "\\\\").replace("'", "''");
    }

    /**
     * MySQL stores a column comment inline in the column definition, so it travels with the
     * statement that creates or alters the column. Comments longer than 1024 characters are
     * rejected (error 1629), hence the truncation.
     */
    @Override
    protected String columnCommentClause(ColumnMeta col) {
        String remarks = col.getRemarks();
        if (remarks == null || remarks.isBlank()) {
            return "";
        }
        String text = remarks.length() > MAX_COMMENT_LENGTH
                ? remarks.substring(0, MAX_COMMENT_LENGTH) : remarks;
        return " COMMENT '" + escape(text) + "'";
    }

    /**
     * InnoDB's row limit is 65535 bytes for CHAR/VARCHAR columns, and utf8mb4 charges four
     * bytes per character. An Oracle table with dozens of {@code VARCHAR2(4000)} columns —
     * ordinary in Chinese enterprise schemas — maps to far more than that, and CREATE TABLE
     * fails with ER_TOO_BIG_ROWSIZE (1118), taking the whole table with it.
     *
     * <p>Columns that cannot fit are narrowed to LONGTEXT, which costs a 20-byte pointer in
     * the row regardless of content. Widest columns go first (fewest conversions, least
     * change), and the order is data first, indexes second: columns no index depends on,
     * then ordinary-index columns (their index becomes a prefix index), then UNIQUE columns.
     * A UNIQUE column is narrowed only when nothing else can make the row fit — its index
     * is then skipped rather than weakened, because prefix uniqueness would reject rows the
     * source accepts. Primary-key columns are never narrowed at all: MySQL cannot put TEXT
     * in a PRIMARY KEY. The 60000 budget leaves headroom for the row header, null bitmap
     * and length bytes.
     */
    @Override
    protected long maxPrimaryKeyBytes() {
        // InnoDB DYNAMIC row format (MySQL 5.7.7+ / 8.0): 3072 bytes per index key. Older
        // compact-row servers cap at 767; the narrowed declaration is still safe there only
        // when the source fits, and the target reports its own error otherwise.
        return 3072L;
    }

    @Override
    protected int keyTextBytesPerChar(ColumnMeta col, DatabaseType sourceType,
                                      String effectiveType) {
        String charset = col.getCharset();
        if (charset == null) {
            return 4;                       // utf8mb4 default worst case
        }
        String lower = charset.trim().toLowerCase(Locale.ROOT);
        if (lower.startsWith("utf8mb4")) {
            return 4;
        }
        if (lower.startsWith("utf8")) {
            return 3;
        }
        if (lower.startsWith("ucs2") || lower.startsWith("utf16")) {
            return 4;
        }
        if (lower.startsWith("gbk") || lower.startsWith("big5")
                || lower.startsWith("gb2312") || lower.startsWith("sjis")) {
            return 2;
        }
        return 1;                           // latin1 / ascii / binary
    }

    @Override
    protected boolean appliesKeyWidthSeparately() {
        return false;
    }

    @Override
    protected Map<String, String> createColumnTypeOverrides(TableMeta table,
                                                            DatabaseType sourceType) {
        return narrowedColumns(table, sourceType, true);
    }

    /**
     * @param report whether to log the narrowing and the "still too wide" diagnosis. Index
     *               DDL recomputes the same plan once per index and must stay quiet: the
     *               table's own CREATE (or its absence from this cycle) already reported it.
     */
    private Map<String, String> narrowedColumns(TableMeta table, DatabaseType sourceType,
                                                boolean report) {
        if (table.getColumns() == null || table.getColumns().isEmpty()) {
            return Map.of();
        }
        Map<String, String> keyOverrides = new LinkedHashMap<>();
        applyKeyWidthOverrides(table, sourceType, keyOverrides);
        Map<String, String> types = new LinkedHashMap<>();
        Map<String, Long> bytes = new LinkedHashMap<>();
        long total = 0;
        for (ColumnMeta col : table.getColumns()) {
            String type = keyOverrides.getOrDefault(keyOf(col), mappedType(col, sourceType));
            types.put(keyOf(col), type);
            long size = estimateRowBytes(type);
            bytes.put(keyOf(col), size);
            total += size;
        }
        if (total <= ROW_SIZE_BUDGET) {
            return keyOverrides;
        }

        Set<String> indexed = indexedColumns(table);
        Set<String> uniqueKeys = uniqueKeyColumns(table);
        Set<String> primaryKeys = primaryKeyColumns(table);
        List<ColumnMeta> candidates = new ArrayList<>();
        for (ColumnMeta col : table.getColumns()) {
            // A primary-key column can never become LONGTEXT: MySQL cannot put a TEXT
            // column in a PRIMARY KEY, so converting one would turn the row-size error into
            // an "incorrect table definition" error. Leave keys alone and narrow the rest.
            if (!col.isAutoIncrement() && !primaryKeys.contains(keyOf(col))
                    && isCharType(types.get(keyOf(col)))) {
                candidates.add(col);
            }
        }
        candidates.sort(Comparator.comparingLong(
                (ColumnMeta c) -> bytes.get(keyOf(c))).reversed());

        long originalTotal = total;
        Map<String, String> overrides = new LinkedHashMap<>(keyOverrides);
        List<String> converted = new ArrayList<>();
        // Data first, indexes last: widening a column costs its index, so columns no index
        // depends on go first, then ordinary indexes, and UNIQUE columns only when the row
        // cannot be made to fit any other way.
        for (int pass = PASS_UNINDEXED; pass <= PASS_UNIQUE; pass++) {
            total = convertWithinBudget(candidates, pass, indexed, uniqueKeys, types, bytes,
                    total, overrides, converted);
        }

        if (report && !converted.isEmpty()) {
            log.warn("Table {} needs {} bytes per row on MySQL (utf8mb4 limit ~65535); "
                            + "converted {} column(s) to LONGTEXT, row now ~{} bytes: {}",
                    table.getName(), originalTotal, converted.size(), total,
                    String.join(", ", converted));
        }
        if (report && total > ROW_SIZE_BUDGET) {
            // Everything convertible has been converted and the row still does not fit. The
            // remaining width is in keys or fixed-size types, which cannot be narrowed
            // without changing the table's meaning; say so once instead of letting MySQL
            // answer with a bare ER_TOO_BIG_ROWSIZE.
            log.error("Table {} still needs ~{} bytes per row after narrowing what is safe"
                            + " (MySQL limit ~65535); CREATE TABLE is likely to fail with"
                            + " ER_TOO_BIG_ROWSIZE (1118). Review the key columns or shorten"
                            + " the widest source columns.",
                    table.getName(), total);
        }
        return overrides;
    }

    private long convertWithinBudget(List<ColumnMeta> candidates, int pass,
                                     Set<String> indexed, Set<String> uniqueKeys,
                                     Map<String, String> types, Map<String, Long> bytes,
                                     long total, Map<String, String> overrides,
                                     List<String> converted) {
        for (ColumnMeta col : candidates) {
            if (total <= ROW_SIZE_BUDGET) {
                break;
            }
            String key = keyOf(col);
            int columnPass = !indexed.contains(key) ? PASS_UNINDEXED
                    : (uniqueKeys.contains(key) ? PASS_UNIQUE : PASS_INDEXED);
            if (pass != columnPass || overrides.containsKey(key)) {
                continue;
            }
            total -= bytes.get(key);
            total += LOB_ROW_BYTES;
            overrides.put(key, clobType());
            converted.add(col.getName() + " (" + types.get(key) + ")");
        }
        return total;
    }

    private String mappedType(ColumnMeta col, DatabaseType sourceType) {
        if (col.isAutoIncrement() && autoIncrementColumnType(col, sourceType) != null) {
            return autoIncrementColumnType(col, sourceType);
        }
        return mapType(col, sourceType);
    }

    private static Set<String> primaryKeyColumns(TableMeta table) {
        Set<String> names = new HashSet<>();
        if (table.getPrimaryKeys() != null) {
            for (String pk : table.getPrimaryKeys()) {
                if (pk != null) {
                    names.add(pk.toUpperCase(Locale.ROOT));
                }
            }
        }
        for (ColumnMeta col : table.getColumns()) {
            if (col.isPrimaryKey() && col.getName() != null) {
                names.add(keyOf(col));
            }
        }
        return names;
    }

    /** Columns any primary-key or UNIQUE index covers; narrowing them costs an index. */
    private static Set<String> uniqueKeyColumns(TableMeta table) {
        Set<String> names = new HashSet<>(primaryKeyColumns(table));
        if (table.getIndexes() != null) {
            for (IndexMeta index : table.getIndexes()) {
                if (index.getColumns() == null || (!index.isUnique() && !index.isPrimaryKey())) {
                    continue;
                }
                for (String column : index.getColumns()) {
                    if (column != null) {
                        names.add(column.toUpperCase(Locale.ROOT));
                    }
                }
            }
        }
        return names;
    }

    private static Set<String> indexedColumns(TableMeta table) {
        Set<String> names = new HashSet<>(primaryKeyColumns(table));
        if (table.getIndexes() != null) {
            for (IndexMeta index : table.getIndexes()) {
                if (index.getColumns() == null) {
                    continue;
                }
                for (String column : index.getColumns()) {
                    if (column != null) {
                        names.add(column.toUpperCase(Locale.ROOT));
                    }
                }
            }
        }
        return names;
    }

    private static final Pattern CHAR_TYPE =
            Pattern.compile("^(?:VAR)?CHAR\\((\\d+)\\)$", Pattern.CASE_INSENSITIVE);

    private static boolean isCharType(String type) {
        return type != null && CHAR_TYPE.matcher(type.trim()).matches();
    }

    private static boolean isLobTypeName(String type) {
        if (type == null) {
            return false;
        }
        String upper = type.trim().toUpperCase(Locale.ROOT);
        return upper.contains("TEXT") || upper.startsWith("CLOB") || upper.startsWith("BLOB");
    }

    /**
     * Worst-case bytes this mapped type contributes to InnoDB's row size. utf8mb4 charges
     * four bytes per character; VARCHAR and CHAR count in full (the row limit is about the
     * declared maximum, not the stored value). TEXT/BLOB/JSON keep only a pointer in the row.
     */
    private static long estimateRowBytes(String type) {
        if (type == null) {
            return 32;
        }
        String upper = type.trim().toUpperCase(Locale.ROOT);
        Matcher charType = CHAR_TYPE.matcher(upper);
        if (charType.matches()) {
            return Long.parseLong(charType.group(1)) * 4L + 2;
        }
        if (upper.startsWith("VARBINARY(") || upper.startsWith("BINARY(")) {
            int open = upper.indexOf('(');
            int close = upper.indexOf(')', open);
            try {
                return Long.parseLong(upper.substring(open + 1, close)) + 2;
            } catch (RuntimeException e) {
                return 32;
            }
        }
        if (upper.contains("TEXT") || upper.contains("BLOB") || upper.equals("JSON")) {
            return LOB_ROW_BYTES;
        }
        if (upper.startsWith("DECIMAL") || upper.startsWith("NUMERIC")) {
            return 32;
        }
        return 16;
    }

    @Override
    public String getModifyColumnSql(String schema, String table, ColumnMeta column,
                                     DatabaseType sourceType) {
        return modifyColumnSql(schema, table, column, sourceType, null, true);
    }

    @Override
    public String getModifyColumnSqlWithoutCharset(String schema, String table,
                                                    ColumnMeta column, DatabaseType sourceType) {
        return modifyColumnSql(schema, table, column, sourceType, null, false);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Without the table's narrowing plan a comment edit would reissue the column's wide
     * source type — widening a LONGTEXT column and pushing the table back over MySQL's
     * row-size limit.
     */
    @Override
    public String getModifyColumnSql(String schema, String table, ColumnMeta column,
                                     DatabaseType sourceType, TableMeta sourceTable) {
        return modifyColumnSql(schema, table, column, sourceType, sourceTable, true);
    }

    @Override
    public String getModifyColumnSqlWithoutCharset(String schema, String table,
                                                    ColumnMeta column, DatabaseType sourceType,
                                                    TableMeta sourceTable) {
        return modifyColumnSql(schema, table, column, sourceType, sourceTable, false);
    }

    private String modifyColumnSql(String schema, String table, ColumnMeta column,
                                   DatabaseType sourceType, TableMeta sourceTable,
                                   boolean includeCharset) {
        return "ALTER TABLE " + qualify(schema, table) + " MODIFY COLUMN "
                + columnDefinition(column, sourceType, narrowedType(sourceTable, sourceType,
                        column), true, includeCharset);
    }

    /** The LONGTEXT override for this column, or null when the plan leaves it as mapped. */
    private String narrowedType(TableMeta sourceTable, DatabaseType sourceType,
                                ColumnMeta column) {
        if (sourceTable == null) {
            return null;
        }
        return narrowedColumns(sourceTable, sourceType, false).get(keyOf(column));
    }

    /**
     * {@inheritDoc}
     *
     * <p>A column this table had narrowed to LONGTEXT cannot be indexed without a key
     * length (error 1170), so the index is built as a prefix index over the first
     * {@value #INDEX_PREFIX_CHARS} characters. That keeps the index usable for lookups on
     * narrow values, but it no longer covers the whole column or answers range scans over
     * it, so the divergence is logged.
     *
     * <p>A UNIQUE index whose column was narrowed returns {@code null} instead: a prefix
     * would enforce uniqueness on the first characters only and reject rows the source
     * accepts. Data sync matters more than the index, so the caller skips it.
     */
    @Override
    public String getCreateIndexSql(IndexMeta index, String schema, String table,
                                    TableMeta sourceTable, DatabaseType sourceType) {
        if (sourceTable == null) {
            return super.getCreateIndexSql(index, schema, table);
        }
        Map<String, String> narrowed = narrowedColumns(sourceTable, sourceType, false);
        if (narrowed.isEmpty()) {
            return super.getCreateIndexSql(index, schema, table);
        }

        List<String> columns = new ArrayList<>();
        List<String> prefixed = new ArrayList<>();
        for (String column : index.getColumns()) {
            String override = column == null ? null
                    : narrowed.get(column.toUpperCase(Locale.ROOT));
            if (override != null && isLobTypeName(override)) {
                columns.add(quoteIdentifier(column) + "(" + INDEX_PREFIX_CHARS + ")");
                prefixed.add(column);
            } else {
                columns.add(quoteIdentifier(column));
            }
        }
        if (index.isUnique()) {
            if (prefixed.isEmpty()) {
                return super.getCreateIndexSql(index, schema, table);
            }
            log.warn("NOT creating unique index {} on {}: column(s) {} had to be widened to "
                            + "LONGTEXT to fit MySQL's row limit and cannot carry a unique key. "
                            + "Data still syncs; the target has no uniqueness enforcement for it.",
                    index.getName(), table, String.join(", ", prefixed));
            return null;
        }
        if (!prefixed.isEmpty()) {
            log.warn("Index {} on {} covers column(s) {} that were narrowed to LONGTEXT; "
                            + "created as a prefix index over the first {} characters. The index "
                            + "still serves lookups but does not cover the full column, unlike "
                            + "the source index.",
                    index.getName(), table, String.join(", ", prefixed), INDEX_PREFIX_CHARS);
        }
        return "CREATE INDEX " + quoteIdentifier(indexNameFor(index, table)) + " ON "
                + qualify(schema, table) + " (" + String.join(", ", columns) + ")";
    }

    @Override
    public String getDropIndexSql(IndexMeta index, String schema, String table) {
        // MySQL scopes index names to the table, so the table must be named.
        return "DROP INDEX " + quoteIdentifier(indexNameFor(index, table))
                + " ON " + qualify(schema, table);
    }

    @Override
    public List<String> getCreateViewSql(ViewMeta view, String schema, DatabaseType sourceType) {
        List<String> stmts = new ArrayList<>();
        stmts.add("CREATE OR REPLACE VIEW " + qualify(schema, view.getName())
                + " AS " + view.getDefinition());
        return stmts;
    }

    @Override
    public List<String> getCreateProcedureSql(ProcedureMeta procedure, String schema,
                                              DatabaseType sourceType) {
        List<String> stmts = new ArrayList<>();
        boolean isFunction = procedure.isFunction();
        // MySQL has no CREATE OR REPLACE for routines, so drop first. IF EXISTS keeps the
        // pair idempotent when the routine is not there yet.
        stmts.add("DROP " + (isFunction ? "FUNCTION" : "PROCEDURE") + " IF EXISTS "
                + qualify(schema, procedure.getName()));

        String body = procedure.getDefinition();
        if (body == null || body.isBlank()) {
            return List.of();
        }
        String header = buildHeader(procedure, schema, isFunction);
        String trimmed = body.trim();
        // information_schema.ROUTINES stores only the body, without the CREATE header.
        String full = trimmed.toUpperCase().startsWith("CREATE")
                ? rewriteRoutineHeader(trimmed, schema, procedure)
                : header + "\n" + trimmed;
        stmts.add(full);
        return stmts;
    }

    @Override
    public boolean dropsBeforeRoutineCreate() {
        return true;
    }

    private String buildHeader(ProcedureMeta proc, String schema, boolean isFunction) {
        String params = proc.getParameters().stream()
                .filter(p -> !"RETURN".equalsIgnoreCase(p.getMode()))
                .map(p -> (isFunction ? "" : p.getMode() + " ")
                        + quoteIdentifierWithCase(p.getName(), false) + " " + p.getTypeName())
                .collect(Collectors.joining(", "));
        StringBuilder sb = new StringBuilder("CREATE ")
                .append(isFunction ? "FUNCTION " : "PROCEDURE ")
                .append(qualify(schema, proc.getName()))
                .append('(').append(params).append(')');
        if (isFunction) {
            String ret = proc.getReturnType();
            // If no return type was mapped by RoutineTypeMapper, block the apply path instead
            // of falling back to VARCHAR(255) silently. The conversion check already did that.
            if (ret != null) {
                sb.append("\nRETURNS ").append(ret);
            }
            // Omit DETERMINISTIC: MySQL only requires it for functions with non-deterministic
            // behavior (not a safe default for automatically converted routines).
        }
        return sb.toString();
    }

    @Override
    public boolean supportsOnDuplicateKeyUpsert() {
        return true;
    }

    /**
     * {@code INSERT ... ON DUPLICATE KEY UPDATE} — natively idempotent, and it keys off any
     * unique constraint, so it also absorbs unique-key conflicts, not just primary keys.
     */
    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns) {
        String insert = "INSERT INTO " + qualify(schema, table)
                + " (" + quotedList(columns) + ") VALUES (" + placeholders(columns.size()) + ")";
        if (pkColumns == null || pkColumns.isEmpty()) {
            return insert;
        }
        List<String> updatable = nonKeyColumns(columns, pkColumns);
        if (updatable.isEmpty()) {
            // Key-only table: a no-op update makes the statement a safe idempotent insert.
            String anyCol = quoteIdentifier(columns.get(0));
            return insert + " ON DUPLICATE KEY UPDATE " + anyCol + " = " + anyCol;
        }
        String updates = updatable.stream()
                .map(c -> quoteIdentifier(c) + " = VALUES(" + quoteIdentifier(c) + ")")
                .collect(Collectors.joining(", "));
        return insert + " ON DUPLICATE KEY UPDATE " + updates;
    }

    @Override
    public boolean supportsUpsertGuard() {
        // ON DUPLICATE KEY UPDATE has nowhere to put the row comparison; MySQL's own
        // affected-rows semantics already report 0 for an unchanged replay.
        return false;
    }

    @Override
    public boolean supportsInsertFirstInitialLoad() {
        return true;
    }

    @Override
    public String getPaginationSql(String baseSql, long offset, int limit) {
        return baseSql + " LIMIT " + limit + " OFFSET " + offset;
    }

    @Override
    public String getDisableConstraintsSql() {
        return "SET FOREIGN_KEY_CHECKS = 0";
    }

    @Override
    public String getEnableConstraintsSql() {
        return "SET FOREIGN_KEY_CHECKS = 1";
    }

}
