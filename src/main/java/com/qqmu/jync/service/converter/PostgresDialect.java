package com.qqmu.jync.service.converter;

import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * PostgreSQL dialect, shared with 人大金仓 (KingBase), 瀚高 (HighGo) and the other
 * PG-9.5+ derivatives. The products that diverge on the upsert have their own dialect:
 * openGauss ({@link OpenGaussDialect}) and Huawei GaussDB ({@link GaussDbDialect}) use the
 * MySQL-flavoured form (GaussDB owns its copy so openGauss changes do not reach it),
 * Vastbase ({@link VastbaseDialect}) accepts ON CONFLICT but rejects the unchanged-row
 * WHERE, and 神通 OSCAR ({@link OscarDialect}) speaks Oracle-style MERGE.
 */
@Component
@Slf4j
public class PostgresDialect extends AbstractSqlDialect {

    @Override
    public DatabaseType.DialectFamily family() {
        return DatabaseType.DialectFamily.POSTGRES;
    }

    @Override
    public boolean quotedIdentifiersCaseSensitive() {
        return true;
    }

    @Override
    public boolean materializesTextStreams() {
        return true;
    }

    /**
     * Whether this product keeps the PG-only types (interval, network types, xml and the
     * built-in array types) as native columns. Only products whose connection URL is
     * forced to {@code stringtype=unspecified} qualify: Jync reads those values as the
     * server's text and the server infers the column type. The shared family dialect
     * (Vastbase, OSCAR) keeps the portable landing.
     */
    @Override
    public boolean supportsOnConflictUpsert() {
        return true;
    }

    protected boolean preservesPgOnlyTypes() {
        return false;
    }

    /** Whether the product has PostgreSQL 10's {@code macaddr8}. */
    protected boolean supportsMacaddr8() {
        return false;
    }

    /**
     * {@code COPY tbl (cols) FROM STDIN CSV}: one parse, no per-row round trips. The column
     * list is quoted with the same rules as every other statement, so mixed-case targets
     * land in the right columns.
     */
    @Override
    public String getCopyInSql(String schema, String table, List<String> columns) {
        StringBuilder sb = new StringBuilder("COPY ")
                .append(qualify(schema, table)).append(" (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(quoteIdentifier(columns.get(i)));
        }
        return sb.append(") FROM STDIN CSV").toString();
    }

    @Override
    public String getCopyInSqlQualified(String qualifiedTable, List<String> columns) {
        StringBuilder sb = new StringBuilder("COPY ").append(qualifiedTable).append(" (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(quoteIdentifier(columns.get(i)));
        }
        return sb.append(") FROM STDIN CSV").toString();
    }

    @Override
    public String mapType(ColumnMeta column, DatabaseType sourceType) {
        if (preservesPgOnlyTypes() && sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.POSTGRES
                && column.getTypeName() != null) {
            String type = column.getTypeName().trim().toLowerCase(Locale.ROOT);
            String preserved = preservedPgOnlyType(type);
            if (preserved != null) {
                return preserved;
            }
            // Same-family shape preservation for types the generic portable mapping would
            // rewrite: bit(4) became SMALLINT, money became DOUBLE PRECISION, and
            // timestamp(3)/timestamptz(2)/time(4) lost their fractional-second precision.
            if ("text".equals(type)) {
                // pgjdbc reports text as an unbounded VARCHAR (size Integer.MAX_VALUE), so
                // the generic path created the target as VARCHAR. The two are storage-
                // equivalent, but a same-family structure compare then reports a type change.
                return "TEXT";
            }
            if ("numeric".equals(type)
                    && (column.getSize() == null || column.getSize() <= 0)) {
                // Unconstrained NUMERIC has no declared precision/scale. The portable
                // fallback DECIMAL(38,10) caps both, rejecting or rounding values the source
                // column accepts.
                return "NUMERIC";
            }
            if ("varbit".equals(type)) {
                int n = column.getSize() == null ? 0 : column.getSize();
                boolean unbounded = n <= 0 || n > 10_485_760;
                return unbounded ? "VARBIT" : "VARBIT(" + n + ")";
            }
            // Fixed bit(n) is deliberately NOT preserved. Jync reads it as its integer value
            // (the bind image every target shares), and PostgreSQL has no assignment cast
            // from integer or boolean to bit: "column b is of type bit but expression is of
            // type integer" (verified on 16). A preserved bit column therefore rejected
            // every row. MySQL keeps bit(n) because MySQL accepts the numeric assignment;
            // PostgreSQL lands it as BOOLEAN for bit(1) and an integer type for wider bits,
            // exactly like the project-wide BIT(n>1)-is-an-integer rule.
            if ("money".equals(type)) {
                return "MONEY";
            }
            if ("timestamp".equals(type) || "timestamptz".equals(type)
                    || "time".equals(type) || "timetz".equals(type)) {
                Integer digits = column.getDecimalDigits();
                if (digits != null && digits >= 0 && digits <= 6) {
                    String base = switch (type) {
                        case "timestamp" -> "TIMESTAMP";
                        case "timestamptz" -> "TIMESTAMPTZ";
                        case "time" -> "TIME";
                        default -> "TIMETZ";
                    };
                    return base + "(" + digits + ")";
                }
            }
        }
        return super.mapType(column, sourceType);
    }

    private String preservedPgOnlyType(String type) {
        switch (type) {
            case "uuid":
                return "UUID";
            case "interval":
                return "INTERVAL";
            case "inet":
                return "INET";
            case "cidr":
                return "CIDR";
            case "macaddr":
                return "MACADDR";
            case "macaddr8":
                return supportsMacaddr8() ? "MACADDR8" : null;
            case "xml":
                return "XML";
            case "json":
                return "JSON";
            case "jsonb":
                return "JSONB";
            default:
                return type.startsWith("_") ? arrayType(type.substring(1)) : null;
        }
    }

    /**
     * A PostgreSQL array's JDBC type name is the internal {@code _element} spelling; the DDL
     * is {@code element[]}. Only the common built-in element types are rendered: a
     * user-defined enum or extension type does not exist on the target, and the
     * special-element arrays (uuid/json/interval/network/xml) were not probed as arrays, so
     * they keep the text landing until they are.
     */
    private String arrayType(String element) {
        switch (element) {
            case "int2", "int4", "int8", "float4", "float8", "numeric", "bool", "text",
                    "varchar", "bpchar", "date", "time", "timetz", "timestamp",
                    "timestamptz", "bytea":
                return element + "[]";
            default:
                return null;
        }
    }

    /**
     * PgJDBC 42.x converts a zone-less {@code LocalDateTime} through
     * {@code Timestamp.valueOf}, which reads the fields in the JVM zone; a pre-1949
     * Shanghai DST-gap wall clock (1948-05-01 00:00, say) is stored as 01:00. The same
     * conversion happens for {@code setObject(idx, value, Types.TIMESTAMP)}; only the
     * fixed-offset calendar bind hands the driver the wall clock. openGauss and the other
     * PgJDBC-derived drivers inherit this.
     */
    @Override
    public boolean bindsZoneLessTemporalThroughUtcCalendar() {
        return true;
    }

    /** NAMEDATALEN minus the terminator. PostgreSQL truncates silently, which is worse. */
    @Override
    public int maxIdentifierBytes() {
        return 63;
    }

    /**
     * The driver's {@code setFetchSize} is silently ignored with autocommit on — it reads
     * the entire result set into memory — so a streamed read has to run in a transaction.
     * openGauss and GaussDB speak the same protocol and inherit this.
     */
    @Override
    public boolean requiresTransactionalSourceForStreaming() {
        return true;
    }

    @Override
    protected char quoteChar() {
        return '"';
    }

    @Override
    protected String booleanType() {
        return "BOOLEAN";
    }

    @Override
    protected String tinyIntType() {
        // PostgreSQL has no 1-byte integer.
        return "SMALLINT";
    }

    @Override
    protected String smallIntType() {
        return "SMALLINT";
    }

    @Override
    protected String intType() {
        return "INTEGER";
    }

    @Override
    protected String bigIntType() {
        return "BIGINT";
    }

    @Override
    protected String floatType() {
        return "REAL";
    }

    @Override
    protected String doubleType() {
        return "DOUBLE PRECISION";
    }

    @Override
    protected String dateType() {
        return "DATE";
    }

    @Override
    protected String timeType() {
        return "TIME";
    }

    @Override
    protected String timestampType() {
        return "TIMESTAMP";
    }

    @Override
    protected String timeTzType() {
        return "TIME WITH TIME ZONE";
    }

    @Override
    protected String timestampTzType() {
        return "TIMESTAMP WITH TIME ZONE";
    }

    @Override
    protected String blobType() {
        return "BYTEA";
    }

    @Override
    protected String clobType() {
        return "TEXT";
    }

    @Override
    protected String binaryType(int size) {
        // BYTEA is unbounded; there is no sized binary type.
        return "BYTEA";
    }

    @Override
    protected String varcharType(int size) {
        if (size <= 0 || size > 10485760) {
            // An unbounded source VARCHAR (pgjdbc reports 2147483647) keeps its own type
            // instead of being rewritten to TEXT: the two are capacity-equivalent, but a
            // same-family structure comparison then no longer reports a type change.
            return "VARCHAR";
        }
        return "VARCHAR(" + size + ")";
    }

    @Override
    protected int maxCharLength() {
        // character(n) is bounded only by the 1 GB field limit, so a declared width can be
        // kept instead of being clamped to MySQL's 255.
        return 10485760;
    }

    @Override
    protected int maxIdentifierLength() {
        return 63;
    }

    @Override
    protected boolean indexNamesAreGlobal() {
        // Index names live in the schema namespace alongside tables.
        return true;
    }

    @Override
    protected String renderBooleanDefault(boolean value) {
        return value ? "TRUE" : "FALSE";
    }

    /**
     * Connector/J reports MySQL {@code TINYINT(1)} as a boolean, so the column maps to
     * {@code BOOLEAN} — but the source default arrives as the bare number {@code 0}/{@code 1}
     * and {@code renderDefaultValue} copies a numeric literal verbatim before any boolean
     * conversion happens. PostgreSQL rejects {@code BOOLEAN DEFAULT 0} ("default expression is
     * of type integer"), so re-render the two boolean values and drop any other number, which
     * has no boolean meaning (losing a default keeps the table creatable).
     */
    @Override
    protected String adjustDefaultForType(String renderedDefault, String targetType) {
        if (renderedDefault == null || !"BOOLEAN".equals(targetType)
                || !isNumeric(renderedDefault)) {
            return renderedDefault;
        }
        if ("0".equals(renderedDefault)) {
            return renderBooleanDefault(false);
        }
        if ("1".equals(renderedDefault)) {
            return renderBooleanDefault(true);
        }
        log.debug("Skipping non-boolean numeric default {} on a BOOLEAN column",
                renderedDefault);
        return null;
    }

    /** SERIAL/BIGSERIAL create the sequence and default in one token. */
    @Override
    protected String autoIncrementColumnType(ColumnMeta col, DatabaseType sourceType) {
        // Only integer/exact-numeric columns can be SERIAL. PgJDBC can report
        // IS_AUTOINCREMENT for a varchar with a nextval() default; rendering SERIAL there
        // silently changes the column type.
        int jdbcType = col.getJdbcType();
        if (jdbcType != Types.TINYINT && jdbcType != Types.SMALLINT
                && jdbcType != Types.INTEGER && jdbcType != Types.BIGINT
                && jdbcType != Types.NUMERIC && jdbcType != Types.DECIMAL) {
            return null;
        }
        String base = mapType(col, sourceType);
        if ("BIGINT".equals(base)) {
            return "BIGSERIAL";
        }
        if ("SMALLINT".equals(base)) {
            return "SMALLSERIAL";
        }
        // An identity declared over a wider numeric — Oracle's NUMBER, MySQL's BIGINT
        // UNSIGNED — maps to DECIMAL(p,0), and SERIAL is a 32-bit INTEGER: every key above
        // 2^31 would fail to insert. Take the 64-bit sequence once nine digits no longer fit.
        if (base.startsWith("DECIMAL(") || base.startsWith("NUMERIC(")) {
            return numericPrecision(base) > 9 ? "BIGSERIAL" : "SERIAL";
        }
        return "SERIAL";
    }

    /** Declared precision of a rendered {@code DECIMAL(p,s)}; wide when it cannot be read. */
    private static int numericPrecision(String type) {
        int open = type.indexOf('(');
        int end = type.indexOf(',', open);
        if (end < 0) {
            end = type.indexOf(')', open);
        }
        try {
            return Integer.parseInt(type.substring(open + 1, end).trim());
        } catch (RuntimeException e) {
            return Integer.MAX_VALUE;
        }
    }

    @Override
    public String getModifyColumnSql(String schema, String table, ColumnMeta column,
                                     DatabaseType sourceType) {
        // PostgreSQL needs one ALTER per aspect; USING makes an incompatible cast explicit.
        return "ALTER TABLE " + qualify(schema, table) + " ALTER COLUMN "
                + quoteIdentifier(column.getName()) + " TYPE " + mapType(column, sourceType)
                + " USING " + quoteIdentifier(column.getName()) + "::"
                + mapType(column, sourceType);
    }

    @Override
    public List<String> getCreatedTableCommentDdl(TableMeta table, String schema,
                                                  String tableName, DatabaseType sourceType) {
        return standardCommentDdl(table, schema, tableName);
    }

    @Override
    public List<String> getColumnCommentDdl(String schema, String table, ColumnMeta column,
                                            DatabaseType sourceType) {
        return List.of(commentOnColumnSql(schema, table, column.getName(), column.getRemarks()));
    }

    @Override
    public String getAlterTableCommentSql(String schema, String table, String comment) {
        return commentOnTableSql(schema, table, comment);
    }

    @Override
    public List<String> getCreateViewSql(ViewMeta view, String schema, DatabaseType sourceType) {
        // CREATE OR REPLACE VIEW only accepts a query with the same columns in the same order
        // and types. Dropping, renaming or retyping a column is refused ("cannot drop columns
        // from view") and the change then fails on every cycle, never retiring. Drop-then-create
        // can express those changes; the executor tolerates a missing view, so this re-runs.
        String kind = view.isMaterialized() ? "MATERIALIZED VIEW" : "VIEW";
        return List.of(
                "DROP " + kind + " " + qualify(schema, view.getName()),
                "CREATE " + kind + " " + qualify(schema, view.getName()) + " AS "
                        + stripSemicolon(view.getDefinition()));
    }

    @Override
    public String getDropViewSql(String schema, String view) {
        return getDropViewSql(schema, view, false);
    }

    @Override
    public String getDropViewSql(String schema, String view, boolean materialized) {
        return "DROP " + (materialized ? "MATERIALIZED " : "") + "VIEW "
                + qualify(schema, view);
    }

    @Override
    public boolean dropsBeforeViewCreate() {
        // A verbatim override runs outside getCreateViewSql; give it the same preparatory drop.
        return true;
    }

    @Override
    public List<String> getCreateProcedureSql(ProcedureMeta procedure, String schema,
                                              DatabaseType sourceType) {
        String body = procedure.getDefinition();
        if (body == null || body.isBlank()) {
            return List.of();
        }
        String trimmed = body.trim();
        List<String> stmts = new ArrayList<>();
        String upper = trimmed.toUpperCase();
        if (upper.startsWith("CREATE OR REPLACE")) {
            stmts.add(rewriteRoutineHeader(trimmed, schema, procedure));
        } else if (upper.startsWith("CREATE")) {
            stmts.add(rewriteRoutineHeader(
                    trimmed.replaceFirst("(?i)^CREATE\\s+", "CREATE OR REPLACE "),
                    schema, procedure));
        } else {
            // A bare body from prosrc: wrap it in a plpgsql function definition.
            stmts.add(buildWrapper(procedure, schema, trimmed));
        }
        return stmts;
    }

    private String buildWrapper(ProcedureMeta proc, String schema, String body) {
        String params = proc.getParameters().stream()
                .filter(p -> !"RETURN".equalsIgnoreCase(p.getMode()))
                .map(p -> p.getMode() + " " + quoteIdentifierWithCase(p.getName(), false) + " " + p.getTypeName())
                .collect(Collectors.joining(", "));
        boolean isFunction = proc.isFunction();
        StringBuilder sb = new StringBuilder("CREATE OR REPLACE ")
                .append(isFunction ? "FUNCTION " : "PROCEDURE ")
                .append(qualify(schema, proc.getName()))
                .append('(').append(params).append(')');
        if (isFunction) {
            sb.append(" RETURNS ")
                    .append(proc.getReturnType() == null ? "void" : proc.getReturnType());
        }
        // Dollar quoting avoids escaping anything inside the body — provided the tag itself
        // does not occur in the body, which would end the quoting early.
        String tag = uniqueDollarTag(body);
        sb.append(" LANGUAGE plpgsql AS $").append(tag).append("$\n")
                .append(body)
                .append("\n$").append(tag).append('$');
        return sb.toString();
    }

    /** A dollar-quote tag that does not occur in {@code body}; bumped until unique. */
    static String uniqueDollarTag(String body) {
        String tag = "jync";
        for (int n = 2; body.contains("$" + tag + "$"); n++) {
            tag = "jync" + n;
        }
        return tag;
    }

    private String stripSemicolon(String sql) {
        if (sql == null) {
            return null;
        }
        String s = sql.trim();
        return s.endsWith(";") ? s.substring(0, s.length() - 1) : s;
    }

    /**
     * {@code INSERT ... ON CONFLICT DO UPDATE} — idempotent, and the conflict target names
     * the primary key explicitly so the intent is unambiguous.
     */
    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns) {
        return getUpsertSql(schema, table, columns, pkColumns, null);
    }

    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns,
                               java.util.Map<String, Integer> columnJdbcTypes) {
        String insert = "INSERT INTO " + qualify(schema, table)
                + " (" + quotedList(columns) + ") VALUES ("
                + typedPlaceholders(columns, columnJdbcTypes) + ")";
        if (pkColumns == null || pkColumns.isEmpty()) {
            return insert;
        }
        return insert + upsertSuffix(quoteIdentifier(table), columns, pkColumns, columnJdbcTypes,
                false);
    }

    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns,
                               java.util.Map<String, Integer> columnJdbcTypes,
                               boolean guardUnchangedRows) {
        String insert = "INSERT INTO " + qualify(schema, table)
                + " (" + quotedList(columns) + ") VALUES ("
                + typedPlaceholders(columns, columnJdbcTypes) + ")";
        if (pkColumns == null || pkColumns.isEmpty()) {
            return insert;
        }
        return insert + upsertSuffix(quoteIdentifier(table), columns, pkColumns, columnJdbcTypes,
                guardUnchangedRows);
    }

    /**
     * The conflict-handling clause appended after the VALUES list. openGauss overrides
     * this with the MySQL-flavoured {@code ON DUPLICATE KEY UPDATE} (its default
     * compatibility-A parser rejects ON CONFLICT); everything else in the PostgreSQL
     * family uses the standard ON CONFLICT form.
     *
     * @param tableRef how the DO UPDATE clause names the existing row: inside a WHERE the
     *     bare column name is ambiguous (the proposed row is in scope too — docker 实测报
     *     {@code column reference "name" is ambiguous}), so it must be qualified with the
     *     relation's own name
     */
    protected String upsertSuffix(String tableRef, List<String> columns, List<String> pkColumns,
                                  java.util.Map<String, Integer> columnJdbcTypes,
                                  boolean guardUnchangedRows) {
        String conflict = " ON CONFLICT (" + quotedList(pkColumns) + ")";
        List<String> updatable = nonKeyColumns(columns, pkColumns);
        if (updatable.isEmpty()) {
            return conflict + " DO NOTHING";
        }
        String updates = updatable.stream()
                .map(c -> quoteIdentifier(c) + " = EXCLUDED." + quoteIdentifier(c))
                .collect(Collectors.joining(", "));
        String guard = guardUnchangedRows && supportsUpsertGuard()
                ? UpsertChangeGuard.condition(updatable,
                        c -> tableRef + "." + quoteIdentifier(c),
                        c -> "EXCLUDED." + quoteIdentifier(c))
                : null;
        // 值没变就不写：ON CONFLICT DO UPDATE 对无变化的重放同样报 1 影响行，加了 WHERE 之后
        // 报 0，引擎就能像对 MySQL 那样把重放认成「什么都没发生」。
        return conflict + " DO UPDATE SET " + updates
                + (guard == null ? "" : " WHERE " + guard);
    }

    /**
     * Whether this product's {@code ON CONFLICT … DO UPDATE} accepts the trailing
     * "something really differs" {@code WHERE}. PostgreSQL and its PG-9.5+ derivatives do;
     * Vastbase parses the conflict clause but rejects that WHERE, so it overrides this to
     * {@code false} (see {@link VastbaseDialect}).
     */
    public boolean supportsUpsertGuard() {
        return true;
    }

    @Override
    public boolean supportsPartialIndexes(DatabaseType sourceType) {
        // The predicate text is PostgreSQL syntax; only a PostgreSQL-family target can parse
        // it. A cross-family target skips the index instead of rejecting the CREATE.
        return sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.POSTGRES;
    }

    /**
     * Keeps the source's {@code WHERE} clause. Without it a partial unique index becomes a
     * full unique index on the target — the seed of "duplicate key" conflicts for rows the
     * source deliberately allows (soft-deleted rows, conditional uniqueness).
     */
    @Override
    public String getCreateIndexSql(IndexMeta index, String schema, String table) {
        return createIndexSql(index, schema, table, null);
    }

    @Override
    public String getCreateIndexSql(IndexMeta index, String schema, String table,
                                    TableMeta sourceTable, DatabaseType sourceType) {
        return createIndexSql(index, schema, table, sourceTable);
    }

    private String createIndexSql(IndexMeta index, String schema, String table,
                                  TableMeta sourceTable) {
        if (index.isExpression()) {
            // The key is not a plain column list; columns alone cannot rebuild it.
            return null;
        }
        String sql = super.getCreateIndexSql(index, schema, table);
        String predicate = index.getPredicate();
        if (predicate == null || predicate.isBlank()) {
            return sql;
        }
        return sql + " WHERE " + rewritePartialIndexPredicate(predicate, index, sourceTable);
    }

    /**
     * Rewrites column references in a source predicate to the project's target identifier
     * case policy. Only UPPER/LOWER need work: key/index names already go through
     * {@link #quoteIdentifier}, and an unquoted source reference such as {@code deleted}
     * folds to lower case on PostgreSQL while the target column is quoted as
     * {@code "DELETED"}. Only identifiers that are actual source columns are rewritten;
     * keywords, functions, type names and string literals are left untouched.
     */
    private String rewritePartialIndexPredicate(String predicate, IndexMeta index,
                                                TableMeta sourceTable) {
        if (targetIdentifierCase != com.qqmu.jync.model.TargetIdentifierCase.UPPER
                && targetIdentifierCase != com.qqmu.jync.model.TargetIdentifierCase.LOWER) {
            return predicate;
        }
        java.util.Map<String, String> columns = new java.util.HashMap<>();
        if (sourceTable != null && sourceTable.getColumns() != null) {
            for (ColumnMeta column : sourceTable.getColumns()) {
                if (column != null && column.getName() != null) {
                    columns.putIfAbsent(column.getName(), column.getName());
                    columns.putIfAbsent(column.getName().toLowerCase(Locale.ROOT),
                            column.getName());
                }
            }
        }
        if (columns.isEmpty() && index != null) {
            if (index.getColumns() != null) {
                for (String column : index.getColumns()) {
                    if (column != null) {
                        columns.putIfAbsent(column, column);
                        columns.putIfAbsent(column.toLowerCase(Locale.ROOT), column);
                    }
                }
            }
            if (index.getIncludeColumns() != null) {
                for (String column : index.getIncludeColumns()) {
                    if (column != null) {
                        columns.putIfAbsent(column, column);
                        columns.putIfAbsent(column.toLowerCase(Locale.ROOT), column);
                    }
                }
            }
        }
        if (columns.isEmpty()) {
            return predicate;
        }
        StringBuilder out = new StringBuilder(predicate.length() + 16);
        int n = predicate.length();
        int i = 0;
        boolean expectCastType = false;
        boolean inCastType = false;
        while (i < n) {
            char c = predicate.charAt(i);
            if (c == '\'') {
                int end = skipSqlString(predicate, i);
                out.append(predicate, i, end);
                i = end;
                expectCastType = false;
                inCastType = false;
                continue;
            }
            boolean skippingType = expectCastType || inCastType;
            if (c == '"') {
                int end = skipQuotedIdentifier(predicate, i);
                String raw = predicate.substring(i, end);
                if (skippingType) {
                    out.append(raw);
                    expectCastType = false;
                    inCastType = false;
                } else {
                    String decoded = unescapeQuotedIdentifier(raw);
                    String sourceColumn = lookupColumn(columns, decoded);
                    if (sourceColumn != null && !nextNonSpaceIsOpenParen(predicate, end)) {
                        out.append(quoteIdentifier(sourceColumn));
                    } else {
                        out.append(raw);
                    }
                }
                i = end;
                continue;
            }
            if (c == ':' && i + 1 < n && predicate.charAt(i + 1) == ':') {
                out.append("::");
                i += 2;
                expectCastType = true;
                inCastType = false;
                continue;
            }
            if (Character.isLetter(c) || c == '_') {
                int start = i;
                i++;
                while (i < n && (Character.isLetterOrDigit(predicate.charAt(i))
                        || predicate.charAt(i) == '_' || predicate.charAt(i) == '$')) {
                    i++;
                }
                String token = predicate.substring(start, i);
                if (skippingType) {
                    out.append(token);
                    boolean qualifiedNext = i < n && predicate.charAt(i) == '.';
                    expectCastType = false;
                    inCastType = isCastTypeContinuation(token) || qualifiedNext;
                } else {
                    String sourceColumn = lookupColumn(columns, token);
                    if (sourceColumn != null && !nextNonSpaceIsOpenParen(predicate, i)) {
                        out.append(quoteIdentifier(sourceColumn));
                    } else {
                        out.append(token);
                    }
                }
                continue;
            }
            if (c == '.' && skippingType) {
                // Schema-qualified cast type: keep skipping the following identifier.
                out.append(c);
                i++;
                continue;
            }
            if (skippingType && !Character.isWhitespace(c)) {
                expectCastType = false;
                inCastType = false;
            }
            out.append(c);
            i++;
        }
        return out.toString();
    }

    /**
     * Words that may continue a multi-word PostgreSQL type name after whitespace
     * ({@code character varying}, {@code timestamp without time zone}, ...). Keeping the
     * cast skip alive for these words prevents a column named e.g. {@code varying} from
     * being treated as a predicate reference without swallowing the next keyword.
     */
    private static boolean isCastTypeContinuation(String token) {
        String lower = token.toLowerCase(Locale.ROOT);
        return switch (lower) {
            case "character", "char", "double", "timestamp", "time", "bit", "interval",
                 "national", "without", "with" -> true;
            default -> false;
        };
    }

    private static String lookupColumn(java.util.Map<String, String> columns, String name) {
        String exact = columns.get(name);
        if (exact != null) {
            return exact;
        }
        return columns.get(name.toLowerCase(Locale.ROOT));
    }

    private static int skipSqlString(String text, int start) {
        int i = start + 1;
        int n = text.length();
        while (i < n) {
            char c = text.charAt(i);
            if (c == '\'') {
                if (i + 1 < n && text.charAt(i + 1) == '\'') {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            if (c == '\\' && i + 1 < n) {
                i += 2;
                continue;
            }
            i++;
        }
        return n;
    }

    private static int skipQuotedIdentifier(String text, int start) {
        int i = start + 1;
        int n = text.length();
        while (i < n) {
            if (text.charAt(i) == '"') {
                if (i + 1 < n && text.charAt(i + 1) == '"') {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return n;
    }

    private static String unescapeQuotedIdentifier(String raw) {
        if (raw.length() < 2) {
            return raw;
        }
        return raw.substring(1, raw.length() - 1).replace("\"\"", "\"");
    }

    private static boolean nextNonSpaceIsOpenParen(String text, int from) {
        for (int i = from; i < text.length(); i++) {
            char c = text.charAt(i);
            if (!Character.isWhitespace(c)) {
                return c == '(';
            }
        }
        return false;
    }

    @Override
    protected String indexMethodClause(IndexMeta index) {
        String method = index.getAccessMethod();
        if (method == null || method.isBlank() || "btree".equalsIgnoreCase(method.trim())) {
            return "";
        }
        String normalized = method.trim().toLowerCase(Locale.ROOT);
        // Access-method names are not table/column identifiers and must not receive the
        // project's target identifier-case policy (which could turn gin into "GIN").
        return " USING " + (normalized.matches("[a-z0-9_]+") ? normalized
                : "\"" + normalized.replace("\"", "\"\"") + "\"");
    }

    @Override
    protected String indexIncludeClause(IndexMeta index) {
        if (index.getIncludeColumns() == null || index.getIncludeColumns().isEmpty()) {
            return "";
        }
        return " INCLUDE (" + index.getIncludeColumns().stream()
                .map(this::quoteIdentifier).collect(Collectors.joining(", ")) + ")";
    }

    @Override
    protected String indexNullsDistinctClause(IndexMeta index) {
        return index.isNullsNotDistinct() ? " NULLS NOT DISTINCT" : "";
    }

    @Override
    public boolean supportsIndexAccessMethod(String method) {
        return true;
    }

    @Override
    public boolean supportsNullsNotDistinctIndexes() {
        return true;
    }

    @Override
    protected String placeholderFor(Integer jdbcType) {
        if (jdbcType != null) {
            if (jdbcType == java.sql.Types.TIME) {
                return "?::time";
            }
            if (jdbcType == java.sql.Types.TIME_WITH_TIMEZONE) {
                // PostgreSQL retains the timezone offset explicitly for timetz; using plain time
                // would drop the offset and convert to the session time zone, breaking cross-tz sync.
                return "?::timetz";
            }
            if (jdbcType == java.sql.Types.TIMESTAMP) {
                return "?::timestamp";
            }
            if (jdbcType == java.sql.Types.TIMESTAMP_WITH_TIMEZONE) {
                // timestamptz retains the source timestamp as an absolute point in time, converting to
                // the target session zone consistently; this is correct for cross-timezone sync.
                return "?::timestamptz";
            }
        }
        return "?";
    }

    /**
     * PostgreSQL's {@code '-infinity'} cursor travels as text (the row path already writes it
     * that way). Timestamp types carry their cast in the type-only form above, but DATE's
     * placeholder is deliberately bare (MySQL YEAR maps as SMALLINT) and NUMERIC/DECIMAL
     * have none at all — without these casts the bound text would be sent as VARCHAR and
     * the comparison would die with "operator does not exist".
     */
    @Override
    public String comparisonPlaceholder(Integer jdbcType, Object value) {
        if (value instanceof String literal && "-infinity".equalsIgnoreCase(literal.trim())
                && jdbcType != null) {
            if (jdbcType == java.sql.Types.DATE) {
                return "?::date";
            }
            if (jdbcType == java.sql.Types.NUMERIC || jdbcType == java.sql.Types.DECIMAL) {
                return "?::numeric";
            }
        }
        return comparisonPlaceholder(jdbcType);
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
    public String getTruncateSql(String schema, String table) {
        // No CASCADE: truncating one selected table must not silently wipe OTHER tables that
        // reference it (possibly tables this project never selected). A referenced table
        // makes TRUNCATE fail, and DataSyncService falls back to DELETE FROM.
        return "TRUNCATE TABLE " + qualify(schema, table);
    }

    @Override
    public String getTruncateSql(String schema, String table, boolean restartIdentity) {
        return getTruncateSql(schema, table)
                + (restartIdentity ? " RESTART IDENTITY" : "");
    }

    @Override
    public String getDropIndexSql(com.qqmu.jync.dto.meta.IndexMeta index, String schema, String table) {
        return "DROP INDEX " + qualify(schema, indexNameFor(index, table));
    }

    @Override
    public String getDropProcedureSql(String schema, String procedure, boolean isFunction) {
        // PostgreSQL routines are overloadable, so the name alone can be ambiguous;
        // CASCADE-free DROP with IF EXISTS is the safest generic form.
        return "DROP " + (isFunction ? "FUNCTION" : "PROCEDURE") + " IF EXISTS "
                + qualify(schema, procedure);
    }
}
