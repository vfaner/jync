package com.qqmu.jync.service.converter;

import java.util.ArrayList;
import java.util.List;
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

/** SQL Server dialect. */
@Component
public class SqlServerDialect extends AbstractSqlDialect {

    @Override
    public DatabaseType.DialectFamily family() {
        return DatabaseType.DialectFamily.SQLSERVER;
    }

    /** mssql-jdbc closes the previous column's stream when the next one is requested. */
    @Override
    public boolean streamsValidAcrossColumns() {
        return false;
    }

    @Override
    public boolean supportsPartialIndexes(DatabaseType sourceType) {
        // SQL Server filtered indexes use its own predicate syntax; only the same family can
        // consume the source filter_definition verbatim.
        return sourceType != null
                && sourceType.getFamily() == DatabaseType.DialectFamily.SQLSERVER;
    }

    @Override
    public String getCreateIndexSql(IndexMeta index, String schema, String table) {
        if (index.isExpression()) {
            return null;
        }
        String sql = super.getCreateIndexSql(index, schema, table);
        String predicate = index.getPredicate();
        return predicate == null || predicate.isBlank() ? sql : sql + " WHERE " + predicate;
    }

    @Override
    public String mapType(ColumnMeta column, DatabaseType sourceType) {
        // A SQL Server target keeps its native UUID type: an NVARCHAR(36) source value
        // converts implicitly, and the column keeps its index/storage semantics. Other
        // targets have no equivalent and get NVARCHAR(36) through the canonical mapping.
        if (column.getTypeName() != null) {
            String type = column.getTypeName().trim();
            if ("UNIQUEIDENTIFIER".equalsIgnoreCase(type)) {
                return "UNIQUEIDENTIFIER";
            }
            // SQL Server-to-SQL Server keeps its own dictionary entries too: MONEY is not
            // DECIMAL, DATETIME is not DATETIME2, VARCHAR is not NVARCHAR and BINARY is not
            // VARBINARY. The value readers already hand over BigDecimal/Timestamp/String/
            // byte[], all of which the same-family target binds unchanged.
            if (sourceType != null
                    && sourceType.getFamily() == DatabaseType.DialectFamily.SQLSERVER) {
                String preserved = preservedSqlServerType(column);
                if (preserved != null) {
                    return preserved;
                }
            }
        }
        return super.mapType(column, sourceType);
    }

    private static String preservedSqlServerType(ColumnMeta column) {
        String type = column.getTypeName().trim().toUpperCase(java.util.Locale.ROOT);
        switch (type) {
            case "MONEY":
            case "SMALLMONEY":
            case "DATETIME":
            case "SMALLDATETIME":
            case "TEXT":
            case "NTEXT":
            case "IMAGE":
                return type;
            case "DATETIME2":
            case "DATETIMEOFFSET":
            case "TIME":
                return type + fractionalSeconds(column);
            case "VARCHAR":
            case "NVARCHAR":
            case "VARBINARY":
                return type + varyingLength(column, type.equals("NVARCHAR") ? 4000 : 8000);
            case "CHAR":
            case "NCHAR":
            case "BINARY":
                return fixedLength(column, type.equals("NCHAR") ? 4000 : 8000, type);
            default:
                // XML, SQL_VARIANT, GEOGRAPHY/GEOMETRY and ROWVERSION keep their portable
                // landing: the first three carry driver-private values, and a preserved
                // ROWVERSION column would reject the explicit value the sync must write.
                return null;
        }
    }

    /** The fractional-seconds precision (0–7); empty means the default (7). */
    private static String fractionalSeconds(ColumnMeta column) {
        Integer scale = column.getDecimalDigits();
        if (scale == null || scale < 0 || scale > 7) {
            return "";
        }
        return "(" + scale + ")";
    }

    private static String varyingLength(ColumnMeta column, int max) {
        int size = column.getSize() == null ? 0 : column.getSize();
        return size <= 0 || size > max ? "(MAX)" : "(" + size + ")";
    }

    private static String fixedLength(ColumnMeta column, int max, String name) {
        int size = column.getSize() == null ? 0 : column.getSize();
        return size <= 0 || size > max ? null : name + "(" + size + ")";
    }

    @Override
    public int maxIdentifierBytes() {
        return 128;
    }

    /** SQL Server documents 128 <em>characters</em>, not bytes. */
    @Override
    public boolean identifierLimitInBytes() {
        return false;
    }

    @Override
    protected char quoteChar() {
        // Bracket quoting; handled specially since the delimiters differ.
        return '[';
    }

    @Override
    protected String quoteIdentifierWithCase(String name, boolean applyCasePolicy) {
        if (name == null) {
            return null;
        }
        // Already bracket-wrapped: keep the exact form instead of re-wrapping. Only when its
        // interior cannot close the bracket itself — see AbstractSqlDialect#isSafelyWrapped.
        if (isSafelyWrapped(name, '[', ']')) {
            return name;
        }
        String base = applyCasePolicy ? targetIdentifierCase.apply(name) : name;
        // Inside brackets only ] needs escaping (doubled); [ is literal there. Stripping
        // brackets instead would silently rename an identifier that contains one.
        return "[" + base.replace("]", "]]") + "]";
    }

    @Override
    protected String booleanType() {
        return "BIT";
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
    protected String floatType() {
        return "REAL";
    }

    @Override
    protected String doubleType() {
        return "FLOAT";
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
        // DATETIME2 has wider range and better precision than DATETIME.
        return "DATETIME2";
    }

    @Override
    protected String timestampTzType() {
        return "DATETIMEOFFSET";
    }

    @Override
    protected String blobType() {
        return "VARBINARY(MAX)";
    }

    @Override
    protected String clobType() {
        return "NVARCHAR(MAX)";
    }

    @Override
    protected String charType(int size) {
        // NCHAR stops at 4000; a wider source keeps its width as NVARCHAR(MAX) rather than
        // being clamped to a column that rejects longer values.
        if (size > 4000) {
            return varcharType(size);
        }
        return "NCHAR(" + Math.max(size, 1) + ")";
    }

    @Override
    protected long maxPrimaryKeyBytes() {
        // A PRIMARY KEY without NONCLUSTERED is clustered by default: 900 bytes per key.
        return 900L;
    }

    @Override
    protected long maxUniqueKeyBytes() {
        // Nonclustered unique indexes support 1700 bytes on SQL Server 2016+.
        return 1700L;
    }

    @Override
    protected int keyTextBytesPerChar(ColumnMeta col, DatabaseType sourceType,
                                      String effectiveType) {
        String upper = effectiveType == null ? ""
                : effectiveType.trim().toUpperCase(java.util.Locale.ROOT);
        return upper.startsWith("NVARCHAR") || upper.startsWith("NCHAR") ? 2 : 1;
    }

    @Override
    protected String narrowedKeyTextType(ColumnMeta col, DatabaseType sourceType,
                                         String effectiveType, int chars) {
        String upper = effectiveType == null ? ""
                : effectiveType.trim().toUpperCase(java.util.Locale.ROOT);
        int n = Math.max(1, chars);
        if (upper.startsWith("VARCHAR")) {
            return n <= 8000 ? "VARCHAR(" + n + ")" : "VARCHAR(MAX)";
        }
        if (upper.startsWith("CHAR")) {
            return n <= 8000 ? "CHAR(" + n + ")" : "NVARCHAR(MAX)";
        }
        return super.narrowedKeyTextType(col, sourceType, effectiveType, chars);
    }

    @Override
    protected String varcharType(int size) {
        if (size <= 0 || size > 4000) {
            return "NVARCHAR(MAX)";
        }
        return "NVARCHAR(" + size + ")";
    }

    @Override
    protected String binaryType(int size) {
        if (size <= 0 || size > 8000) {
            return "VARBINARY(MAX)";
        }
        return "VARBINARY(" + size + ")";
    }

    @Override
    protected int maxIdentifierLength() {
        return 128;
    }

    @Override
    protected boolean indexNamesAreGlobal() {
        return false;
    }

    @Override
    protected String autoIncrementClause() {
        return "IDENTITY(1,1)";
    }

    @Override
    public String getSetIdentityInsertSql(String schema, String table, boolean on) {
        return "SET IDENTITY_INSERT " + qualify(schema, table) + (on ? " ON" : " OFF");
    }

    @Override
    protected String currentTimestampFunction() {
        return "GETDATE()";
    }

    /**
     * T5: GETDATE() returns a datetime rounded to 1/300 second. On a DATETIME2 column that
     * silently loses the precision the column was chosen for, so the default must use
     * SYSDATETIME() (and SYSDATETIMEOFFSET() for the offset type), which carry full
     * fractional-second precision.
     */
    @Override
    protected String adjustDefaultForType(String renderedDefault, String targetType) {
        if (renderedDefault == null) {
            return null;
        }
        // Only a rendered "current time" function is rewritten. A literal default — a declared
        // timestamp constant, NULL, a number — keeps its value: replacing it with SYSDATETIME()
        // would silently turn every value the source never supplied into "now".
        if (!isCurrentTimestampDefault(
                renderedDefault.trim().toUpperCase(java.util.Locale.ROOT))) {
            return renderedDefault;
        }
        String type = targetType.trim().toUpperCase(java.util.Locale.ROOT);
        if (type.startsWith("DATETIMEOFFSET")) {
            return "SYSDATETIMEOFFSET()";
        }
        if (type.startsWith("DATETIME2")) {
            return "SYSDATETIME()";
        }
        return renderedDefault;
    }

    @Override
    public List<String> getCreatedTableCommentDdl(TableMeta table, String schema,
                                                  String tableName, DatabaseType sourceType) {
        List<String> ddl = new ArrayList<>();
        if (table.getRemarks() != null && !table.getRemarks().isBlank()) {
            ddl.add(extendedPropertySql(schema, tableName, null, table.getRemarks()));
        }
        for (ColumnMeta column : table.getColumns()) {
            if (column.getRemarks() != null && !column.getRemarks().isBlank()) {
                ddl.add(extendedPropertySql(schema, tableName, column.getName(),
                        column.getRemarks()));
            }
        }
        return ddl;
    }

    @Override
    public List<String> getColumnCommentDdl(String schema, String table, ColumnMeta column,
                                            DatabaseType sourceType) {
        // A blank source comment must remove an old extended property, not leave it behind.
        return List.of(extendedPropertySql(schema, table, column.getName(), column.getRemarks()));
    }

    @Override
    public String getAlterTableCommentSql(String schema, String table, String comment) {
        return extendedPropertySql(schema, table, null, comment);
    }

    /**
     * SQL Server comments are the {@code MS_Description} extended property. An ADD fails when
     * the property already exists and an UPDATE fails when it does not, so the generated
     * statement branches in T-SQL; a blank value drops the property to mirror a removed
     * source comment.
     */
    private String extendedPropertySql(String schema, String table, String column,
                                       String comment) {
        String schemaName = schema == null || schema.isBlank() ? "dbo" : schema;
        String schemaLiteral = sqlServerLiteral(schemaName);
        // sys.objects/sys.columns compare the physical object names; apply the target case
        // policy so comments land on the table/column the sync actually created.
        String tableLiteral = sqlServerLiteral(resolveTargetIdentifier(table));
        boolean columnLevel = column != null && !column.isBlank();
        String columnLiteral = columnLevel
                ? sqlServerLiteral(resolveTargetIdentifier(column)) : null;

        StringBuilder exists = new StringBuilder(
                "SELECT 1 FROM sys.extended_properties ep "
                        + "JOIN sys.objects o ON o.object_id = ep.major_id "
                        + "JOIN sys.schemas s ON s.schema_id = o.schema_id ");
        if (columnLevel) {
            exists.append("JOIN sys.columns c ON c.object_id = o.object_id "
                    + "AND c.column_id = ep.minor_id ");
        }
        exists.append("WHERE ep.class = 1 AND ep.name = N'MS_Description' "
                + "AND s.name = ").append(schemaLiteral)
                .append(" AND o.name = ").append(tableLiteral);
        if (columnLevel) {
            exists.append(" AND c.name = ").append(columnLiteral);
        } else {
            exists.append(" AND ep.minor_id = 0");
        }

        String levelArgs = "@level0type=N'SCHEMA', @level0name=" + schemaLiteral + ", "
                + "@level1type=N'TABLE', @level1name=" + tableLiteral
                + (columnLevel
                        ? ", @level2type=N'COLUMN', @level2name=" + columnLiteral
                        : "");
        String nameAndLevels = "@name=N'MS_Description', " + levelArgs;
        if (comment == null || comment.isBlank()) {
            return "IF EXISTS (" + exists + ") "
                    + "EXEC sys.sp_dropextendedproperty " + nameAndLevels;
        }
        String addOrUpdate = "@name=N'MS_Description', @value=" + sqlServerLiteral(comment)
                + ", " + levelArgs;
        return "IF EXISTS (" + exists + ") "
                + "EXEC sys.sp_updateextendedproperty " + addOrUpdate + " "
                + "ELSE EXEC sys.sp_addextendedproperty " + addOrUpdate;
    }

    private static String sqlServerLiteral(String value) {
        return "N'" + (value == null ? "" : value.replace("'", "''")) + "'";
    }

    @Override
    public String getModifyColumnSql(String schema, String table, ColumnMeta column,
                                     DatabaseType sourceType) {
        return "ALTER TABLE " + qualify(schema, table) + " ALTER COLUMN "
                + quoteIdentifier(column.getName()) + " " + mapType(column, sourceType)
                + (column.isNullable() ? " NULL" : " NOT NULL");
    }

    @Override
    public String getAddColumnSql(String schema, String table, ColumnMeta column,
                                  DatabaseType sourceType) {
        // T-SQL uses ADD without the COLUMN keyword.
        return "ALTER TABLE " + qualify(schema, table) + " ADD "
                + columnDefinition(column, sourceType);
    }

    @Override
    public List<String> getCreateViewSql(ViewMeta view, String schema, DatabaseType sourceType) {
        List<String> stmts = new ArrayList<>();
        String def = view.getDefinition();
        String drop = dropIfPresent(qualify(schema, view.getName()), "V", "VIEW");
        if (def != null && def.trim().toUpperCase().startsWith("CREATE")) {
            // sys.sql_modules returns the whole CREATE VIEW; rewrite it to ALTER-safe form.
            stmts.add(drop);
            stmts.add(def.trim());
        } else {
            stmts.add(drop);
            stmts.add("CREATE VIEW " + qualify(schema, view.getName()) + " AS " + def);
        }
        return stmts;
    }

    @Override
    public boolean dropsBeforeViewCreate() {
        return true;
    }

    @Override
    public List<String> getCreateProcedureSql(ProcedureMeta procedure, String schema,
                                              DatabaseType sourceType) {
        String body = procedure.getDefinition();
        if (body == null || body.isBlank()) {
            return List.of();
        }
        boolean isFunction = procedure.isFunction();
        List<String> stmts = new ArrayList<>();
        // No type code: a routine may be a procedure, a scalar function or either table-valued
        // kind, and OBJECT_ID without one matches any object of that name.
        stmts.add(dropIfPresent(qualify(schema, procedure.getName()), null,
                isFunction ? "FUNCTION" : "PROCEDURE"));
        String trimmed = body.trim();
        if (trimmed.toUpperCase().startsWith("CREATE")) {
            stmts.add(rewriteRoutineHeader(trimmed, schema, procedure));
        } else {
            String params = procedure.getParameters().stream()
                    .filter(p -> !"RETURN".equalsIgnoreCase(p.getMode()))
                    .map(p -> "@" + stripAt(p.getName()) + " " + p.getTypeName()
                            + ("OUT".equalsIgnoreCase(p.getMode()) || "INOUT".equalsIgnoreCase(p.getMode()) ? " OUTPUT" : ""))
                    .collect(Collectors.joining(", "));
            stmts.add("CREATE " + (isFunction ? "FUNCTION " : "PROCEDURE ")
                    + qualify(schema, procedure.getName()) + " (" + params + ")\nAS\n" + trimmed);
        }
        return stmts;
    }

    @Override
    public boolean dropsBeforeRoutineCreate() {
        return true;
    }

    /**
     * A drop that only runs when the object exists, in syntax every release accepts.
     *
     * <p>{@code DROP ... IF EXISTS} is SQL Server 2016+; on 2012/2014 the batch fails to
     * parse and the CREATE behind it never runs, so views and routines could not sync there.
     * {@code OBJECT_ID} takes a delimited name as a string literal (a quote is doubled) and
     * the {@code IF} guard is part of the same batch, so no version detection is needed.
     *
     * @param objectType OBJECT_ID's type code, or null to match any object type
     */
    private static String dropIfPresent(String qualified, String objectType, String kind) {
        String literal = qualified.replace("'", "''");
        String objectId = objectType == null
                ? "OBJECT_ID(N'" + literal + "')"
                : "OBJECT_ID(N'" + literal + "', N'" + objectType + "')";
        return "IF " + objectId + " IS NOT NULL DROP " + kind + " " + qualified;
    }

    private String stripAt(String name) {
        return name == null ? "p" : (name.startsWith("@") ? name.substring(1) : name);
    }

    /**
     * {@code MERGE} is the only single-statement upsert in T-SQL. The trailing semicolon is
     * mandatory. Values are bound once, in the VALUES row constructor.
     */
    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns) {
        return getUpsertSql(schema, table, columns, pkColumns, null, false);
    }

    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns, java.util.Map<String, Integer> types) {
        return getUpsertSql(schema, table, columns, pkColumns, types, false);
    }

    @Override
    public String getUpsertSql(String schema, String table, List<String> columns,
                               List<String> pkColumns, java.util.Map<String, Integer> types,
                               boolean guardUnchangedRows) {
        if (pkColumns == null || pkColumns.isEmpty()) {
            return "INSERT INTO " + qualify(schema, table) + " (" + quotedList(columns)
                    + ") VALUES (" + placeholders(columns.size()) + ")";
        }
        String onClause = pkColumns.stream()
                .map(c -> "t." + quoteIdentifier(c) + " = s." + quoteIdentifier(c))
                .collect(Collectors.joining(" AND "));
        List<String> updatable = nonKeyColumns(columns, pkColumns);

        StringBuilder sb = new StringBuilder();
        sb.append("MERGE ").append(qualify(schema, table)).append(" WITH (HOLDLOCK) AS t ")
                .append("USING (VALUES (").append(placeholders(columns.size())).append(")) AS s (")
                .append(quotedList(columns)).append(") ON ").append(onClause);
        if (!updatable.isEmpty()) {
            String updates = updatable.stream()
                    .map(c -> "t." + quoteIdentifier(c) + " = s." + quoteIdentifier(c))
                    .collect(Collectors.joining(", "));
            // SQL Server 的 MERGE 不接受在 UPDATE 子句后面挂 WHERE，条件只能放在 WHEN MATCHED
            // 上；条件不成立时这条分支不触发，整条语句的影响行数就是 0。
            String guard = guardUnchangedRows
                    ? UpsertChangeGuard.condition(updatable,
                            c -> "t." + quoteIdentifier(c), c -> "s." + quoteIdentifier(c))
                    : null;
            sb.append(" WHEN MATCHED");
            if (guard != null) {
                sb.append(" AND ").append(guard);
            }
            sb.append(" THEN UPDATE SET ").append(updates);
        }
        String insertVals = columns.stream()
                .map(c -> "s." + quoteIdentifier(c))
                .collect(Collectors.joining(", "));
        sb.append(" WHEN NOT MATCHED THEN INSERT (").append(quotedList(columns))
                .append(") VALUES (").append(insertVals).append(");");
        return sb.toString();
    }

    /** Leading {@code SELECT [DISTINCT]}, where a TOP clause must be inserted. */
    private static final Pattern SELECT_HEAD =
            Pattern.compile("^(\\s*SELECT\\s+(?:DISTINCT\\s+)?)", Pattern.CASE_INSENSITIVE);

    @Override
    public String getPaginationSql(String baseSql, long offset, int limit) {
        if (offset == 0) {
            // OFFSET/FETCH arrived in SQL Server 2012; on 2008/R2 it is a syntax error that
            // takes every chunked full load down. TOP is the 2005+ equivalent of the only
            // shape actually requested — offset 0, take the first page — and is
            // semantically identical under the caller's ORDER BY.
            Matcher head = SELECT_HEAD.matcher(baseSql);
            if (head.find()) {
                return baseSql.substring(0, head.end()) + "TOP (" + limit + ") "
                        + baseSql.substring(head.end());
            }
            // No recognisable SELECT head: leave the statement alone rather than guess.
            return baseSql;
        }
        // OFFSET/FETCH requires an ORDER BY; the caller supplies one.
        return baseSql + " OFFSET " + offset + " ROWS FETCH NEXT " + limit + " ROWS ONLY";
    }

    @Override
    public boolean supportsOffsetPaging() {
        // OFFSET/FETCH arrived in 2012 and the dialect cannot tell the server version here.
        return false;
    }

    @Override
    public String emptyTargetProbeSql(String schema, String table) {
        // TOP exists since 2005; LIMIT does not exist at all.
        return "SELECT TOP 1 1 FROM " + qualify(schema, table);
    }

    @Override
    public String getDisableConstraintsSql() {
        // No database-wide form; callers must use the table-scoped variant.
        return null;
    }

    @Override
    public String getEnableConstraintsSql() {
        return null;
    }

    @Override
    public boolean supportsConstraintToggle() {
        // No unscoped form, but the per-table variant above is a real toggle.
        return true;
    }

    @Override
    public String getDisableConstraintsSql(String schema, List<String> tables) {
        // Per-table DDL, never sp_MSforeachtable: that undocumented proc walked EVERY table
        // in the database, disabling constraints on tables belonging to other applications
        // sharing the target, and the change persists beyond our connection.
        return perTableConstraintSql(schema, tables, "NOCHECK CONSTRAINT ALL");
    }

    @Override
    public String getEnableConstraintsSql(String schema, List<String> tables) {
        // WITH CHECK makes re-enable validate the existing data, so a failed re-enable is a
        // real signal the engine handles by not recycling the connection.
        return perTableConstraintSql(schema, tables, "WITH CHECK CHECK CONSTRAINT ALL");
    }

    private String perTableConstraintSql(String schema, List<String> tables, String action) {
        if (tables == null || tables.isEmpty()) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        for (String table : tables) {
            if (sb.length() > 0) {
                sb.append(';');
            }
            sb.append("ALTER TABLE ").append(qualify(schema, table)).append(' ').append(action);
        }
        return sb.toString();
    }

    /**
     * One ALTER per table: the driver abandons the rest of a batch on the first failure, and
     * this toggle is persistent table metadata — a table left un-re-enabled stays unenforced
     * after the connection is gone.
     */
    @Override
    public List<String> getConstraintToggleStatements(String schema, List<String> tables,
                                                      boolean disable) {
        if (tables == null || tables.isEmpty()) {
            return List.of();
        }
        String action = disable ? "NOCHECK CONSTRAINT ALL" : "WITH CHECK CHECK CONSTRAINT ALL";
        List<String> statements = new ArrayList<>(tables.size());
        for (String table : tables) {
            statements.add("ALTER TABLE " + qualify(schema, table) + ' ' + action);
        }
        return statements;
    }

    @Override
    public String getDropIndexSql(com.qqmu.jync.dto.meta.IndexMeta index, String schema, String table) {
        return "DROP INDEX " + quoteIdentifier(indexNameFor(index, table))
                + " ON " + qualify(schema, table);
    }
}
