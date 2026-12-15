package com.qqmu.jync.service.ai.support.tools;

import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.converter.VendorTypeMap;

import tools.jackson.databind.JsonNode;

/**
 * Read-only explanation of one column declaration's target DDL type.
 *
 * <p>The support assistant used to answer "will the type or length change?" from prose alone,
 * which drifts as soon as a dialect gains or loses a preservation rule. This tool runs the
 * same {@link SqlDialect#mapType} and bind-type logic the sync itself uses, so the answer
 * names the exact target declaration and whether the source/target families match. It never
 * connects to a database and reads no stored object.
 */
@Component
public class ExplainTypeMappingTool implements ReadOnlyTool {

    private final SqlDialectFactory dialects;

    public ExplainTypeMappingTool(SqlDialectFactory dialects) {
        this.dialects = dialects;
    }

    public String name() {
        return "explain_type_mapping";
    }

    public String description() {
        return "Explain how Jync maps ONE source column declaration to the target DDL type. "
                + "Use it whenever the user asks whether a field type, length, precision or "
                + "native declaration changes between two databases — especially same-family "
                + "sync (MySQL→MySQL, PG→PG, DM→DM ...). Inputs: sourceType/targetType are "
                + "DatabaseType names (MYSQL, POSTGRESQL, ORACLE, DM, YASHANDB, SQLSERVER, "
                + "DB2, ...); typeName is the source column's TYPE_NAME; jdbcType is the "
                + "java.sql.Types code when known; size/scale come from the column metadata; "
                + "declaration carries a MySQL COLUMN_TYPE or similar exact declaration; "
                + "lengthSemantics is CHAR or BYTE when the driver reports it. Returns "
                + "sameFamily, mappedType (the CREATE TABLE declaration), the JDBC bind type "
                + "and whether the source declaration was preserved verbatim. Read-only and "
                + "cheap; no database connection.";
    }

    public Map<String, Object> parameters() {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("sourceType", string(
                "Source DatabaseType name, e.g. MYSQL, POSTGRESQL, ORACLE, DM, YASHANDB, "
                        + "SQLSERVER, DB2."));
        properties.put("targetType", string(
                "Target DatabaseType name, e.g. MYSQL, POSTGRESQL, ORACLE, DM, YASHANDB, "
                        + "SQLSERVER, DB2."));
        properties.put("typeName", string(
                "Source TYPE_NAME exactly as the driver reports it, e.g. VARCHAR, text, "
                        + "bit, TIMESTAMP, DECFLOAT."));
        properties.put("jdbcType", Map.of("type", "integer",
                "description", "java.sql.Types code when known (VARCHAR=12, BIT=-7, "
                        + "TIMESTAMP=93, NUMERIC=2, OTHER=1111)."));
        properties.put("size", Map.of("type", "integer",
                "description", "COLUMN_SIZE from the source metadata."));
        properties.put("scale", Map.of("type", "integer",
                "description", "DECIMAL_DIGITS / fractional-second precision."));
        properties.put("lengthSemantics", Map.of("type", "string",
                "enum", List.of("CHAR", "BYTE"),
                "description", "Length semantics when the driver reports it."));
        properties.put("declaration", Map.of("type", "string",
                "description", "Exact source declaration when known (for example MySQL "
                        + "COLUMN_TYPE such as \"varchar(20)\" or \"timestamp(3)\")."));
        properties.put("serverVersion", Map.of("type", "integer",
                "description", "Target server major version when it changes the DDL."));
        return Map.of("type", "object", "properties", properties,
                "required", List.of("sourceType", "targetType", "typeName"));
    }

    public Set<String> allowedKeys() {
        return Set.of("sourceType", "targetType", "typeName", "jdbcType", "size", "scale",
                "lengthSemantics", "declaration", "serverVersion");
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        DatabaseType source = DatabaseType.fromName(
                SupportArgs.requireText(args, "sourceType", 32));
        DatabaseType target = DatabaseType.fromName(
                SupportArgs.requireText(args, "targetType", 32));
        String typeName = SupportArgs.requireText(args, "typeName", 128);
        Long jdbcType = SupportArgs.optionalLong(args, "jdbcType");
        Long size = SupportArgs.optionalLong(args, "size");
        Long scale = SupportArgs.optionalLong(args, "scale");
        Long serverVersion = SupportArgs.optionalLong(args, "serverVersion");
        String lengthSemantics = SupportArgs.optionalText(args, "lengthSemantics");
        String declaration = SupportArgs.optionalText(args, "declaration");
        if ((jdbcType != null && (jdbcType < Integer.MIN_VALUE || jdbcType > Integer.MAX_VALUE))
                || (size != null && (size < 0 || size > Integer.MAX_VALUE))
                || (scale != null && (scale < 0 || scale > Integer.MAX_VALUE))
                || (serverVersion != null && serverVersion > Integer.MAX_VALUE)) {
            throw new IllegalArgumentException(SupportArgs.BAD_ARGS);
        }

        ColumnMeta column = new ColumnMeta();
        column.setName("column");
        column.setTypeName(typeName);
        column.setJdbcType(jdbcType == null ? Types.OTHER : jdbcType.intValue());
        column.setSize(size == null ? null : size.intValue());
        column.setDecimalDigits(scale == null ? null : scale.intValue());
        column.setLengthSemantics(lengthSemantics);
        column.setTypeDeclaration(declaration);

        SqlDialect dialect = dialects.forType(target,
                serverVersion == null ? null : serverVersion.intValue());
        String mapped;
        int bindType;
        try {
            mapped = dialect.mapType(column, source);
            int effective = VendorTypeMap.effectiveBindType(
                    source, column.getJdbcType(), typeName, column.getSize());
            bindType = dialect.bindJdbcType(column, source, effective);
        } catch (RuntimeException e) {
            return Map.of("error", "error.support.tool.failed");
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("sourceType", source.name());
        out.put("targetType", target.name());
        out.put("sameFamily", source.getFamily() == target.getFamily());
        out.put("jdbcType", column.getJdbcType());
        out.put("size", column.getSize());
        out.put("scale", column.getDecimalDigits());
        out.put("mappedType", mapped);
        out.put("preservedVerbatim", mapped != null
                && mapped.equalsIgnoreCase(declaration == null ? null : declaration.trim()));
        out.put("bindJdbcType", bindType);
        out.put("bindJdbcTypeName", jdbcTypeName(bindType));
        return out;
    }

    private static Map<String, Object> string(String description) {
        return Map.of("type", "string", "description", description);
    }

    /** The common JDBC type names; an unknown code is reported numerically. */
    private static String jdbcTypeName(int type) {
        return switch (type) {
            case Types.VARCHAR -> "VARCHAR";
            case Types.NVARCHAR -> "NVARCHAR";
            case Types.CHAR -> "CHAR";
            case Types.NCHAR -> "NCHAR";
            case Types.LONGVARCHAR -> "LONGVARCHAR";
            case Types.LONGNVARCHAR -> "LONGNVARCHAR";
            case Types.CLOB -> "CLOB";
            case Types.NCLOB -> "NCLOB";
            case Types.BINARY -> "BINARY";
            case Types.VARBINARY -> "VARBINARY";
            case Types.LONGVARBINARY -> "LONGVARBINARY";
            case Types.BLOB -> "BLOB";
            case Types.TINYINT -> "TINYINT";
            case Types.SMALLINT -> "SMALLINT";
            case Types.INTEGER -> "INTEGER";
            case Types.BIGINT -> "BIGINT";
            case Types.NUMERIC -> "NUMERIC";
            case Types.DECIMAL -> "DECIMAL";
            case Types.REAL -> "REAL";
            case Types.FLOAT -> "FLOAT";
            case Types.DOUBLE -> "DOUBLE";
            case Types.BIT -> "BIT";
            case Types.BOOLEAN -> "BOOLEAN";
            case Types.DATE -> "DATE";
            case Types.TIME -> "TIME";
            case Types.TIME_WITH_TIMEZONE -> "TIME_WITH_TIMEZONE";
            case Types.TIMESTAMP -> "TIMESTAMP";
            case Types.TIMESTAMP_WITH_TIMEZONE -> "TIMESTAMP_WITH_TIMEZONE";
            case Types.SQLXML -> "SQLXML";
            case Types.ARRAY -> "ARRAY";
            case Types.OTHER -> "OTHER";
            default -> String.valueOf(type);
        };
    }
}
