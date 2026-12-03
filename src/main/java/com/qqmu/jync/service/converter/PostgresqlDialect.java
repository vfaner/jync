package com.qqmu.jync.service.converter;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * The PostgreSQL product's dialect: the PostgreSQL family plus the mappings that are only
 * safe when the target really is PostgreSQL.
 *
 * <p>{@link PostgresDialect} is the family dialect shared by KingbaseES, HighGo, openGauss,
 * GaussDB and Vastbase; a source {@code uuid} maps to the portable {@code varchar(36)} there.
 * A native {@code uuid} column is only safe on the product whose connection Jync configures
 * with {@code stringtype=unspecified}: Jync reads a uuid as text, and without that property
 * PostgreSQL rejects the parameter ("operator does not exist: uuid <= character varying" for
 * comparisons, "column ... is of type uuid but expression is of type character varying" for
 * inserts). The other products keep the text landing until their own URLs get the same
 * property.
 */
@Component
public class PostgresqlDialect extends PostgresDialect {

    @Override
    public DatabaseType explicitType() {
        return DatabaseType.POSTGRESQL;
    }

    @Override
    protected boolean preservesPgOnlyTypes() {
        return true;
    }

    @Override
    protected boolean supportsMacaddr8() {
        return true;
    }

    @Override
    protected String postgresOtherType(ColumnMeta column) {
        String name = column.getTypeName();
        if (name != null && "uuid".equalsIgnoreCase(name.trim())) {
            return "UUID";
        }
        return super.postgresOtherType(column);
    }

    /**
     * Same-family PostgreSQL targets keep the source's JSON flavour. {@code json} preserves
     * the source text byte-for-byte; {@code jsonb} is the normalized form. Mapping both to
     * {@code TEXT} (the family dialect's portable landing) lost the type and, with it, JSON
     * operators and indexes on the target. The preset's URL carries
     * {@code stringtype=unspecified}, so the text Jync reads binds to either column.
     */
    @Override
    protected String jsonType(String sourceTypeName) {
        return "jsonb".equalsIgnoreCase(sourceTypeName == null ? "" : sourceTypeName.trim())
                ? "JSONB" : "JSON";
    }

    /** A date can be 'infinity'/'-infinity', which travels as text; cast it back. */
    @Override
    protected String placeholderFor(Integer jdbcType) {
        if (jdbcType != null && jdbcType == java.sql.Types.DATE) {
            return "?::date";
        }
        return super.placeholderFor(jdbcType);
    }

    /**
     * A comparison bind must not use the DATE cast. The caller passes the SOURCE cursor's
     * JDBC type: MySQL reports {@code YEAR} as DATE, but Jync creates it on PostgreSQL as
     * SMALLINT, so {@code smallint_col <= ?::date} cannot compile. A plain placeholder lets
     * the target column infer the type; actual DATE comparisons bind a java.sql.Date and
     * need no cast either.
     */
    @Override
    public String comparisonPlaceholder(Integer jdbcType) {
        if (jdbcType != null && jdbcType == java.sql.Types.DATE) {
            return "?";
        }
        return super.comparisonPlaceholder(jdbcType);
    }
}
