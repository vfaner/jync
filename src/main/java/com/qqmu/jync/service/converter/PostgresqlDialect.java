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
    protected String postgresOtherType(ColumnMeta column) {
        String name = column.getTypeName();
        if (name != null && "uuid".equalsIgnoreCase(name.trim())) {
            return "UUID";
        }
        return super.postgresOtherType(column);
    }
}
