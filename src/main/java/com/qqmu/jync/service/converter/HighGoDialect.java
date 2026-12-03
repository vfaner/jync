package com.qqmu.jync.service.converter;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * HighGo Database dialect: the PostgreSQL family plus the mappings that are safe because the
 * connection URL is forced to {@code stringtype=unspecified}.
 *
 * <p>Verified on HighGo Database 6.0.1 with the {@code com.highgo:HgdbJdbc 6.2.4} driver:
 * {@code json}/{@code jsonb} DDL and text binds work with the property, while the unfixed
 * path answers "column ... is of type json but expression is of type character varying".
 */
@Component
public class HighGoDialect extends PostgresDialect {

    @Override
    public DatabaseType explicitType() {
        return DatabaseType.HIGHGO;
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
    protected String jsonType(String sourceTypeName) {
        return "jsonb".equalsIgnoreCase(sourceTypeName == null ? "" : sourceTypeName.trim())
                ? "JSONB" : "JSON";
    }

    /** Native uuid is safe: the URL is forced to {@code stringtype=unspecified}. */
    @Override
    protected String postgresOtherType(ColumnMeta column) {
        String name = column.getTypeName();
        if (name != null && "uuid".equalsIgnoreCase(name.trim())) {
            return "UUID";
        }
        return super.postgresOtherType(column);
    }
}
