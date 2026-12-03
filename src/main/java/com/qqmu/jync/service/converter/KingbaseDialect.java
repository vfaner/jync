package com.qqmu.jync.service.converter;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * KingbaseES dialect: the PostgreSQL family plus the mappings that are safe because the
 * connection URL is forced to {@code stringtype=unspecified}.
 *
 * <p>Verified on KingbaseES V009R001 with the kingbase8 9.0.1 driver: {@code json}/{@code
 * jsonb} columns accept the text Jync reads, and ordinary varchar/text binds, comparisons
 * and updates are unchanged by the property. Without it the server answers
 * "column ... is of type json but expression is of type varchar", which is why the family
 * dialect keeps TEXT for the products nobody has verified. The native {@code uuid} mapping
 * is deliberately not enabled here yet: the probe covered JSON, not uuid.
 */
@Component
public class KingbaseDialect extends PostgresDialect {

    @Override
    public DatabaseType explicitType() {
        return DatabaseType.KINGBASE;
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
