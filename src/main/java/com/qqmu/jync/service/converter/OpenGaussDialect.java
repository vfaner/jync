package com.qqmu.jync.service.converter;

import java.util.List;
import java.util.stream.Collectors;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * openGauss dialect.
 *
 * <p>Shares PostgreSQL syntax for identifiers, functions and type mapping, but the upsert
 * diverges: a default openGauss 5.0 instance runs in {@code sql_compatibility='A'}
 * (MySQL-compatible, the factory default of the official image), whose parser rejects
 * {@code INSERT … ON CONFLICT} ("syntax error at or near CONFLICT") while accepting the
 * MySQL-flavoured {@code INSERT … ON DUPLICATE KEY UPDATE}. Verified against a real
 * opengauss/opengauss:5.0.0 container in the v1.7.1 docker test matrix — emitting the
 * PostgreSQL form made every baseline batch fail and parked the project in ERROR.
 * Everything else stays inherited from {@link PostgresDialect}, including the
 * {@code ?::time} placeholder cast TIME binds need.
 */
@Component
public class OpenGaussDialect extends PostgresDialect {

    @Override
    public DatabaseType explicitType() {
        return DatabaseType.OPENGAUSS;
    }

    @Override
    protected boolean preservesPgOnlyTypes() {
        return true;
    }

    // openGauss has no macaddr8 (probe: "type macaddr8 does not exist").
    @Override
    protected boolean supportsMacaddr8() {
        return false;
    }

    /**
     * openGauss's pgjdbc-derived driver rejects the generic binary stream for
     * {@code bytea} ("incorrect binary data format in bind parameter N"); a real
     * {@code byte[]} is the portable representation. Scoped to this dialect so stock
     * PostgreSQL, KingBase, HighGo and the other PG-family targets keep streaming large
     * values instead of materializing them on the heap.
     */
    @Override
    public boolean bindsBinaryLobAsBytes() {
        return true;
    }

    /**
     * A-compatibility {@code blob} columns (what an external migration tool creates for an
     * Oracle/DM source) are a distinct type from {@code bytea}; binding bytes as bytea makes
     * the driver declare the wrong type. Read the target catalog and use the blob path.
     */
    @Override
    public boolean bindsACompatibilityBlobColumns() {
        return true;
    }

    /**
     * A native {@code uuid} column is safe here: the connection URL is forced to
     * {@code stringtype=unspecified} (see {@code DataSourceManager}), so the text Jync reads a
     * uuid as binds to it. Verified on openGauss 5.0.0 with the bundled 6.0.0-og driver:
     * insert, uuid-vs-text comparison and {@code ON DUPLICATE KEY UPDATE} all succeed, and
     * text/varchar2/clob/numeric/date binds are unchanged by the property.
     */
    @Override
    protected String postgresOtherType(ColumnMeta column) {
        String name = column.getTypeName();
        if (name != null && "uuid".equalsIgnoreCase(name.trim())) {
            return "UUID";
        }
        return super.postgresOtherType(column);
    }

    /**
     * openGauss has native {@code json}/{@code jsonb}, and its URL is forced to
     * {@code stringtype=unspecified} (the same property that makes native {@code uuid}
     * bindable), so the text Jync reads binds to either column. The other PG-family
     * products keep the family's portable TEXT landing until their drivers are verified
     * with that property too.
     */
    @Override
    protected String jsonType(String sourceTypeName) {
        return "jsonb".equalsIgnoreCase(sourceTypeName == null ? "" : sourceTypeName.trim())
                ? "JSONB" : "JSON";
    }

    @Override
    public boolean emulatesKeyOnlyUpsert() {
        return true;
    }

    @Override
    public boolean supportsUpsertGuard() {
        return false;
    }

    @Override
    protected String upsertSuffix(String tableRef, List<String> columns, List<String> pkColumns,
                                  java.util.Map<String, Integer> columnJdbcTypes,
                                  boolean guardUnchangedRows) {
        // 这里故意不接 {@code guardUnchangedRows}：ON DUPLICATE KEY UPDATE 是 MySQL 语法，
        // 没有挂条件的位置，加不了「值没变就不写」。openGauss 目标因此仍会把重放的行算成改动。
        List<String> updatable = nonKeyColumns(columns, pkColumns);
        if (updatable.isEmpty()) {
            // Key-only table: a self-assignment keeps the statement an idempotent insert.
            String anyCol = quoteIdentifier(columns.get(0));
            return " ON DUPLICATE KEY UPDATE " + anyCol + " = " + anyCol;
        }
        String updates = updatable.stream()
                .map(c -> quoteIdentifier(c) + " = VALUES(" + quoteIdentifier(c) + ")")
                .collect(Collectors.joining(", "));
        return " ON DUPLICATE KEY UPDATE " + updates;
    }
}
