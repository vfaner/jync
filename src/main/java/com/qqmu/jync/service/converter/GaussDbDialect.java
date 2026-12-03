package com.qqmu.jync.service.converter;

import java.util.List;
import java.util.stream.Collectors;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * Huawei GaussDB dialect.
 *
 * <p>GaussDB is a separate product from openGauss (different driver and URL), but its SQL
 * is PostgreSQL-derived: it uses the PostgreSQL catalogs, type system and identifier
 * rules, so it belongs to the {@code POSTGRES} dialect family. It deliberately extends
 * {@link PostgresDialect} directly rather than {@link OpenGaussDialect}: the openGauss
 * class also carries decisions made for stock openGauss 5.0 (its A-compatibility upsert
 * form, its guard behaviour), and those must not leak into GaussDB silently as openGauss
 * evolves. Everything GaussDB-specific lives in this class.
 *
 * <p>The driver itself adds another layer of divergence that SQL cannot express — for
 * example {@code blobMode} defaults to {@code on} and binds binary values as Oracle-style
 * {@code blob} although this dialect creates {@code bytea} columns. That is handled where
 * the connection URL is assembled ({@code DataSourceManager}), not here.
 */
@Component
public class GaussDbDialect extends PostgresDialect {

    @Override
    public DatabaseType explicitType() {
        return DatabaseType.GAUSSDB;
    }

    @Override
    protected boolean preservesPgOnlyTypes() {
        return true;
    }

    // GaussDB has no macaddr8 (probe: "type macaddr8 does not exist").
    @Override
    protected boolean supportsMacaddr8() {
        return false;
    }

    /**
     * GaussDB has native {@code json}/{@code jsonb}, and its URL is forced to
     * {@code stringtype=unspecified}. Verified on the ApeCloud GaussDB image with the Huawei
     * {@code gaussdbjdbc 506.0.0.b058-jdk7} driver: DDL, text binds to both types, and the
     * unfixed path failing with "column ... is of type json but expression is of type
     * character varying".
     */
    @Override
    protected String jsonType(String sourceTypeName) {
        return "jsonb".equalsIgnoreCase(sourceTypeName == null ? "" : sourceTypeName.trim())
                ? "JSONB" : "JSON";
    }

    /**
     * A native {@code uuid} is safe here for the same reason as openGauss: the URL is
     * forced to {@code stringtype=unspecified}, so the text Jync reads binds to it. The
     * other PG-family products without that property keep the portable varchar(36).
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
     * GaussDB's driver rejects the generic binary stream for {@code bytea}; a real
     * {@code byte[]} is the portable representation. This is a Huawei-driver quirk, so it
     * lives here (and on openGauss) instead of on the shared {@link PostgresDialect},
     * where it would force every PG-family target to materialize large values.
     */
    @Override
    public boolean bindsBinaryLobAsBytes() {
        return true;
    }

    /**
     * A {@code blob} column is not a {@code bytea} column: the driver declares
     * {@code setBytes} as bytea, and the server then decodes the payload as blob —
     * "incorrect binary data format in bind parameter N". Tables migrated by an external
     * tool keep the Oracle-flavoured {@code blob}/{@code clob} types, so the write plan
     * reads the target catalog and binds those columns through {@code setBlob}.
     */
    @Override
    public boolean bindsACompatibilityBlobColumns() {
        return true;
    }

    /**
     * {@code batchMode} is on by default and its batch packet types every column from the
     * first row's bound value; a carrier type that differs from the column (an
     * {@code Integer} id into a {@code BIGINT} column) is encoded under the wrong type and
     * rejected with "incorrect binary data format in bind parameter N". Binding numbers
     * with the column's type keeps the fast batch path and the wire format consistent.
     */
    @Override
    public boolean bindsNumbersWithTargetType() {
        return true;
    }

    /**
     * A key-only table has no assignable column in {@code ON DUPLICATE KEY UPDATE}
     * (GaussDB rejects key-column assignments), so it takes the update-then-insert
     * emulation, whose exists-probe makes the duplicate a no-op.
     */
    @Override
    public boolean emulatesKeyOnlyUpsert() {
        return true;
    }

    /**
     * GaussDB's MySQL-flavoured upsert has no {@code WHERE} clause on the update side, so
     * there is nowhere to attach "only when the row actually changed".
     */
    @Override
    public boolean supportsUpsertGuard() {
        return false;
    }

    /**
     * Huawei's reference documents the MySQL-flavoured {@code INSERT … ON DUPLICATE KEY
     * UPDATE} for GaussDB, with the caveat that key columns cannot be updated — only
     * non-key columns are assigned, which keeps the statement inside that limit.
     */
    @Override
    protected String upsertSuffix(String tableRef, List<String> columns, List<String> pkColumns,
                                  java.util.Map<String, Integer> columnJdbcTypes,
                                  boolean guardUnchangedRows) {
        // The guard cannot be expressed in this syntax, so a replayed unchanged row still
        // counts as a write on a GaussDB target.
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
