package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;


import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Types;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * Whether a source read needs an explicit transaction is a driver fact, not a preference:
 * the PostgreSQL driver buffers a result set client-side unless autocommit is off, so its
 * fetch size only takes effect inside a transaction. openGauss and GaussDB share the
 * protocol and inherit the answer; every other family keeps the connection as it came.
 */
class PostgresDialectTest {

    @Test
    void thePostgresFamilyNeedsAnExplicitSourceTransaction() {
        assertThat(new PostgresDialect().requiresTransactionalSourceForStreaming()).isTrue();
        assertThat(new OpenGaussDialect().requiresTransactionalSourceForStreaming()).isTrue();
        assertThat(new GaussDbDialect().requiresTransactionalSourceForStreaming()).isTrue();
    }

    /**
     * PostgreSQL's CREATE OR REPLACE VIEW only accepts a query producing the same columns in
     * the same order and types; dropping, renaming or retyping a column answers "cannot drop
     * columns from view" and the change fails on every cycle, never retiring. Drop-then-create
     * is the only statement pair that can express those changes.
     */
    @Test
    void aTextColumnReportedAsAutoIncrementStaysVarchar() {
        ColumnMeta code = new ColumnMeta();
        code.setName("code");
        code.setJdbcType(Types.VARCHAR);
        code.setTypeName("varchar");
        code.setSize(36);
        code.setNullable(false);
        code.setAutoIncrement(true);   // PgJDBC's nextval() catalog quirk
        code.setDefaultValue("nextval('code_seq'::regclass)");

        String ddl = new PostgresDialect().columnDefinition(code, DatabaseType.POSTGRESQL);

        assertThat(ddl).contains("VARCHAR").doesNotContain("SERIAL");
        assertThat(ddl).doesNotContain("DEFAULT");
    }

    @Test
    @DisplayName("the cleared driver flag does not let the source sequence default leak through")
    void aTextColumnWithAClearedAutoIncrementFlagDropsTheSequenceDefault() {
        ColumnMeta code = new ColumnMeta();
        code.setName("code");
        code.setJdbcType(Types.VARCHAR);
        code.setTypeName("varchar");
        code.setSize(36);
        code.setNullable(false);
        // What GenericMetadataReader leaves after normalizing PgJDBC's nextval() quirk.
        code.setAutoIncrement(false);
        code.setDefaultValue("nextval('code_seq'::regclass)");

        String ddl = new PostgresDialect().columnDefinition(code, DatabaseType.POSTGRESQL);

        assertThat(ddl).contains("VARCHAR").doesNotContain("SERIAL", "DEFAULT", "nextval");
    }

    @Test
    @DisplayName("an ordinary text default is still copied")
    void anOrdinaryTextDefaultIsKept() {
        ColumnMeta code = new ColumnMeta();
        code.setName("code");
        code.setJdbcType(Types.VARCHAR);
        code.setTypeName("varchar");
        code.setSize(36);
        code.setNullable(false);
        code.setAutoIncrement(false);
        code.setDefaultValue("'unknown'::character varying");

        String ddl = new PostgresDialect().columnDefinition(code, DatabaseType.POSTGRESQL);

        assertThat(ddl).contains("DEFAULT").contains("'unknown'");
    }

    @Test
    @DisplayName("a PostgreSQL view is replaced by drop and create, not OR REPLACE")
    void aViewIsReplacedByDropAndCreate() {
        ViewMeta view = new ViewMeta();
        view.setName("v");
        view.setDefinition("SELECT id FROM t");

        assertThat(new PostgresDialect().getCreateViewSql(view, "s", DatabaseType.MYSQL))
                .containsExactly("DROP VIEW \"s\".\"v\"",
                        "CREATE VIEW \"s\".\"v\" AS SELECT id FROM t");
        assertThat(new PostgresDialect().dropsBeforeViewCreate()).isTrue();
        // openGauss and GaussDB share the limitation through the parent dialect.
        assertThat(new OpenGaussDialect().dropsBeforeViewCreate()).isTrue();
        assertThat(new GaussDbDialect().dropsBeforeViewCreate()).isTrue();
    }

    @Test
    void aPostgresqlDateParameterIsCastOnAssignmentButNotOnAComparison() {
        // A date 'infinity' travels as text; the assignment placeholder casts it back. A
        // comparison must not: the caller passes the SOURCE cursor type, and MySQL YEAR
        // (JDBC DATE) lands in a PostgreSQL SMALLINT column.
        assertThat(new PostgresqlDialect().placeholderFor(java.sql.Types.DATE))
                .isEqualTo("?::date");
        assertThat(new PostgresqlDialect().comparisonPlaceholder(java.sql.Types.DATE))
                .isEqualTo("?");
        assertThat(new PostgresDialect().comparisonPlaceholder(java.sql.Types.DATE))
                .isEqualTo("?");
    }

    @Test
    void otherFamiliesLeaveTheSourceConnectionAlone() {
        assertThat(new MySqlDialect().requiresTransactionalSourceForStreaming()).isFalse();
        assertThat(new OracleDialect().requiresTransactionalSourceForStreaming()).isFalse();
        assertThat(new GenericSqlDialect().requiresTransactionalSourceForStreaming()).isFalse();
    }
}
