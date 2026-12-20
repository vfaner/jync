package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;


import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Types;

import java.util.List;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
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

    @Test
    void aPartialUniqueIndexKeepsItsWhereClause() {
        IndexMeta index = new IndexMeta();
        index.setName("drug_apply_detail_uq_apply_detail$drug_id");
        index.setUnique(true);
        index.setColumns(List.of("apply_id", "drug_id", "lot"));
        index.setPredicate("deleted = false");

        String sql = new KingbaseDialect().getCreateIndexSql(index, "public", "drug_apply_detail");

        assertThat(sql).contains("UNIQUE INDEX")
                .contains("(\"apply_id\", \"drug_id\", \"lot\")")
                .endsWith("WHERE deleted = false");
    }

    @Test
    void aDialectWithoutPartialIndexSupportIsReported() {
        assertThat(new PostgresDialect()
                .supportsPartialIndexes(DatabaseType.POSTGRESQL)).isTrue();
        assertThat(new KingbaseDialect()
                .supportsPartialIndexes(DatabaseType.KINGBASE)).isTrue();
        assertThat(new PostgresDialect()
                .supportsPartialIndexes(DatabaseType.SQLSERVER)).isFalse();
        assertThat(new MySqlDialect()
                .supportsPartialIndexes(DatabaseType.POSTGRESQL)).isFalse();
    }

    @Test
    void partialIndexPredicateColumnsFollowTargetIdentifierCase() {
        IndexMeta index = new IndexMeta();
        index.setName("uq_orders_active");
        index.setUnique(true);
        index.setColumns(List.of("tenant_id"));
        index.setPredicate("((deleted = false) AND (\"Status\" <> 'x'::text))"
                + " AND (lower(tenant_id) = 'a'::text)"
                + " AND ((\"Status\")::character varying IS NOT NULL) AND (deleted::boolean)");
        com.qqmu.jync.dto.meta.TableMeta table = new com.qqmu.jync.dto.meta.TableMeta();
        table.setName("orders");
        for (String name : List.of("Tenant_ID", "deleted", "Status")) {
            com.qqmu.jync.dto.meta.ColumnMeta column = new com.qqmu.jync.dto.meta.ColumnMeta();
            column.setName(name);
            table.getColumns().add(column);
        }
        com.qqmu.jync.model.TargetIdentifierCase mode =
                com.qqmu.jync.model.TargetIdentifierCase.UPPER;
        SqlDialect dialect = new PostgresDialect().withTargetIdentifierCase(mode);

        String sql = dialect.getCreateIndexSql(index, "public", "orders", table,
                com.qqmu.jync.model.DatabaseType.POSTGRESQL);

        assertThat(sql).endsWith("WHERE ((\"DELETED\" = false) AND (\"STATUS\" <>"
                + " 'x'::text)) AND (lower(\"TENANT_ID\") = 'a'::text)"
                + " AND ((\"STATUS\")::character varying IS NOT NULL)"
                + " AND (\"DELETED\"::boolean)");
    }

    @Test
    void anExpressionIndexIsNotRebuiltFromItsColumns() {
        IndexMeta index = new IndexMeta();
        index.setName("uq_lower_email");
        index.setUnique(true);
        index.setColumns(List.of("email"));
        index.setExpression(true);

        assertThat(new KingbaseDialect().getCreateIndexSql(index, "public", "users")).isNull();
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
    void aMaterializedViewIsRecreatedAsAMaterializedView() {
        ViewMeta view = new ViewMeta();
        view.setName("mv");
        view.setDefinition("SELECT id FROM t");
        view.setMaterialized(true);

        assertThat(new PostgresDialect().getCreateViewSql(view, "s", DatabaseType.POSTGRESQL))
                .containsExactly("DROP MATERIALIZED VIEW \"s\".\"mv\"",
                        "CREATE MATERIALIZED VIEW \"s\".\"mv\" AS SELECT id FROM t");
        assertThat(new PostgresDialect().getDropViewSql("s", "mv", true))
                .isEqualTo("DROP MATERIALIZED VIEW \"s\".\"mv\"");
    }

    @Test
    void postgresIndexSqlKeepsAccessMethodIncludeAndNullsSemantics() {
        IndexMeta index = new IndexMeta();
        index.setName("idx_payload");
        index.setUnique(true);
        index.setColumns(List.of("payload"));
        index.setIncludeColumns(List.of("created_at"));
        index.setAccessMethod("gin");
        index.setNullsNotDistinct(true);

        String sql = new PostgresDialect().getCreateIndexSql(index, "public", "events");

        assertThat(sql).contains("USING gin")
                .contains("INCLUDE (\"created_at\")")
                .endsWith("NULLS NOT DISTINCT");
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
    void aSpecialLiteralCursorGetsItsCastBackOnAComparison() {
        // '-infinity' travels as text: the bare DATE placeholder and the cast-less NUMERIC
        // placeholder would send it as VARCHAR ("operator does not exist"), so the
        // value-aware form restores the cast for exactly that literal. Timestamps already
        // carry their cast in the type-only form.
        PostgresqlDialect dialect = new PostgresqlDialect();
        assertThat(dialect.comparisonPlaceholder(java.sql.Types.DATE, "-infinity"))
                .isEqualTo("?::date");
        assertThat(dialect.comparisonPlaceholder(java.sql.Types.DATE, " -Infinity "))
                .isEqualTo("?::date");
        assertThat(dialect.comparisonPlaceholder(java.sql.Types.NUMERIC, "-Infinity"))
                .isEqualTo("?::numeric");
        assertThat(dialect.comparisonPlaceholder(java.sql.Types.TIMESTAMP, "-infinity"))
                .isEqualTo("?::timestamp");
        // Ordinary values keep the bare form; other families stay type-only.
        assertThat(dialect.comparisonPlaceholder(java.sql.Types.DATE,
                        java.sql.Date.valueOf("2026-01-01")))
                .isEqualTo("?");
        assertThat(new MySqlDialect().comparisonPlaceholder(java.sql.Types.DATE, "-infinity"))
                .isEqualTo("?");
    }

    @Test
    void otherFamiliesLeaveTheSourceConnectionAlone() {
        assertThat(new MySqlDialect().requiresTransactionalSourceForStreaming()).isFalse();
        assertThat(new OracleDialect().requiresTransactionalSourceForStreaming()).isFalse();
        assertThat(new GenericSqlDialect().requiresTransactionalSourceForStreaming()).isFalse();
    }
}
