package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;

class TargetIdentifierCaseDialectTest {

    @Test
    void explicitCaseTransformsTablesAndColumnsButNotTheSchema() {
        SqlDialect upper = new PostgresDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.UPPER);
        assertThat(upper.quoteIdentifier("id")).isEqualTo("\"ID\"");
        assertThat(upper.qualify("MySchema", "orders"))
                .isEqualTo("\"MySchema\".\"ORDERS\"");

        SqlDialect lower = new MySqlDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.LOWER);
        assertThat(lower.quoteIdentifier("ID")).isEqualTo("`id`");
        assertThat(lower.qualify("MySchema", "Orders"))
                .isEqualTo("`MySchema`.`orders`");

        SqlDialect oracleLower = new OracleDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.LOWER);
        assertThat(oracleLower.quoteIdentifier("ID")).isEqualTo("\"id\"");

        SqlDialect sqlServer = new SqlServerDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.UPPER);
        assertThat(sqlServer.quoteIdentifier("a]b")).isEqualTo("[A]]B]");
        assertThat(sqlServer.qualify("dbo", "orders")).isEqualTo("[dbo].[ORDERS]");
    }

    @Test
    void generatedDdlUsesConvertedTableAndColumnNamesButNotSchema() {
        com.qqmu.jync.dto.meta.TableMeta table = new com.qqmu.jync.dto.meta.TableMeta();
        table.setName("orders");
        for (String name : List.of("id", "name")) {
            com.qqmu.jync.dto.meta.ColumnMeta col = new com.qqmu.jync.dto.meta.ColumnMeta();
            col.setName(name);
            col.setJdbcType(java.sql.Types.VARCHAR);
            col.setPrimaryKey("id".equals(name));
            table.getColumns().add(col);
        }
        table.setPrimaryKeys(List.of("id"));
        SqlDialect upper = new PostgresDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.UPPER);
        String ddl = upper.getCreateTableSql(table, "MySchema", "orders",
                DatabaseType.MYSQL);
        assertThat(ddl).contains("\"MySchema\".\"ORDERS\"")
                .contains("\"ID\"").contains("\"NAME\"");
    }

    @Test
    void physicalTargetIdentifierAppliesPolicyAndBareNameFolding() {
        assertThat(new OracleDialect().resolveTargetIdentifier("Orders")).isEqualTo("ORDERS");
        assertThat(new OracleDialect().withTargetIdentifierCase(TargetIdentifierCase.LOWER)
                .resolveTargetIdentifier("Orders")).isEqualTo("orders");
        assertThat(new PostgresDialect().resolveTargetIdentifier("Orders")).isEqualTo("Orders");
        assertThat(new PostgresDialect().withTargetIdentifierCase(TargetIdentifierCase.UPPER)
                .resolveTargetIdentifier("Orders")).isEqualTo("ORDERS");
    }

    @Test
    void routineDefinitionsRewriteTheHeaderNameToTheTargetPolicy() {
        com.qqmu.jync.dto.meta.ProcedureMeta pgProc = new com.qqmu.jync.dto.meta.ProcedureMeta();
        pgProc.setName("foo");
        pgProc.setRoutineType("FUNCTION");
        pgProc.setDefinition("CREATE OR REPLACE FUNCTION public.foo(p integer)"
                + " RETURNS void LANGUAGE plpgsql AS $$ BEGIN NULL; END $$");
        String pg = new PostgresDialect().withTargetIdentifierCase(TargetIdentifierCase.UPPER)
                .getCreateProcedureSql(pgProc, "PUBLIC", DatabaseType.POSTGRESQL).get(0);
        assertThat(pg).startsWith("CREATE OR REPLACE FUNCTION \"PUBLIC\".\"FOO\""
                + "(p integer)")
                .doesNotContain("public.foo");

        com.qqmu.jync.dto.meta.ProcedureMeta mssqlProc =
                new com.qqmu.jync.dto.meta.ProcedureMeta();
        mssqlProc.setName("foo");
        mssqlProc.setRoutineType("PROCEDURE");
        mssqlProc.setDefinition("CREATE PROCEDURE [dbo].[foo] @p INT AS SELECT 1");
        var mssql = new SqlServerDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.UPPER)
                .getCreateProcedureSql(mssqlProc, "dbo", DatabaseType.SQLSERVER);
        assertThat(mssql).anySatisfy(stmt -> assertThat(stmt)
                .isEqualTo("CREATE PROCEDURE [dbo].[FOO] @p INT AS SELECT 1"));

        com.qqmu.jync.dto.meta.ProcedureMeta oracleProc =
                new com.qqmu.jync.dto.meta.ProcedureMeta();
        oracleProc.setName("foo");
        oracleProc.setRoutineType("PROCEDURE");
        oracleProc.setDefinition("PROCEDURE foo(p IN NUMBER) IS BEGIN NULL; END;");
        String oracle = new OracleDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.LOWER)
                .getCreateProcedureSql(oracleProc, "APP", DatabaseType.ORACLE).get(0);
        assertThat(oracle).startsWith("CREATE OR REPLACE PROCEDURE \"APP\".\"foo\""
                + "(p IN NUMBER) IS");
    }

    @Test
    void routineParameterNamesKeepTheirSourceSpellingForTheBody() {
        com.qqmu.jync.dto.meta.ProcedureMeta proc = new com.qqmu.jync.dto.meta.ProcedureMeta();
        proc.setName("foo");
        proc.setRoutineType("FUNCTION");
        proc.setReturnType("void");
        com.qqmu.jync.dto.meta.ProcedureMeta.ParamMeta param =
                new com.qqmu.jync.dto.meta.ProcedureMeta.ParamMeta();
        param.setName("p_id");
        param.setMode("IN");
        param.setTypeName("integer");
        proc.setParameters(java.util.List.of(param));
        proc.setDefinition("BEGIN RETURN p_id; END");
        String stmt = new PostgresDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.UPPER)
                .getCreateProcedureSql(proc, "PUBLIC", DatabaseType.POSTGRESQL).get(0);
        assertThat(stmt).contains("\"PUBLIC\".\"FOO\"")
                .contains("\"p_id\" integer")
                .doesNotContain("\"P_ID\"")
                .contains("p_id");
    }

    @Test
    void sqlServerExtendedPropertyCommentsUseTheConvertedObjectNames() {
        com.qqmu.jync.dto.meta.ColumnMeta col = new com.qqmu.jync.dto.meta.ColumnMeta();
        col.setName("id");
        col.setJdbcType(java.sql.Types.VARCHAR);
        col.setRemarks("key");
        SqlDialect mssql = new SqlServerDialect()
                .withTargetIdentifierCase(TargetIdentifierCase.UPPER);
        String ddl = mssql.getColumnCommentDdl("dbo", "orders", col, DatabaseType.MYSQL)
                .get(0);
        assertThat(ddl).contains("o.name = N'ORDERS'")
                .contains("c.name = N'ID'")
                .contains("@level1name=N'ORDERS'")
                .contains("@level2name=N'ID'");
    }

    @Test
    void everyDialectCopiesThePolicyWithoutLosingItsConcreteType() {
        List<SqlDialect> dialects = List.of(
                new GenericSqlDialect(), new Db2Dialect(), new HanaSqlDialect(),
                new PostgresDialect(), new OpenGaussDialect(), new GaussDbDialect(),
                new OscarDialect(), new KingbaseDialect(), new VastbaseDialect(),
                new HighGoDialect(), new PostgresqlDialect(), new MySqlDialect(),
                new OracleDialect(), new OracleDialect().forProduct(DatabaseType.DM),
                new OracleDialect().forProduct(DatabaseType.YASHANDB),
                new SqlServerDialect(), new IotdbDialect(), new TdengineDialect());
        for (SqlDialect dialect : dialects) {
            SqlDialect converted = dialect.withTargetIdentifierCase(TargetIdentifierCase.UPPER);
            assertThat(converted).as(dialect.getClass().getSimpleName())
                    .isInstanceOf(dialect.getClass());
            assertThat(converted.quoteIdentifier("id")).as(dialect.getClass().getSimpleName())
                    .isEqualTo(dialect.withTargetIdentifierCase(TargetIdentifierCase.UPPER)
                            .quoteIdentifier("id"));
        }
    }
}
