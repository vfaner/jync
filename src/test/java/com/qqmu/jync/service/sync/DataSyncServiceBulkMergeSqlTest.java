package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.OpenGaussDialect;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.PostgresqlDialect;
import com.qqmu.jync.service.converter.SqlServerDialect;

/**
 * The opt-in non-empty-target bulk merge is only as safe as its two SQL shapes: the staging
 * table must clone the target's synced columns without keys, and the merge must key on the
 * real primary key while updating every other column from the staging row.
 */
class DataSyncServiceBulkMergeSqlTest {

    private final PostgresqlDialect dialect = new PostgresqlDialect();
    private final MySqlDialect mysql = new MySqlDialect();
    private final OracleDialect oracle = new OracleDialect();
    private final SqlServerDialect mssql = new SqlServerDialect();

    @Test
    void stagingTableClonesTheTargetColumnsWithoutData() {
        String sql = DataSyncService.stagingCreateSql(dialect, "public",
                "jync_stage_1_ab_1", "orders", List.of("id", "order_no", "amount"));

        assertThat(sql).isEqualTo("CREATE UNLOGGED TABLE \"public\".\"jync_stage_1_ab_1\" AS"
                + " SELECT \"id\", \"order_no\", \"amount\" FROM \"public\".\"orders\""
                + " WITH NO DATA");
    }

    @Test
    void mergeUpdatesNonKeyColumnsFromTheStagingTable() {
        String sql = DataSyncService.stagingMergeSql(dialect, "public", "orders",
                "jync_stage_1_ab_1", List.of("id", "order_no", "amount"), List.of("id"));

        assertThat(sql).isEqualTo("INSERT INTO \"public\".\"orders\" (\"id\", \"order_no\","
                + " \"amount\") SELECT \"id\", \"order_no\", \"amount\" FROM"
                + " \"public\".\"jync_stage_1_ab_1\" ON CONFLICT (\"id\") DO UPDATE SET"
                + " \"order_no\" = EXCLUDED.\"order_no\","
                + " \"amount\" = EXCLUDED.\"amount\"");
    }

    @Test
    void aKeyOnlyTableMergesWithDoNothing() {
        String sql = DataSyncService.stagingMergeSql(dialect, null, "orders", "stage",
                List.of("id"), List.of("id"));

        assertThat(sql).contains("ON CONFLICT (\"id\") DO NOTHING");
    }

    @Test
    void compositeKeysAreQuotedAndExcludedFromTheUpdateSet() {
        String sql = DataSyncService.stagingMergeSql(dialect, "public", "t", "s",
                List.of("a", "b", "v"), List.of("a", "b"));

        assertThat(sql).contains(
                "ON CONFLICT (\"a\", \"b\") DO UPDATE SET \"v\" = EXCLUDED.\"v\"");
    }

    @Test
    void mysqlStagingClonesColumnsWithoutRows() {
        String sql = DataSyncService.stagingCreateSql(mysql, "jyncdb", "jync_stage_1_ab_1",
                "orders", List.of("id", "order_no", "amount"));

        assertThat(sql).isEqualTo("CREATE TABLE `jyncdb`.`jync_stage_1_ab_1` AS SELECT `id`,"
                + " `order_no`, `amount` FROM `jyncdb`.`orders` WHERE 1=0");
    }

    @Test
    void mysqlMergeUsesOnDuplicateKeyUpdate() {
        String sql = DataSyncService.stagingMergeSql(mysql, "jyncdb", "orders",
                "jync_stage_1_ab_1", List.of("id", "order_no", "amount"), List.of("id"));

        assertThat(sql).isEqualTo("INSERT INTO `jyncdb`.`orders` (`id`, `order_no`, `amount`)"
                + " SELECT `id`, `order_no`, `amount` FROM `jyncdb`.`jync_stage_1_ab_1`"
                + " ON DUPLICATE KEY UPDATE `order_no` = VALUES(`order_no`),"
                + " `amount` = VALUES(`amount`)");
    }

    @Test
    void mysqlKeyOnlyTableUsesANoOpUpdate() {
        String sql = DataSyncService.stagingMergeSql(mysql, null, "orders", "stage",
                List.of("id"), List.of("id"));

        assertThat(sql).contains("ON DUPLICATE KEY UPDATE `id` = `id`");
    }

    @Test
    void oracleStagingClonesColumnsWithoutRows() {
        String sql = DataSyncService.stagingCreateSql(oracle, null, "JY_STG_1_AB_1", "ORDERS",
                List.of("ID", "ORDER_NO", "AMOUNT"));

        assertThat(sql).isEqualTo("CREATE TABLE \"JY_STG_1_AB_1\" AS SELECT \"ID\","
                + " \"ORDER_NO\", \"AMOUNT\" FROM \"ORDERS\" WHERE 1=0");
    }

    @Test
    void oracleMergesWithMatchedUpdateAndNotMatchedInsert() {
        String sql = DataSyncService.stagingMergeSql(oracle, null, "ORDERS", "JY_STG_1_AB_1",
                List.of("ID", "ORDER_NO", "AMOUNT"), List.of("ID"));

        assertThat(sql).isEqualTo("MERGE INTO \"ORDERS\" t USING (SELECT \"ID\","
                + " \"ORDER_NO\", \"AMOUNT\" FROM \"JY_STG_1_AB_1\") s ON"
                + " (t.\"ID\" = s.\"ID\") WHEN MATCHED THEN UPDATE SET"
                + " t.\"ORDER_NO\" = s.\"ORDER_NO\", t.\"AMOUNT\" = s.\"AMOUNT\""
                + " WHEN NOT MATCHED THEN INSERT (\"ID\", \"ORDER_NO\", \"AMOUNT\")"
                + " VALUES (s.\"ID\", s.\"ORDER_NO\", s.\"AMOUNT\")");
    }

    @Test
    void oracleKeyOnlyTableOmitsTheMatchedClause() {
        String sql = DataSyncService.stagingMergeSql(oracle, null, "ORDERS", "STAGE",
                List.of("ID"), List.of("ID"));

        assertThat(sql).doesNotContain("WHEN MATCHED");
        assertThat(sql).contains("WHEN NOT MATCHED THEN INSERT (\"ID\") VALUES (s.\"ID\")");
    }

    @Test
    void openGaussMergesWithMergeIntoAndGuardedUpdate() {
        OpenGaussDialect og = new OpenGaussDialect();
        String sql = DataSyncService.stagingMergeSql(og, "public", "orders", "stage",
                List.of("id", "name"), List.of("id"), true);

        assertThat(sql).startsWith("MERGE INTO \"public\".\"orders\" t USING (SELECT"
                + " \"id\", \"name\" FROM \"public\".\"stage\") s ON (t.\"id\" = s.\"id\")"
                + " WHEN MATCHED THEN UPDATE SET t.\"name\" = s.\"name\" WHERE");
        assertThat(sql).contains("t.\"name\" <> s.\"name\"")
                .contains("WHEN NOT MATCHED THEN INSERT (\"id\", \"name\") VALUES"
                        + " (s.\"id\", s.\"name\")")
                .doesNotContain("ON CONFLICT");
    }

    @Test
    void sqlServerStagingUsesSelectInto() {
        String sql = DataSyncService.stagingCreateSql(mssql, null, "JY_STG_1", "ORDERS",
                List.of("ID", "ORDER_NO", "AMOUNT"));

        assertThat(sql).isEqualTo("SELECT [ID], [ORDER_NO], [AMOUNT] INTO [JY_STG_1]"
                + " FROM [ORDERS] WHERE 1=0");
    }

    @Test
    void sqlServerMergesWithMatchedUpdateAndNotMatchedInsert() {
        String sql = DataSyncService.stagingMergeSql(mssql, null, "ORDERS", "JY_STG_1",
                List.of("ID", "ORDER_NO", "AMOUNT"), List.of("ID"));

        assertThat(sql).isEqualTo("MERGE INTO [ORDERS] AS t USING (SELECT [ID], [ORDER_NO],"
                + " [AMOUNT] FROM [JY_STG_1]) AS s ON (t.[ID] = s.[ID])"
                + " WHEN MATCHED THEN UPDATE SET t.[ORDER_NO] = s.[ORDER_NO],"
                + " t.[AMOUNT] = s.[AMOUNT] WHEN NOT MATCHED THEN INSERT ([ID], [ORDER_NO],"
                + " [AMOUNT]) VALUES (s.[ID], s.[ORDER_NO], s.[AMOUNT]);");
    }

    @Test
    void sqlServerStagingCastsIdentityColumnsAway() {
        String sql = DataSyncService.stagingCreateSql(mssql, "dbo", "STG", "ORDERS",
                List.of("ID", "NAME"), Map.of("ID", "int"));

        assertThat(sql).isEqualTo("SELECT CAST([ID] AS int) AS [ID], [NAME] INTO"
                + " [dbo].[STG] FROM [dbo].[ORDERS] WHERE 1=0");
    }

    @Test
    void sqlServerStagingMatchesIdentityColumnsAfterTargetCaseConversion() {
        com.qqmu.jync.service.converter.SqlDialect upper = new com.qqmu.jync.service.converter
                .SqlServerDialect().withTargetIdentifierCase(
                        com.qqmu.jync.model.TargetIdentifierCase.UPPER);
        String sql = DataSyncService.stagingCreateSql(upper, "dbo", "STG", "orders",
                List.of("id", "name"), Map.of("ID", "int"));

        assertThat(sql).isEqualTo("SELECT CAST([ID] AS int) AS [ID], [NAME] INTO"
                + " [dbo].[STG] FROM [dbo].[ORDERS] WHERE 1=0");
    }

    @Test
    void sqlServerKeyOnlyTableOmitsTheMatchedClause() {
        String sql = DataSyncService.stagingMergeSql(mssql, null, "ORDERS", "STAGE",
                List.of("ID"), List.of("ID"));

        assertThat(sql).doesNotContain("WHEN MATCHED");
        assertThat(sql).contains("WHEN NOT MATCHED THEN INSERT ([ID]) VALUES (s.[ID]);");
    }
}
