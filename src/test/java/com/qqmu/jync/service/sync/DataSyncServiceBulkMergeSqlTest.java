package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.PostgresqlDialect;

/**
 * The opt-in non-empty-target bulk merge is only as safe as its two SQL shapes: the staging
 * table must clone the target's synced columns without keys, and the merge must key on the
 * real primary key while updating every other column from the staging row.
 */
class DataSyncServiceBulkMergeSqlTest {

    private final PostgresqlDialect dialect = new PostgresqlDialect();
    private final MySqlDialect mysql = new MySqlDialect();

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
}
