package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.springframework.context.support.ResourceBundleMessageSource;

import com.qqmu.jync.service.cdc.CdcFailureClassifier;

/**
 * The change log's 详情 column follows the UI language.
 *
 * <p>{@code change_log.details} holds the English sentence the writer built at the time of the
 * event, so the column stayed English while every other column switched. The localizer maps the
 * known shapes back onto keys at render time: stored rows need no migration, historical entries
 * translate too, and a language switch applies to the whole page.
 *
 * <p>Anything it does not recognize is returned unchanged — a driver's message must reach the
 * operator exactly as the database said it, not be silently swallowed or half-translated.
 */
class ChangeLogDetailsLocalizerTest {

    private static final Locale ZH = Locale.SIMPLIFIED_CHINESE;

    private final ChangeLogDetailsLocalizer localizer = new ChangeLogDetailsLocalizer(messages());

    private static ResourceBundleMessageSource messages() {
        ResourceBundleMessageSource source = new ResourceBundleMessageSource();
        source.setBasenames("i18n/messages");
        source.setDefaultEncoding("UTF-8");
        // Mirrors spring.messages.fallback-to-system-locale=false: without it a JVM whose
        // default locale is zh_CN answers Locale.ENGLISH from the Chinese bundle, and the
        // English assertion would pass only on machines with an English default.
        source.setFallbackToSystemLocale(false);
        return source;
    }

    @Test
    void cdcLifecycleEntriesAreTranslated() {
        assertThat(localizer.localize("CDC consumer started", ZH)).isEqualTo("CDC 消费者已启动");
        assertThat(localizer.localize("LogMiner consumer started", ZH))
                .isEqualTo("LogMiner 消费者已启动");
        assertThat(localizer.localize("PG consumer stopped", ZH)).isEqualTo("PG 消费者已停止");
        assertThat(localizer.localize("SQLServer CDC stopped: lease lost", ZH))
                .isEqualTo("SQLServer 消费者已停止（租约丢失）");
        assertThat(localizer.localize("YStream consumer stopped: lease lost", ZH))
                .isEqualTo("YStream 消费者已停止（租约丢失）");
        assertThat(localizer.localize("PG consumer failed: connection reset", ZH))
                .isEqualTo("PG 消费者失败：connection reset");
        assertThat(localizer.localize(
                        "CDC consumer failed to start: the source has no replication slot", ZH))
                .isEqualTo("CDC 消费者启动失败：the source has no replication slot");
        assertThat(localizer.localize("baseline rebuilt", ZH)).isEqualTo("基线已重建");
        assertThat(localizer.localize("baseline reset (task disabled)", ZH))
                .isEqualTo("基线已重置（任务已停用）");
    }

    /**
     * A driver message wraps: the failure detail is the root cause's message, which JDBC often
     * returns across several lines. The pattern matched a single line only, so a wrapped failure
     * fell through as raw English on a Chinese page.
     */
    @Test
    void aMultiLineDriverMessageIsStillTranslated() {
        String detail = "FATAL: terminating connection due to administrator command\n"
                + "\tat org.postgresql.core.v3.QueryExecutorImpl.execute";

        assertThat(localizer.localize("PG consumer failed: " + detail, ZH))
                .isEqualTo("PG 消费者失败：" + detail);
        // The start failure carries the same classifier output.
        assertThat(localizer.localize("CDC consumer failed to start: " + detail, ZH))
                .isEqualTo("CDC 消费者启动失败：" + detail);
    }

    @Test
    void targetedBaselineAndIotdbMessagesAreTranslated() {
        assertThat(localizer.localize(
                "CDC baseline loaded 2 newly selected table(s): orders, new_orders", ZH))
                .isEqualTo("已为新增勾选的 2 张表补齐 CDC 基线：orders, new_orders");
        assertThat(localizer.localize(
                "Apache IoTDB table \"orders\" has a NULL TAG in key column \"site\"; "
                        + "TAG columns form the device identity and cannot be stored as a NULL"
                        + " relational primary key. Fix the source data or exclude the table.",
                ZH))
                .contains("Apache IoTDB 表「orders」")
                .contains("「site」")
                .contains("NULL");
        assertThat(localizer.localize(
                "Apache IoTDB table \"orders\" has a TAG value of 241 characters in key"
                        + " column \"site\"; Jync maps TAG key columns to at most 240"
                        + " characters so the composite primary key fits its target index."
                        + " Shorten the TAG value or exclude the table.", ZH))
                .contains("241")
                .contains("240")
                .contains("缩短");
        assertThat(localizer.localize(
                "Apache IoTDB timestamp_precision=us is not supported by Jync; only millisecond"
                        + " (ms) precision is supported. Set timestamp_precision=ms in the IoTDB"
                        + " server configuration before syncing.", ZH))
                .contains("timestamp_precision=us")
                .contains("毫秒");
    }

    @Test
    void targetedBaselineFailureDetailsAreTranslated() {
        assertThat(localizer.localize(
                "cannot prepare newly selected table(s) [new_orders] for BINLOG_CDC: denied", ZH))
                .contains("无法为新增勾选的表 [new_orders] 准备 Binlog CDC 基线：denied");
        assertThat(localizer.localize(
                "new-table CDC baseline for project 7 was deferred: [new_orders]", ZH))
                .contains("新增表 CDC 基线已延后");
    }

    @Test
    void migrationEngineMessagesAreTranslated() {
        assertThat(localizer.localize(
                "invalid options: error.migration.options.batchSize.invalid", ZH))
                .isEqualTo("选项无效：批量大小必须在 1 到 10000 之间。");
        assertThat(localizer.localize("index discovery failed: connection refused", ZH))
                .isEqualTo("索引发现失败：connection refused");
        assertThat(localizer.localize("WARN: 3 indices matched, only the first 2 will be migrated", ZH))
                .isEqualTo("警告：匹配到 3 个索引，仅迁移前 2 个");
        assertThat(localizer.localize(
                "WARN: 2 sampled documents differ between source and target; "
                        + "WARN: 1 documents already existed and were not overwritten", ZH))
                .contains("2 条抽样文档")
                .contains("1 条文档已存在");
    }

    @Test
    void externalBaselineDetailsAreTranslated() {
        assertThat(localizer.localize("external baseline adopted at PG_LOGICAL_CDC 0/16B6C50", ZH))
                .isEqualTo("已接管外部基线，起始位点：PostgreSQL 逻辑解码 0/16B6C50");
        assertThat(localizer.localize(
                "external baseline table scope backfilled: 3 table(s)", ZH))
                .contains("3 张表");
    }

    @Test
    void cursorRationaleAndSkipReasonsAreTranslated() {
        assertThat(localizer.localize("Auto-detected last-modified column", ZH))
                .isEqualTo("自动识别为最后修改时间列");
        assertThat(localizer.localize("No cursor column; table has ~42 rows so it is fully compared", ZH))
                .isEqualTo("没有可用游标列；表约 42 行，因此每轮全表比对");
        assertThat(localizer.localize(
                "Cursor column update_time has no non-NULL value yet; the one-time full load"
                        + " seeded the target, and nothing can be delivered until it does", ZH))
                .contains("游标列 update_time")
                .contains("非 NULL");
        assertThat(localizer.localize(
                "Recurring full load skipped for keyless table orders: add a primary key to"
                        + " keep it in sync", ZH))
                .contains("orders");
    }

    @Test
    void syncSummariesAndExternalVerificationAreTranslated() {
        assertThat(localizer.localize("Stopped before finishing", ZH))
                .isEqualTo("已停止，本轮尚未完成");
        assertThat(localizer.localize(
                "Deferred: connection is at its concurrency limit, will retry", ZH))
                .contains("连接并发已达上限");
        assertThat(localizer.localize("No changes, skipped 2 table(s)", ZH))
                .isEqualTo("无变化，跳过 2 张表");
        assertThat(localizer.localize("DDL=1, rows +10 ~2 -3, tables=4, 123ms", ZH))
                .isEqualTo("DDL=1，新增 10、更新 2、删除 3，表 4 张，耗时 123ms");
        assertThat(localizer.localize("DDL=1, rows +10 ~2 -3, tables=4, 123ms, skipped=2", ZH))
                .isEqualTo("DDL=1，新增 10、更新 2、删除 3，表 4 张，耗时 123ms，跳过 2 张表");
        assertThat(localizer.localize("already running", ZH)).isEqualTo("任务已在运行中");
        assertThat(localizer.localize("checked 3 table(s), 1 issue(s)", ZH))
                .isEqualTo("已检查 3 张表，发现 1 个问题");
        assertThat(localizer.localize("checked 2 table(s), 1 issue(s)\n"
                + "orders: target table orders_dst is missing", ZH))
                .contains("已检查 2 张表")
                .contains("orders：目标表 orders_dst 不存在");
        assertThat(localizer.localize("orders: source metadata unavailable (denied)", ZH))
                .isEqualTo("orders：源表元数据不可用（denied）");
        assertThat(localizer.localize("verification failed: boom", ZH))
                .isEqualTo("外部基线校验失败：boom");
        assertThat(localizer.localize(
                "CDC baseline of newly selected tables failed: boom", ZH))
                .contains("新增勾选表的 CDC 基线失败");
    }

    @Test
    void migrationLastRunSummaryIsTranslated() {
        assertThat(localizer.localize("FAILED indices=1/2 read=10 written=7", ZH))
                .isEqualTo("失败：索引 1/2，读取 10，写入 7");
        assertThat(localizer.localize("SUCCESS indices=1/1 read=2 written=2", ZH))
                .isEqualTo("成功：索引 1/1，读取 2，写入 2");
        assertThat(localizer.localize("SUCCESS indices=1/1 read=2 written=2 message=done", ZH))
                .isEqualTo("成功：索引 1/1，读取 2，写入 2，消息：done");
        assertThat(localizer.localize(
                "FAILED indices=0/1 read=0 written=0 message=error.migration.mongo.sameDatabase", ZH))
                .doesNotContain("error.migration.mongo.sameDatabase");
        assertThat(localizer.localize("INTERRUPTED", ZH)).isEqualTo("已中断");
    }

    @Test
    void cdcWindowCountsAreTranslated() {
        assertThat(localizer.localize("CDC window: 12 upserts, 3 deletes", ZH))
                .isEqualTo("CDC 窗口：写入 12 条，删除 3 条");
        assertThat(localizer.localize("CDC window: 0 upserts, 5 deletes (through 0:1:2048)", ZH))
                .isEqualTo("CDC 窗口：写入 0 条，删除 5 条（至 0:1:2048）");
    }

    /**
     * Targeted repair writes this row itself; unlike a driver message it is Jync's own
     * sentence, so it must follow the page language like every other writer's line.
     */
    @Test
    void targetedRepairEntriesAreTranslated() {
        String raw = "cdc target table repair: recreated target table customers and reloaded it"
                + " from the source (4 row(s) written); the CDC position was left untouched, so"
                + " replay continues from the same point";

        assertThat(localizer.localize(raw, ZH)).isEqualTo(
                "CDC 目标表定向修复：已重建目标表 customers 并从源端重灌（写入 4 行）；"
                        + "CDC 位点未移动，回放从原位点继续。");
        assertThat(localizer.localize(raw, Locale.ENGLISH))
                .isEqualTo("Targeted CDC repair: recreated target table customers and reloaded"
                        + " it from the source (4 row(s) written); the CDC position was left"
                        + " untouched, so replay continues from the same point.");
    }

    /**
     * A repair that also closed open skipped-DDL tasks appends a second clause. The stored
     * sentence is still ours and must translate in full: leaving the clause in English would
     * show a Chinese page with an English tail on exactly the entries an operator reads when a
     * rebuild unblocked the project.
     */
    @Test
    void aTargetedRepairThatClosesDdlTasksTranslatesTheClosedCount() {
        String raw = "cdc target table repair: recreated target table customers and reloaded it"
                + " from the source (4 row(s) written); the CDC position was left untouched, so"
                + " replay continues from the same point; closed 2 open skipped-DDL task(s) as"
                + " completed by the rebuild";

        assertThat(localizer.localize(raw, ZH)).isEqualTo(
                "CDC 目标表定向修复：已重建目标表 customers 并从源端重灌（写入 4 行）；"
                        + "CDC 位点未移动，回放从原位点继续。"
                        + "同时把 2 个待处理的跳过 DDL 任务标记为已由本次重建完成。");
        assertThat(localizer.localize(raw, Locale.ENGLISH)).isEqualTo(
                "Targeted CDC repair: recreated target table customers and reloaded it from the"
                        + " source (4 row(s) written); the CDC position was left untouched, so"
                        + " replay continues from the same point. Closed 2 open skipped-DDL"
                        + " task(s) as completed by the rebuild.");
    }

    /**
     * ERROR rows are where an operator first looks when a project stops. The row is Jync's
     * sentence plus the database's, so the sentence is translated and the driver text after it
     * reaches the operator exactly as the target said it.
     */
    @Test
    void cdcFlushFailuresTranslateOurOwnSentencesAndKeepTheDriverText() {
        String missing = "com.qqmu.jync.service.cdc.CdcTargetTableMissingException: cdc target"
                + " table missing: source table customers cannot be applied to target"
                + " jync_target.customers because that table does not exist (the target reported:"
                + " table 'jync_target.customers' doesn't exist)";
        assertThat(localizer.localize("CDC transaction flush failed: " + missing, ZH))
                .isEqualTo("CDC 事务写入失败：CDC 目标表缺失：源表 customers 无法写入目标表"
                        + " jync_target.customers，因为目标表不存在"
                        + "（目标库报告：table 'jync_target.customers' doesn't exist）");

        String driver = "java.sql.SQLSyntaxErrorException: Unknown column 'region' in 'field list'";
        assertThat(localizer.localize("CDC transaction flush failed: " + driver, ZH))
                .isEqualTo("CDC 事务写入失败：" + driver);

        String ddl = "ALTER TABLE customers ADD COLUMN region VARCHAR(64)";
        assertThat(localizer.localize("CDC target is missing a column the source has; the column"
                + " is projected away until the target is aligned\nSkipped DDL (not applied to"
                + " the target):\n" + ddl, ZH)).isEqualTo(
                "CDC 目标表缺少源表已有的列，已暂时跳过该列，等待目标表对齐\n"
                        + "未应用的 DDL（目标库未执行）：\n" + ddl);

        assertThat(localizer.localize("CDC transaction flush failed: cdc target table missing:"
                + " source table customers cannot be applied to target jync_target.customers"
                + " because that table does not exist", Locale.ENGLISH)).isEqualTo(
                "CDC transaction flush failed: cdc target table missing: source table customers"
                        + " cannot be applied to target jync_target.customers because that table"
                        + " does not exist");
    }

    @Test
    void purgeHintWithMiningFloorIsTranslatedWithoutEnglishLeak() {
        String raw = "PURGED: ORA-01291: missing logfile "
                + CdcFailureClassifier.withPurgeHint("ORA-01291: missing logfile",
                        7_106_400L, 7_100_000L, 7_101_000L);
        String zh = localizer.localize(raw, ZH);
        assertThat(zh)
                .contains("所需日志已清理", "恢复 SCN 7106400", "实际挖掘起点 SCN 7100000",
                        "最早连续可用的 redo 始于 SCN 7101000", "未提交事务", "重建基线")
                .doesNotContain("resume SCN")
                .doesNotContain("oldest continuous redo");
        assertThat(localizer.localize(raw, Locale.ENGLISH))
                .contains("resume SCN 7106400")
                .contains("mining start SCN 7100000 (open transaction/resume floor)")
                .contains("oldest continuous redo starts at SCN 7101000");
    }

    /** The verdict label that starts every parked row, with the cause left verbatim. */
    @Test
    void aParkedProjectTranslatesItsVerdictLabel() {
        assertThat(localizer.localize("AUTH_FAILURE: Access denied for user 'jync'@'10.0.0.5'", ZH))
                .isEqualTo("认证失败（AUTH_FAILURE）：Access denied for user 'jync'@'10.0.0.5'");
        assertThat(localizer.localize("PURGED: Could not find first log file name in binary log"
                + " index file", ZH)).isEqualTo("所需日志已清理（PURGED）：Could not find first log"
                + " file name in binary log index file");
        assertThat(localizer.localize("SCHEMA_MISMATCH_STRIKE_OUT: the target kept rejecting rows"
                + " for a column the source has", ZH)).isEqualTo(
                "目标列缺失连续失败（SCHEMA_MISMATCH_STRIKE_OUT）：目标表持续拒绝源表已有列的行");
        assertThat(localizer.localize("DESERIALIZATION_STRIKE_OUT: repeated binlog deserialization"
                + " failures", ZH)).isEqualTo(
                "反序列化连续失败（DESERIALIZATION_STRIKE_OUT）：binlog 反序列化连续失败");
        assertThat(localizer.localize("APPLY_STRIKE_OUT: the target kept refusing to apply"
                + " transactions", ZH)).isEqualTo(
                "写入连续失败（APPLY_STRIKE_OUT）：目标库持续拒绝写入事务");
        assertThat(localizer.localize("PARSE_STRIKE_OUT: repeated PG failures: pgoutput tuple has"
                + " 3 column(s), table public.t has 4 column(s) (sample: abc)", ZH))
                .isEqualTo("解析连续失败（PARSE_STRIKE_OUT）：PG 消费者连续失败："
                        + "pgoutput tuple has 3 column(s), table public.t has 4 column(s)"
                        + " (sample: abc)");
        // English keeps the stored wording byte-for-byte.
        assertThat(localizer.localize("AUTH_FAILURE: access denied", Locale.ENGLISH))
                .isEqualTo("AUTH_FAILURE: access denied");
    }

    /**
     * A target-side unique index that is not the sync primary key is the top support question:
     * the upsert cannot resolve it, but the parked line should name the direction instead of
     * leaving only the driver's "duplicate key" text.
     */
    @Test
    void aUniqueConstraintFailureExplainsTheNonPrimaryKeyConstraint() {
        assertThat(localizer.localize("APPLY_STRIKE_OUT: ERROR: duplicate key value violates"
                + " unique constraint \"pacs_apply_series_un\"", ZH))
                .contains("写入连续失败")
                .contains("非主键唯一约束")
                .contains("无需重新全量");
    }

    @Test
    void aSkippedIndexExplainsWhyTheTargetDoesNotHaveIt() {
        assertThat(localizer.localize(
                "Index idx_drug_partial skipped: it is a partial index and the target dialect"
                        + " cannot express its WHERE clause", ZH))
                .contains("索引 idx_drug_partial 已跳过")
                .contains("部分索引");
        assertThat(localizer.localize(
                "Index uq_lower_email skipped: it is an expression index and cannot be"
                        + " recreated from column metadata", ZH))
                .contains("表达式索引");
    }

    @Test
    void anOutOfSpaceParkedCauseSaysItIsNotJvmMemory() {
        assertThat(localizer.localize("APPLY_STRIKE_OUT: ERROR: Out of space", ZH))
                .contains("写入连续失败")
                .contains("空间不足")
                .contains("不是内存溢出");
    }

    @Test
    void aParkedClosedConnectionSaysHowToRecover() {
        assertThat(localizer.localize(
                "APPLY_STRIKE_OUT: No operations allowed after statement closed.", ZH))
                .contains("写入连续失败")
                .contains("连接已被目标库或连接池关闭")
                .contains("wait_timeout")
                .contains("自动重连");
        assertThat(localizer.localize(
                "APPLY_STRIKE_OUT: No operations allowed after statement closed.", Locale.ENGLISH))
                .contains("APPLY_STRIKE_OUT")
                .contains("connection was closed")
                .contains("wait_timeout");
    }

    /** The targeted-repair feature parks with its own reason; the status and reason are ours. */
    @Test
    void aParkedTargetedRepairExplainsItsReason() {
        assertThat(localizer.localize("TARGET_TABLE_MISSING: targeted repair CAP_REACHED: the"
                + " target table was missing in 2 consecutive repair cycles (limit 2), so the"
                + " cause is still present; fix it, then restart the project or re-baseline", ZH))
                .isEqualTo("目标表缺失（TARGET_TABLE_MISSING）：定向修复已达重试上限："
                        + "目标表已连续 2 轮修复仍缺失（上限 2），原因仍在；"
                        + "请先修好，再重启项目或重建基线");
        assertThat(localizer.localize("TARGET_TABLE_MISSING: targeted repair DISABLED: targeted"
                + " repair is disabled (sync.cdc.target-table-repair-enabled=false)", ZH))
                .isEqualTo("目标表缺失（TARGET_TABLE_MISSING）：定向修复已停用："
                        + "目标表定向修复已关闭（sync.cdc.target-table-repair-enabled=false）");
        assertThat(localizer.localize("TARGET_TABLE_MISSING: targeted repair FAILED: the target"
                + " still lacks [orders] after the repair cycle", ZH)).isEqualTo(
                "目标表缺失（TARGET_TABLE_MISSING）：定向修复失败：修复周期结束后目标库仍缺少 [orders]");
        assertThat(localizer.localize("TARGET_TABLE_MISSING: targeted repair NOT_APPLICABLE:"
                + " targeted repair is not wired on this engine", Locale.ENGLISH)).isEqualTo(
                "TARGET_TABLE_MISSING: targeted repair NOT_APPLICABLE: targeted repair is not"
                        + " wired on this engine");
        // The classifier called it a missing-table fault, but no exception named a table and
        // no selected table's target is missing: the old wording claimed the source had lost
        // the table, which was not what had been observed.
        assertThat(localizer.localize("TARGET_TABLE_MISSING: targeted repair NOT_APPLICABLE:"
                + " no selected source table is missing its target right now", ZH)).isEqualTo(
                "目标表缺失（TARGET_TABLE_MISSING）：定向修复不适用："
                        + "当前没有被选中的源表缺少目标表");
        assertThat(localizer.localize("TARGET_TABLE_MISSING: targeted repair NOT_APPLICABLE:"
                + " the source no longer has the table named by the fault", ZH)).isEqualTo(
                "目标表缺失（TARGET_TABLE_MISSING）：定向修复不适用：源端已不存在故障所指的表");
    }

    @Test
    void aRebaselineRestartFailureIsTranslated() {
        assertThat(localizer.localize("baseline reset; consumer restart failed", ZH))
                .isEqualTo("基线已重置，但消费者重启失败");
        assertThat(localizer.localize("baseline reset; consumer restart failed", Locale.ENGLISH))
                .isEqualTo("baseline reset; consumer restart failed");
    }

    @Test
    void tableCreationKeepsItsOptionalPhrases() {
        assertThat(localizer.localize("Created table customers", ZH)).isEqualTo("已创建表 customers");
        assertThat(localizer.localize("Table already present: customers", ZH))
                .isEqualTo("表已存在：customers");
        assertThat(localizer.localize("Created table customers with 3 index(es)", ZH))
                .isEqualTo("已创建表 customers，3 个索引");
        assertThat(localizer.localize("Created table customers, added column(s) region, code", ZH))
                .isEqualTo("已创建表 customers，新增列 region, code");
        assertThat(localizer.localize(
                        "Created table customers, added column(s) region with 2 index(es)", ZH))
                .isEqualTo("已创建表 customers，新增列 region，2 个索引");
        assertThat(localizer.localize("Created table orders, 2 secondary index(es) deferred until"
                + " the initial load completes", ZH))
                .isEqualTo("已创建表 orders，2 个二级索引待首次加载后创建");
    }

    @Test
    void structureChangesAreTranslated() {
        assertThat(localizer.localize("Dropped table orders", ZH)).isEqualTo("已删除表 orders");
        assertThat(localizer.localize("Added column region to customers", ZH))
                .isEqualTo("已为目标表 customers 新增列 region");
        assertThat(localizer.localize("Modified column region on customers", ZH))
                .isEqualTo("已修改目标表 customers 的列 region");
        assertThat(localizer.localize("Dropped column region from customers", ZH))
                .isEqualTo("已从目标表 customers 删除列 region");
        assertThat(localizer.localize("Added missing column(s) region, code to customers", ZH))
                .isEqualTo("已为目标表 customers 补齐缺失列 region, code");
        assertThat(localizer.localize("Dropped index idx_region", ZH))
                .isEqualTo("已删除索引 idx_region");
        assertThat(localizer.localize("Created index idx_region on customers", ZH))
                .isEqualTo("已在目标表 customers 创建索引 idx_region");
        assertThat(localizer.localize("Recreated index idx_region on customers", ZH))
                .isEqualTo("已在目标表 customers 重建索引 idx_region");
        assertThat(localizer.localize("Created previously-failed index idx_region on customers", ZH))
                .isEqualTo("已重建此前失败的索引 idx_region（表 customers）");
        assertThat(localizer.localize("Dropped view v_customers", ZH))
                .isEqualTo("已删除视图 v_customers");
        assertThat(localizer.localize("Created view v_customers", ZH))
                .isEqualTo("已创建视图 v_customers");
        assertThat(localizer.localize("Replaced view v_customers", ZH))
                .isEqualTo("已替换视图 v_customers");
        assertThat(localizer.localize("Created PROCEDURE p_recalc", ZH))
                .isEqualTo("已创建PROCEDURE p_recalc");
        assertThat(localizer.localize("Replaced FUNCTION f_tax", ZH))
                .isEqualTo("已替换FUNCTION f_tax");
    }

    @Test
    void skippedStructureChangesAreTranslated() {
        assertThat(localizer.localize("DROP not permitted by project settings", ZH))
                .isEqualTo("项目设置不允许删除，已跳过");
        assertThat(localizer.localize("Column DROP not permitted by project settings", ZH))
                .isEqualTo("项目设置不允许删除列，已跳过");
        assertThat(localizer.localize("Index DROP not permitted by project settings", ZH))
                .isEqualTo("项目设置不允许删除索引，已跳过");
        assertThat(localizer.localize("View DROP not permitted by project settings", ZH))
                .isEqualTo("项目设置不允许删除视图，已跳过");
        assertThat(localizer.localize("Routine DROP not permitted by project settings", ZH))
                .isEqualTo("项目设置不允许删除例程，已跳过");
        assertThat(localizer.localize("Target dialect cannot alter column types in place", ZH))
                .isEqualTo("目标库不支持原地修改列类型");
        assertThat(localizer.localize("Unsupported column change ALTER", ZH))
                .isEqualTo("不支持的列变更：ALTER");
        assertThat(localizer.localize("Unsupported object type INDEX", ZH))
                .isEqualTo("不支持的对象类型：INDEX");
        assertThat(localizer.localize(
                        "Index idx_region cannot be created on the target; data sync takes priority", ZH))
                .isEqualTo("索引 idx_region 无法在目标库创建，优先保证数据同步");
        assertThat(localizer.localize("No view definition available to apply", ZH))
                .isEqualTo("没有可用的视图定义");
        assertThat(localizer.localize("No routine body available to apply", ZH))
                .isEqualTo("没有可用的例程定义");
    }

    @Test
    void dataSyncEntriesAreTranslated() {
        assertThat(localizer.localize(
                        "Initial load: 4 row(s) inserted via identity strategy on created_at", ZH))
                .isEqualTo("首次加载：插入 4 行，使用 identity 策略，列 created_at");
        assertThat(localizer.localize(
                        "Incremental sync: 2 row(s) updated via timestamp strategy on updated_at", ZH))
                .isEqualTo("增量同步：更新 2 行，使用 timestamp 策略，列 updated_at");
        assertThat(localizer.localize(
                        "Initial load: 1 row(s) inserted (51 scanned, 50 already up to date)"
                                + " via identity strategy on created_at", ZH))
                .isEqualTo("首次加载：插入 1 行（扫描 51 行，其中 50 行已是最新），"
                        + "使用 identity 策略，列 created_at");
        assertThat(localizer.localize("Incremental sync: 3 row(s) inserted (8 scanned)"
                + " via identity strategy on id", ZH))
                .isEqualTo("增量同步：插入 3 行（扫描 8 行），使用 identity 策略，列 id");
        assertThat(localizer.localize(
                        "CDC baseline full load: 4 row(s) inserted via identity strategy"
                                + " on created_at", ZH))
                .isEqualTo("CDC 基线全量：插入 4 行，使用 identity 策略，列 created_at");
        assertThat(localizer.localize(
                        "CDC baseline catch-up: 2 row(s) updated via timestamp strategy"
                                + " on updated_at", ZH))
                .isEqualTo("CDC 基线补齐：更新 2 行，使用 timestamp 策略，列 updated_at");
        assertThat(localizer.localize("7 row(s) removed to match source", ZH))
                .isEqualTo("已按源库删除 7 行");
    }

    @Test
    void fullLoadWritePathSuffixIsTranslatedWithoutCallingStandardWritersFallbacks() {
        String base = "Initial load: 4 row(s) inserted via identity strategy on created_at";
        assertThat(localizer.localize(base
                        + " [write-path=jdbc-copy;writer=jdbc-batch;fallback=0;reason=NO_PRIMARY_KEY]",
                ZH))
                .isEqualTo("首次加载：插入 4 行，使用 identity 策略，列 created_at，"
                        + "写入方式：标准批量写入（JDBC），未使用快路径：表没有主键，无法使用分块快传");
        assertThat(localizer.localize(base
                        + " [write-path=jdbc-copy;writer=jdbc-batch;fallback=1]", ZH))
                .isEqualTo("首次加载：插入 4 行，使用 identity 策略，列 created_at，"
                        + "写入方式：标准批量写入（JDBC），已自动切换写入通道");
        assertThat(localizer.localize(base
                        + " [write-path=jdbc-copy;writer=oracle-direct-path;fallback=0]", ZH))
                .isEqualTo("首次加载：插入 4 行，使用 identity 策略，列 created_at，"
                        + "写入方式：Oracle/崖山直接路径写入（APPEND_VALUES）");
        assertThat(localizer.localize(base
                        + " [write-path=jdbc-copy;writer=jdbc-batch;fallback=1]", Locale.ENGLISH))
                .contains("write path: Standard batch write (JDBC)")
                .contains("write channel switched automatically");
    }

    @Test
    void theDeletionSkipNoteIsTranslatedWithItsReason() {
        String raw = "Deletion sync for orders is skipped: it has no primary key, so rows cannot"
                + " be matched. Rows deleted at the source stay on the target.";
        assertThat(localizer.localize(raw, ZH)).contains("orders").contains("无主键，无法匹配行");

        assertThat(localizer.localize(
                        "Deletion sync for orders is skipped: it has about 900000 rows, over"
                                + " sync.full-compare-max-rows=500000. Rows deleted at the source"
                                + " stay on the target.", ZH))
                .contains("约 900000 行，超过 sync.full-compare-max-rows=500000");

        assertThat(localizer.localize(
                        "Deletion sync for orders is skipped: it has about 900000 rows, over"
                                + " sync.delete-compare-max-rows=200000. Rows deleted at the source"
                                + " stay on the target.", ZH))
                .contains("约 900000 行，超过 sync.delete-compare-max-rows=200000");
    }

    @Test
    void rowCountAuditEntriesAreTranslated() {
        assertThat(localizer.localize("Row count audit: target is missing 5 row(s) already marked"
                        + " as synced (source 100 vs target 95 at or below cursor 1700000000000)."
                        + " Cursor cleared; the table will be fully reloaded.", ZH))
                .isEqualTo("行数核对：目标库缺少 5 行已标记同步的行"
                        + "（源库 100 行，目标库 95 行，游标 1700000000000 及以下）。"
                        + "游标已清除，该表将全量重载。");
        assertThat(localizer.localize("Row count audit: target was missing 5 row(s) already"
                        + " marked as synced (source 100 vs target 95 at or below cursor 42)."
                        + " 5 row(s) re-copied by key; the cursor was kept and no reload was"
                        + " needed.", ZH))
                .isEqualTo("行数核对：目标库缺少 5 行已标记同步的行（源库 100 行，目标库 95 行，"
                        + "游标 42 及以下）。已按键重拷 5 行，游标保留，无需重载。");
        assertThat(localizer.localize("Row count audit: target has 1 row(s) more than the source"
                        + " (source 100 vs target 101 at or below cursor 42). Timestamp /"
                        + " identity polling cannot see physical deletes, so these rows stay on"
                        + " the target until deletion sync or log-based CDC removes them.", ZH))
                .isEqualTo("行数核对：目标库比源库多 1 行（源库 100 行，目标库 101 行，"
                        + "游标 42 及以下）。时间戳 / 自增轮询无法感知物理删除，"
                        + "这些行要等到同步行删除或日志 CDC 才会消失。");
    }

    @Test
    void auditBaselineAndFailureNoticesAreTranslated() {
        assertThat(localizer.localize("Content audit: table ORDERS: 50 sampled, 3 row(s) differ", ZH))
                .isEqualTo("内容核对：表 ORDERS：抽样 50 行，3 行不一致");
        assertThat(localizer.localize("Content audit: table ORDERS: 50 sampled, 3 row(s) differ,"
                        + " 2 missing on target (columns: amount, status)", ZH))
                .isEqualTo("内容核对：表 ORDERS：抽样 50 行，3 行不一致，目标库缺少 2 行"
                        + "（列：amount, status）");
        assertThat(localizer.localize("Redis baseline projected 12 row(s) into the cache", ZH))
                .isEqualTo("Redis 基线已向缓存写入 12 行");
        assertThat(localizer.localize("Failed to create target table orders: permission denied", ZH))
                .isEqualTo("创建目标表 orders 失败：permission denied");
        assertThat(localizer.localize("Truncate before initial load failed: lock wait timeout", ZH))
                .isEqualTo("首次加载前清空目标表失败：lock wait timeout");

        // English still renders the stored sentence, character for character.
        assertThat(localizer.localize("Content audit: table ORDERS: 50 sampled, 3 row(s) differ,"
                        + " 2 missing on target (columns: amount, status)", Locale.ENGLISH))
                .isEqualTo("Content audit: table ORDERS: 50 sampled, 3 row(s) differ,"
                        + " 2 missing on target (columns: amount, status)");
        assertThat(localizer.localize("Redis baseline projected 12 row(s) into the cache",
                Locale.ENGLISH))
                .isEqualTo("Redis baseline projected 12 row(s) into the cache");
    }

    /**
     * The shape verifier's explanations are our own sentences — the driver has no part in
     * them — so they belong to the translated set. Only the identifiers and JDBC type codes
     * inside them are interpolated as-is.
     */
    @Test
    void targetShapeFailuresAreTranslated() {
        assertThat(localizer.localize("target table orders is missing column amount (a table with"
                        + " this name exists but its shape does not match the source). Turn"
                        + " structure sync on so Jync adds the missing column, or add it yourself.",
                ZH))
                .isEqualTo("目标表 orders 缺少列 amount（存在同名表，但与源表结构不符）。"
                        + "请开启结构同步让 Jync 补齐该列，或手动添加。");
        assertThat(localizer.localize("target table orders column amount has an incompatible type"
                        + " (source JDBC type 3 vs target -5). Align the column types.", ZH))
                .isEqualTo("目标表 orders 的列 amount 类型不兼容（源端 JDBC 类型 3，目标端 -5）。"
                        + "请对齐列类型。");
        assertThat(localizer.localize("target table orders column id is GENERATED ALWAYS AS"
                        + " IDENTITY and rejects inserted id values (ORA-32795), but this sync"
                        + " writes the source id explicitly. Recreate the target column as"
                        + " GENERATED BY DEFAULT ON NULL AS IDENTITY, or drop the table so"
                        + " structure sync recreates it.", ZH))
                .isEqualTo("目标表 orders 的列 id 为 GENERATED ALWAYS AS IDENTITY，"
                        + "拒绝显式写入 id 值（ORA-32795），而本同步会显式写入源端 id。"
                        + "请把目标列改为 GENERATED BY DEFAULT ON NULL AS IDENTITY，"
                        + "或删除该表让结构同步重建。");
    }

    @Test
    void theForceUnlockTrailIsTranslated() {
        assertThat(localizer.localize("Sync lock force-released by admin (previous holder node-1,"
                        + " lease until 2026-11-14T10:00:00Z)", ZH))
                .isEqualTo("同步锁已被 admin 强制释放（原持有者 node-1，"
                        + "租约至 2026-11-14T10:00:00Z）");
        // The expiry is the literal "unknown" when the task carried none.
        assertThat(localizer.localize("Sync lock force-released by admin (previous holder node-1,"
                        + " lease until unknown)", ZH))
                .isEqualTo("同步锁已被 admin 强制释放（原持有者 node-1，租约至 未知）");
    }

    @Test
    void schemaMonitorEntriesAreTranslated() {
        assertThat(localizer.localize("New table with 4 column(s)", ZH)).isEqualTo("新增表，共 4 列");
        assertThat(localizer.localize("Table comment changed", ZH)).isEqualTo("表注释已变更");
        assertThat(localizer.localize("Table no longer exists in source", ZH))
                .isEqualTo("源库中已不存在该表");
        assertThat(localizer.localize("New column region VARCHAR(64)", ZH))
                .isEqualTo("新增列 region VARCHAR(64)");
        assertThat(localizer.localize("Column region changed: VARCHAR(32) -> VARCHAR(64)", ZH))
                .isEqualTo("列 region 定义变更：VARCHAR(32) → VARCHAR(64)");
        assertThat(localizer.localize("Column region comment changed", ZH))
                .isEqualTo("列 region 的注释已变更");
        assertThat(localizer.localize("Column region removed from source", ZH))
                .isEqualTo("源库已删除列 region");
        assertThat(localizer.localize("New index UNIQUE INDEX uk_code (code, tenant)", ZH))
                .isEqualTo("新增索引 UNIQUE INDEX uk_code (code, tenant)");
        assertThat(localizer.localize("Index uk_code redefined", ZH)).isEqualTo("索引 uk_code 定义变更");
        assertThat(localizer.localize("Index uk_code removed", ZH)).isEqualTo("已删除索引 uk_code");
        assertThat(localizer.localize("View definition changed", ZH)).isEqualTo("视图定义已变更");
        assertThat(localizer.localize("View no longer exists in source", ZH))
                .isEqualTo("源库中已不存在该视图");
        assertThat(localizer.localize("Routine no longer exists in source", ZH))
                .isEqualTo("源库中已不存在该例程");
    }

    @Test
    void unrecognizedTextReachesTheOperatorVerbatim() {
        String driverError = "ORA-00942: table or view does not exist";
        assertThat(localizer.localize(driverError, ZH)).isEqualTo(driverError);
        assertThat(localizer.localize("", ZH)).isEmpty();
        assertThat(localizer.localize(null, ZH)).isNull();
        assertThat(localizer.localize(null)).isNull();
    }

    @Test
    void englishRendersTheEnglishWording() {
        assertThat(localizer.localize("CDC consumer started", Locale.ENGLISH))
                .isEqualTo("CDC consumer started");
        assertThat(localizer.localize("Initial load: 4 row(s) inserted via identity strategy",
                Locale.ENGLISH))
                .isEqualTo("Initial load: 4 row(s) inserted via identity strategy");
        assertThat(localizer.localize("Created table orders, 2 secondary index(es) deferred until"
                + " the initial load completes", Locale.ENGLISH))
                .isEqualTo("Created table orders, 2 secondary index(es) deferred until the"
                        + " initial load completes");
    }

    /** Every translated shape must be a real sentence in both bundles, not a leaked key. */
    @Test
    void noTranslationLeaksTheKeyItself() {
        assertThat(localizer.localize("CDC consumer started", ZH)).doesNotContain("log.detail");
        assertThat(localizer.localize("New table with 4 column(s)", ZH)).doesNotContain("log.detail");
        assertThat(localizer.localize("DROP not permitted by project settings", ZH))
                .doesNotContain("log.detail");
    }
    @Test
    void failedTaskSummaryPrefixIsLocalized() {
        assertThat(localizer.localize(
                "FAILED: 6 error(s) — You have an error in your SQL syntax (orders)", ZH))
                .isEqualTo("失败：6 项错误 — You have an error in your SQL syntax (orders)");
        assertThat(localizer.localize("FAILED: no error detail", ZH))
                .isEqualTo("失败：没有错误详情");
        assertThat(localizer.localize("FAILED: 1 error(s) — boom", Locale.ENGLISH))
                .isEqualTo("Failed: 1 error(s) — boom");
    }

    @Test
    void binlogProbeFailureDetailsAreLocalized() {
        assertThat(localizer.localize("binlog_row_image is MINIMAL — CDC applies full"
                + " after-images and needs FULL", ZH))
                .isEqualTo("binlog_row_image 为 MINIMAL，CDC 需要 FULL 完整行镜像");
        assertThat(localizer.localize("missing grant(s): REPLICATION CLIENT", ZH))
                .isEqualTo("缺少权限：REPLICATION CLIENT");
        assertThat(localizer.localize(
                "binlog_expire_logs_seconds=3600 — keep at least 86400s so an outage window"
                        + " cannot purge the position away", ZH))
                .contains("保留时间过短")
                .contains("86400");
        assertThat(localizer.localize("binlog_format is STATEMENT — row events need ROW",
                Locale.ENGLISH))
                .isEqualTo("binlog_format is STATEMENT — row events need ROW");
    }

    @Test
    void otherCdcProbeFailureDetailsAreLocalized() {
        assertThat(localizer.localize("wal_level=replica — set wal_level='logical' in"
                + " postgresql.conf and restart the server", ZH))
                .isEqualTo("wal_level=replica，请在 postgresql.conf 中设置 wal_level='logical' 并重启服务");
        assertThat(localizer.localize("is_cdc_enabled=0 — enable with: EXEC sys.sp_cdc_enable_db;",
                ZH)).contains("数据库未开启 CDC").contains("sp_cdc_enable_db");
        assertThat(localizer.localize("LOG_MODE=NOARCHIVELOG — enable with: SHUTDOWN IMMEDIATE;"
                + " STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;", ZH))
                .contains("LOG_MODE=NOARCHIVELOG").contains("请开启归档");
        assertThat(localizer.localize("cannot read V$YSTREAM_SERVER (denied) — the capture account"
                + " needs SELECT ANY DICTIONARY, or YStream's admin views look like they do not"
                + " exist even though the client still connects", ZH))
                .contains("无法读取 V$YSTREAM_SERVER").contains("SELECT ANY DICTIONARY");
        assertThat(localizer.localize("wal_level=replica — set wal_level='logical' in"
                + " postgresql.conf and restart the server", Locale.ENGLISH))
                .isEqualTo("wal_level=replica — set wal_level='logical' in postgresql.conf and"
                        + " restart the server");
    }

    @Test
    void appendedEnglishRemedyHintsAreLocalized() {
        String timeout = "ERROR: canceling statement due to statement timeout"
                + " (the statement ran longer than its timeout: raise sync.copy-timeout-seconds for"
                + " the row copy, sync.query-timeout-seconds for the writes, or index the cursor"
                + " column so the read does not scan the whole table)";
        assertThat(localizer.localize(timeout, ZH))
                .startsWith("ERROR: canceling statement due to statement timeout（语句执行超过超时限制")
                .contains("sync.copy-timeout-seconds");

        String gauss = "ERROR: incorrect binary data format in bind parameter 1"
                + " (if the target is Huawei GaussDB, try batchMode=off — and blobMode=off for"
                + " bytea — in the connection's extra parameters or custom URL)";
        assertThat(localizer.localize(gauss, ZH))
                .startsWith("ERROR: incorrect binary data format in bind parameter 1（如果目标是华为 GaussDB")
                .contains("batchMode=off");

        String parked = "APPLY_STRIKE_OUT: ERROR: incorrect binary data format in bind parameter 1"
                + " (if the target is Huawei GaussDB, try batchMode=off — and blobMode=off for"
                + " bytea — in the connection's extra parameters or custom URL)";
        assertThat(localizer.localize(parked, ZH))
                .contains("如果目标是华为 GaussDB")
                .doesNotContain("if the target is Huawei GaussDB");

        String space = "Batch write failed: Out of space (out of space — not a heap issue: check"
                + " disk, tablespace and temporary space).";
        assertThat(localizer.localize(space, ZH))
                .startsWith("Batch write failed: Out of space（空间不足")
                .endsWith("。");
        assertThat(localizer.localize(timeout, Locale.ENGLISH)).isEqualTo(timeout);
    }

    @Test
    void uniqueConflictRemedySuffixIsTranslated() {
        String raw = "ERROR: duplicate key value violates unique constraint \"uq_code\""
                + com.qqmu.jync.util.ErrorAdviceSuffixes.PG_UNIQUE_CONFLICT_SUFFIX;
        assertThat(localizer.localize(raw, ZH))
                .startsWith("目标表写入失败：违反主键或唯一约束「uq_code」")
                .contains("重复值")
                .contains("非主键唯一约束")
                .contains("WHERE 谓词")
                .doesNotContain("unique-constraint conflict")
                .doesNotContain("ERROR: duplicate key");
        // A non-PG target's generic suffix must not add the PostgreSQL/Kingbase note,
        // even if its error wording came from a PostgreSQL-protocol driver.
        String nonPg = "ERROR: duplicate key value violates unique constraint \"uq_code\""
                + com.qqmu.jync.util.ErrorAdviceSuffixes.UNIQUE_CONFLICT_SUFFIX;
        assertThat(localizer.localize(nonPg, ZH))
                .startsWith("目标表写入失败：违反主键或唯一约束「uq_code」")
                .contains("重复值")
                .doesNotContain("PostgreSQL")
                .doesNotContain("Kingbase")
                .doesNotContain("WHERE 谓词");
        assertThat(localizer.localize(raw, Locale.ENGLISH)).isEqualTo(raw);
    }

    @Test
    void damengUniqueConflictIsExplainedInChineseWithoutPostgresAdvice() {
        String raw = "Batch write failed: Violate unique constraint on [HR_ANNUAL_DRUG]"
                + " [HR_ANNUAL_DRUG_PK]"
                + com.qqmu.jync.util.ErrorAdviceSuffixes.UNIQUE_CONFLICT_SUFFIX;
        assertThat(localizer.localize(raw, ZH))
                .contains("目标表「HR_ANNUAL_DRUG」写入失败")
                .contains("「HR_ANNUAL_DRUG_PK」")
                .contains("重复值")
                .contains("源表没有主键")
                .contains("无需重新全量")
                .doesNotContain("Violate unique")
                .doesNotContain("Batch write failed")
                .doesNotContain("PostgreSQL")
                .doesNotContain("Kingbase")
                .doesNotContain("WHERE 谓词");
    }

    @Test
    void h2UniqueIndexViolationIsAlsoExplainedInChinese() {
        String raw = "Batch write failed: Unique index or primary key violation:"
                + " \"PUBLIC.PK_ORDERS_INDEX_4 ON PUBLIC.ORDERS(ID) VALUES (1)\"";
        assertThat(localizer.localize(raw, ZH))
                .startsWith("目标表写入失败：违反主键或唯一约束「PUBLIC.PK_ORDERS_INDEX_4」")
                .contains("重复值")
                .doesNotContain("Unique index or primary key violation")
                .doesNotContain("PostgreSQL");
    }

    @Test
    void uniqueConflictInsideFlushAndProjectSummaryIsExplainedInChinese() {
        String raw = "Batch write failed: Violate unique constraint on [HR_ANNUAL_DRUG]"
                + " [HR_ANNUAL_DRUG_PK]"
                + com.qqmu.jync.util.ErrorAdviceSuffixes.UNIQUE_CONFLICT_SUFFIX;
        assertThat(localizer.localize("CDC transaction flush failed: " + raw, ZH))
                .startsWith("CDC 事务写入失败：目标表「HR_ANNUAL_DRUG」写入失败")
                .contains("重复值")
                .doesNotContain("Violate unique")
                .doesNotContain("PostgreSQL");
        assertThat(localizer.localize(
                "FAILED: 1 error(s) — HR_ANNUAL_DRUG: " + raw, ZH))
                .startsWith("失败：1 项错误 — 目标表「HR_ANNUAL_DRUG」写入失败")
                .contains("重复值")
                .doesNotContain("Violate unique")
                .doesNotContain("PostgreSQL");
    }

    @Test
    void dmRlogAppendLogicProbeDetailIsTranslatedWithAndWithoutLobAdvice() {
        String partial = "RLOG_APPEND_LOGIC=1 — partial updates are supported only for"
                + " direct JDBC targets; fan-out/MQ/Redis require 2; run CALL"
                + " SP_SET_PARA_VALUE(1,'RLOG_APPEND_LOGIC',2); then restart the instance";
        assertThat(localizer.localize(partial, ZH))
                .contains("RLOG_APPEND_LOGIC=1")
                .contains("仅直连 JDBC 目标支持部分更新")
                .contains("仅写改动列")
                .contains("CALL SP_SET_PARA_VALUE(1,'RLOG_APPEND_LOGIC',2)");

        String withLob = partial + "; LOB: LOGMNR_PARSE_LOB=0, LOB_MAX_INROW_LEN=900"
                + " — CLOB/BLOB arrive as OUT_CLOB/OUT_BLOB; set CALL"
                + " SP_SET_PARA_VALUE(1,'LOGMNR_PARSE_LOB',1) and"
                + " SP_SET_PARA_VALUE(1,'LOB_MAX_INROW_LEN',8000), then restart the instance"
                + " (values above 8KB or out-of-row are still not in redo)";
        assertThat(localizer.localize(withLob, ZH))
                .contains("仅直连 JDBC 目标支持部分更新")
                .contains("LOGMNR_PARSE_LOB=0")
                .contains("LOB_MAX_INROW_LEN=900")
                .doesNotContain("CLOB/BLOB arrive");

        String withLobOk = partial + "; LOB: LOGMNR_PARSE_LOB=1, LOB_MAX_INROW_LEN=8000"
                + " (LOB values up to 8KB are mineable; larger/out-of-row values remain"
                + " OUT_CLOB/OUT_BLOB)";
        assertThat(localizer.localize(withLobOk, ZH))
                .contains("仅直连 JDBC 目标支持部分更新")
                .contains("LOGMNR_PARSE_LOB=1")
                .contains("8000")
                .doesNotContain("are mineable");

        String mustTwo = "RLOG_APPEND_LOGIC=0 — must be 2; UPDATE redo omits unchanged"
                + " columns; run CALL SP_SET_PARA_VALUE(1,'RLOG_APPEND_LOGIC',2); then restart"
                + " the instance";
        assertThat(localizer.localize(mustTwo, ZH))
                .contains("RLOG_APPEND_LOGIC=0")
                .contains("必须为 2")
                .contains("UPDATE 缺少未修改列")
                .contains("CALL SP_SET_PARA_VALUE(1,'RLOG_APPEND_LOGIC',2)");
    }

}
