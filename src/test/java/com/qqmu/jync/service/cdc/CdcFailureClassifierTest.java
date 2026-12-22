package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import com.github.shyiko.mysql.binlog.network.AuthenticationException;

class CdcFailureClassifierTest {

    @Test
    void aMissingCdcTargetTableIsItsOwnKindNotTransient() {
        // A dropped target table used to fall through as TRANSIENT: the consumer backed
        // off, reconnected and replayed the same transaction forever, with the panel only
        // saying "disconnected". It must be a kind of its own so the consumer can recreate
        // the one missing table and replay from the same position.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                CdcTargetTableMissingException.PREFIX + "orders does not exist")))
                .isEqualTo(CdcFailureClassifier.Kind.TARGET_TABLE_MISSING);
        assertThat(CdcFailureClassifier.classify(new CdcTargetTableMissingException(
                "orders", "orders", "public", new java.sql.SQLException("Table not found"))))
                .isEqualTo(CdcFailureClassifier.Kind.TARGET_TABLE_MISSING);
    }

    @Test
    void authenticationCausesWinOverTheLogMinerArchiveWrapper() {
        java.sql.SQLException grant = new java.sql.SQLException(
                "ORA-01031: insufficient privileges");
        java.sql.SQLException wrapped = new java.sql.SQLException(
                "LogMiner cannot add archive file '/arch/1.log' (missing, deleted or not"
                        + " locally accessible on the source)", grant);

        assertThat(CdcFailureClassifier.classify(wrapped))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        // ORA-00942 is ambiguous (missing object or missing dictionary-view grant): park
        // as a schema conflict, never as an auth-only verdict or a transient reconnect.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ORA-00942: table or view does not exist")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        // A wrapped ORA-00942 must not be mislabelled as an archive purge either.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "LogMiner cannot add archive file '/arch/1.log' (missing, deleted or not"
                        + " locally accessible on the source)",
                new java.sql.SQLException("ORA-00942: table or view does not exist"))))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
    }

    @Test
    void aTargetMissingSentinelBeatsAnOra00942Cause() {
        CdcTargetTableMissingException missing = new CdcTargetTableMissingException(
                "orders", "orders", "public",
                new java.sql.SQLException("ORA-00942: table or view does not exist"));

        assertThat(CdcFailureClassifier.classify(missing))
                .isEqualTo(CdcFailureClassifier.Kind.TARGET_TABLE_MISSING);
    }

    @Test
    void purgedBinlogClassified() {
        assertThat(CdcFailureClassifier.classify(new IOException(
                "Could not find first log file name in binary log index file (errno: 1236)")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(new IOException(
                "The slave is connecting using CHANGE MASTER TO MASTER_AUTO_POSITION = 1, "
                        + "but the master has purged binary logs containing GTIDs that the slave requires")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void anInvalidatedPgSlotIsPurgedNotTransient() {
        // The exact PostgreSQL wording from the panel: the slot exists but can never
        // deliver its WAL again. Retrying hot-loops; the remedy is a fresh baseline.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ERROR: can no longer get changes from replication slot \"jync_17\" "
                        + "详细: This slot has never previously reserved WAL, or has been invalidated.")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void kingbaseUnresolvablePublicationParksAsPurged() {
        // A KingbaseES syslogical_output slot created before its publication cannot resolve
        // a publication created later. Recreating it does not repair the slot; the consumer
        // wraps the failure with the PG cdc purge sentinel (release slot + rebuild baseline)
        // so the project parks instead of reconnecting forever.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ERROR: publication \"jync_pub_1\" does not exist — PG cdc purge:"
                        + " KingbaseES syslogical_output slot 'jync_1' cannot resolve"
                        + " publication 'jync_pub_1'; release the replication slot and"
                        + " rebuild the baseline")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void pgReplicaIdentityDecodeErrorParksInsteadOfReconnectingForever() {
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ERROR: cannot update table \"orders\" because it does not have a replica"
                        + " identity and publishes updates", "55000")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ERROR: cannot delete from table \"orders\" because it does not have a replica"
                        + " identity and publishes deletes", "55000")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
    }

    @Test
    void serverIdConflictClassified() {
        assertThat(CdcFailureClassifier.classify(new IOException(
                "A fatal error occurred while trying to connect as a slave: "
                        + "A slave with the same server_uuid/server_id as this slave has connected to the master")))
                .isEqualTo(CdcFailureClassifier.Kind.SERVER_ID_CONFLICT);
    }

    @Test
    void authFailureClassified() {
        assertThat(CdcFailureClassifier.classify(
                new AuthenticationException("Access denied for user 'repl'@'10.0.0.2'")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
    }

    @Test
    void oversizedPacketWrappedInConnectionExceptionStillParks() {
        java.sql.SQLException packet = new java.sql.SQLException(
                "WRITE failed for batch: Packet for query is too large (16MB > max_allowed_packet)",
                "08S01", 9999);
        RuntimeException wrapped = new RuntimeException(
                "Communications link failure", packet);
        assertThat(CdcFailureClassifier.classify(wrapped))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSACTION_TOO_LARGE);
    }

    @Test
    void aTransactionOverTheBufferCapParksInsteadOfRetrying() {
        // 重连必然重放同一个事务、再次超限；退避热循环只会把停机拖成 OOM 反复。
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                CdcTransactionBudget.TOO_LARGE_MARKER + ": 1000001 row(s), about 300 byte(s)"
                        + " buffered for one source transaction (limits: 1000000 rows,"
                        + " unlimited bytes).")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSACTION_TOO_LARGE);
    }

    @Test
    void anUnencodableOrOversizeKafkaRecordParksInsteadOfReplaying() {
        // Both failures are deterministic: the same row is re-encoded and re-sent on every
        // replay, so backoff would loop forever. Park the project with the cause instead.
        assertThat(CdcFailureClassifier.classify(new IllegalArgumentException(
                "Kafka event cannot encode a value of type java.sql.Clob")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSACTION_TOO_LARGE);
        assertThat(CdcFailureClassifier.classify(
                new org.apache.kafka.common.errors.RecordTooLargeException(
                        "The message is 2097152 bytes when serialized")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSACTION_TOO_LARGE);
    }

    @Test
    void aRocketMqSizeOverMaxParksInsteadOfReconnectingForever() {
        // The single-target RocketMQ CDC path wraps the broker refusal in a SQLException;
        // without this rule the consumer retries a message that can never fit, forever.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "RocketMQ send failed",
                new org.apache.rocketmq.client.exception.MQClientException(
                        "the message size over max value, 4194304", null))))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSACTION_TOO_LARGE);
    }

    @Test
    void xaOrderingViolationIsFatalNotTransient() {
        // 源端在 XA 分支准备期间提交了别的被跟踪事务/分支交错:重连只会重放同一段流、
        // 再次命中同一处,退避热重连毫无意义。必须一次性停机等人处置(改用轮询或让
        // 源端串行提交 XA 分支)。
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                "Unsupported XA transaction ordering: a transaction committed while branch"
                        + " 'branchA' was prepared. Jync only supports serial two-phase XA")))
                .isEqualTo(CdcFailureClassifier.Kind.XA_ORDERING);
    }

    @Test
    void aBinlogImageWithAStaleLayoutParksForARebaseline() {
        // 行镜像按位置解码:列布局已对不上时重连只会把同样的镜像又写进错列。
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                CdcSchemaDrift.MARKER + ": table app.orders has 3 columns in the binlog"
                        + " image but 2 in the current schema; re-baseline the project")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_DRIFT);
    }

    // —— 裁定 R3a:MySQL 8.0 GTID 续传被拒的新措辞必须归入 PURGED(致命,等人重建基线),
    // 否则按 TRANSIENT 无限重连,且撞上 R3b 前的 onConnect 清零就是 1s 热循环。——

    @Test
    void mysql8GtidPurgeWordingClassified() {
        // 8.0.46 服务器原文(IT purge 场景实测捕获)
        assertThat(CdcFailureClassifier.classify(new IOException(
                "Cannot replicate because the source purged required binary logs. Replicate"
                        + " the missing transactions from elsewhere, or provision a new replica"
                        + " from a more recent backup.")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        // 两个片段各自独立命中(措辞后半句变化时仍有兜底)
        assertThat(CdcFailureClassifier.classify(new IOException(
                "the source purged required binary logs")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(new IOException(
                "Replicate the missing transactions from elsewhere")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void mysql8PurgeWordingFoundInCauseChain() {
        // 链路遍历语义原样保留:新措辞包在两层原因链里也必须被找到
        RuntimeException wrapper = new RuntimeException("connect failed",
                new IOException("stream ended", new IOException(
                        "Cannot replicate because the source purged required binary logs.")));
        assertThat(CdcFailureClassifier.classify(wrapper))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void nestedCauseFound() {
        RuntimeException wrapper = new RuntimeException("connect failed",
                new IOException("stream ended", new IOException("errno: 1236 purged")));
        assertThat(CdcFailureClassifier.classify(wrapper))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void oracleCodesClassify() {
        // v1.6.0 LogMiner ORA codes — scanned after the MySQL path so binlog semantics
        // stay byte-identical.
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-01291: missing logfile")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-00310: archived log contains sequence 42; expected 43")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-00308: cannot open archived log '/u01/...'")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-01031: insufficient privileges")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        // ORA-65040: mining session started in the wrong container (CDB vs PDB). Same
        // connection will never succeed — park it, don't hot-loop.
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-65040: operation not allowed in this container")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        // describe() preserves the ORA code verbatim for UI display.
        assertThat(CdcFailureClassifier.describe(
                new java.sql.SQLException("ORA-01291: missing logfile"))).contains("ORA-01291");
    }

    // —— P2-5 / P2-13:Oracle 错误码分类补齐与命名理顺 ——

    @Test
    void ora01403NoDataFoundClassifiesAsPurged() {
        // DBMS_LOGMNR.START_LOG_MNR 在「请求的 SCN 区间没有任何 redo 覆盖」时抛
        // ORA-01403(而非 01291)——日志已被回收,重试对同一空区间永远失败,处置与
        // PURGED 相同:park 等人重建基线。当前实现落到 TRANSIENT 热循环,这是 bug。
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-01403: no data found")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void logMinerSessionNoCoveringRedoWrappersClassifyAsPurged() {
        // LogMinerSession throws these before START_LOGMNR, so no ORA code is attached.
        // Retrying the same SCN range can never find redo that is gone.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "No archived or online redo logs cover SCN 7095423; the source may not be"
                        + " in ARCHIVELOG mode or logs were purged")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                "No archived log or CURRENT redo covers the baseline anchor SCN 7095423"
                        + " — the archive chain has a gap")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                "The full load finished at SCN 7095423 but the oldest redo still on the"
                        + " source now starts at SCN 7096000 — the archive stream was purged"
                        + " while the baseline ran")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void ora01284UnopenableArchivedLogClassifiesAsPurged() {
        // V$ARCHIVED_LOG 保留着已被 RMAN 删除(DELETED=YES)或磁盘上已不可访问的归档行。
        // 按 NEXT_CHANGE# 选中就说明它带着锚点之后、必须重放的变更;ADD_LOGFILE 抛
        // ORA-01284,而重试面对的是同一份文件列表、同一次失败。归 TRANSIENT 会让项目
        // 无限退避重试却永远追不上;按 PURGED park 才是可执行的处置(重建基线)。
        // 与已归 PURGED 的 ORA-00308 "cannot open archived log" 同类。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ORA-01284: file /u01/app/oracle/fast_recovery_area/ORCL/archivelog/"
                        + "1_42_1_1.log cannot be opened")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void ora01466ClassifiesAsSchemaConflict() {
        // ORA-01466 "table definition has changed" = 挖掘期撞上在途 DDL。它从来不是
        // 认证问题——归到 AUTH_FAILURE 会把 DBA 引向查凭据的错误方向。独立 Kind。
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException(
                        "ORA-01466: unable to read data - table definition has changed")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
    }

    @Test
    void anUndecodableCompressedBinlogTransactionIsNotATransientReconnect() {
        // The event keeps its position, so every reconnect hits the same unsupported
        // payload. Retrying is pointless: disable compression / upgrade Jync.
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                "unsupported binlog transaction compression type 1; disable"
                        + " binlog_transaction_compression or upgrade Jync")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                "compressed binlog transaction payload could not be decoded; the stream"
                        + " cannot skip it without losing rows")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        assertThat(CdcFailureClassifier.classify(new IllegalStateException(
                "binlog row image has 2 of 5 columns; binlog_row_image must be FULL"
                        + " (MINIMAL/NOBLOB cannot be applied without losing changes)")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
    }

    @Test
    void ora65040ClassifiesAsAuthFailure() {
        // P0-2:ORA-65040 "operation not allowed from within a pluggable database" 在
        // LogMiner 语境 = 在 PDB 连接上 START_LOGMNR —— 账号/配置问题(需要 CDB$ROOT
        // 公共挖掘账号),重试永不自愈。归 AUTH_FAILURE park 等人,文案指向挖掘账号。
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-65040: operation not allowed from within"
                        + " a pluggable database")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
    }

    @Test
    void ora01555AndOra00060StayTransient() {
        // 守护:01555(快照过旧——新挖掘会话拿新快照可恢复)与 00060(死锁)的重试
        // 语义是刻意设计,归 TRANSIENT 退避重试;谁也不许"顺手"park 它们。
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-01555: snapshot too old: rollback segment"
                        + " number 12 with name \"_SYSSMU12$\" too small")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
        assertThat(CdcFailureClassifier.classify(
                new java.sql.SQLException("ORA-00060: deadlock detected while waiting"
                        + " for resource")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
    }

    @Test
    void everythingElseTransient() {
        assertThat(CdcFailureClassifier.classify(new IOException("Connection reset")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
        assertThat(CdcFailureClassifier.classify(new IllegalStateException("no message at all")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
    }

    @Test
    void describeTruncatesAndReachesRootCause() {
        String longMessage = "x".repeat(900);
        String described = CdcFailureClassifier.describe(
                new RuntimeException("outer", new IOException(longMessage)));
        assertThat(described).contains("x".repeat(10));
        assertThat(described.length()).isLessThanOrEqualTo(520); // 500 + 省略标记
    }

    // —— PURGED 详情:把锚点 SCN 与源端最早可用 redo 一并写进错误文本 ——
    // 用户在现场只看到 "PURGED: ORA-01291: 缺少日志文件",没有任何线索说明缺的是哪个
    // SCN 区间、源端还剩多旧的日志。这两个数字就是判断"能不能重试"的全部依据。

    @Test
    void purgedDetailNamesTheResumeAnchorAndTheOldestRedoStillOnTheSource() {
        String detail = CdcFailureClassifier.withPurgeHint(
                "PURGED: ORA-01291: missing logfile", 7_095_423L, 7_106_400L);

        assertThat(detail)
                .startsWith("PURGED: ORA-01291: missing logfile")
                .contains("resume SCN 7095423")
                .contains("oldest continuous redo starts at SCN 7106400")
                .contains("rebuild the baseline");
    }

    @Test
    void purgedHintNamesAGapWhenTheFloorIsOlderThanTheResumePoint() {
        // The V$ARCHIVED_LOG floor can be older than the anchor while a file in the range
        // was deleted (or a thread/incarnation is missing). Telling the operator to raise
        // retention would not fix a gap; the hint must name continuity instead.
        String detail = CdcFailureClassifier.withPurgeHint(
                "PURGED: ORA-01291: missing logfile", 7_106_400L, 7_095_423L);

        assertThat(detail)
                .contains("resume SCN 7106400")
                .contains("oldest continuous redo starts at SCN 7095423")
                .contains("a log file needed between the mining start and now is missing")
                .contains("V$ARCHIVED_LOG")
                .contains("rebuild the baseline");
    }

    @Test
    void purgedHintOmitsTheSourceFloorWhenTheProbeCouldNotReadIt() {
        String detail = CdcFailureClassifier.withPurgeHint(
                "PURGED: ORA-01291: missing logfile", 7_095_423L, null);

        assertThat(detail)
                .contains("resume SCN 7095423")
                .doesNotContain("oldest continuous redo")
                .contains("rebuild the baseline");
    }

    @Test
    void purgedHintNamesTheMiningFloorWhenAnOpenTransactionStartedBeforeARetainedLog() {
        String detail = CdcFailureClassifier.withPurgeHint(
                "PURGED: ORA-01291: missing logfile", 7_106_400L, 7_100_000L, 7_101_000L);

        assertThat(detail)
                .contains("resume SCN 7106400")
                .contains("mining start SCN 7100000 (open transaction/resume floor)")
                .contains("oldest continuous redo starts at SCN 7101000")
                .contains("open-transaction/resume floor is gone")
                .contains("rebuild the baseline");
    }

    @Test
    void purgedHintWithoutAnyScnLeavesTheDetailUntouched() {
        assertThat(CdcFailureClassifier.withPurgeHint("PURGED: ORA-01291", null, null))
                .isEqualTo("PURGED: ORA-01291");
    }

    @Test
    void backoffDoublesAndCaps() {
        CdcReconnectBackoff backoff = new CdcReconnectBackoff(1000L, 60_000L);
        assertThat(backoff.nextDelayMs()).isEqualTo(1000L);
        assertThat(backoff.nextDelayMs()).isEqualTo(2000L);
        assertThat(backoff.nextDelayMs()).isEqualTo(4000L);
        for (int i = 0; i < 20; i++) {
            assertThat(backoff.nextDelayMs()).isLessThanOrEqualTo(60_000L);
        }
        backoff.reset();
        assertThat(backoff.nextDelayMs()).isEqualTo(1000L);
    }

    @Test
    void backoffResetRequiresDemonstratedDwell() {
        // 裁定 R3b:立即断开(存活 0ms)绝不许把退避清零;只有连接真正活过阈值才清
        assertThat(CdcConsumer.shouldResetBackoff(0L)).isFalse();
        assertThat(CdcConsumer.shouldResetBackoff(1L)).isFalse();
        assertThat(CdcConsumer.shouldResetBackoff(
                CdcConsumer.MIN_BACKOFF_RESET_DWELL_MS - 1)).isFalse();
        assertThat(CdcConsumer.shouldResetBackoff(
                CdcConsumer.MIN_BACKOFF_RESET_DWELL_MS)).isTrue();
        assertThat(CdcConsumer.shouldResetBackoff(
                CdcConsumer.MIN_BACKOFF_RESET_DWELL_MS * 10)).isTrue();
    }

    // —— P1-2:PG / SQL Server 失败特征。分类错误的代价是双向的:认证/权限类被归
    // TRANSIENT → 对着永远不会成功的凭据热循环重连;资源耗尽类(连接数满)被归
    // AUTH_FAILURE → 一次抖动把项目 park 进 ERROR 等人救。——

    @Test
    void pgSqlStateAuthClassified() {
        // SQLSTATE 28* = invalid_authorization(28P01 密码错;28000 也是 SQL Server
        // 18456 的状态类);42501 = insufficient_privilege。重试永远无意义。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "FATAL: password authentication failed for user \"jync\"", "28P01")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ERROR: permission denied for table orders", "42501")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
    }

    @Test
    void pgAuthMessageClassifiedWithoutSqlState() {
        // 驱动/包装层可能丢 SQLState — 消息特征兜底。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "FATAL: password authentication failed for user \"jync\"")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "FATAL: no pg_hba.conf entry for host \"10.0.0.2\", user \"jync\"")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
    }

    @Test
    void pgConnectionExhaustionStaysTransient() {
        // 53300 too_many_connections / 57P03 cannot_connect_now:退避重试有意义,
        // 绝不许 park。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "FATAL: sorry, too many clients already", "53300")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "FATAL: the database system is starting up", "57P03")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
    }

    @Test
    void pgSlotExhaustionParks() {
        // max_replication_slots 满:重试永远无意义,等人清 slot — park。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ERROR: maximum number of logical replication slots has been reached")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
    }

    @Test
    void everyYStreamBlockedConditionParksInsteadOfRetrying() {
        // 这几种都是"重连还是同一堵墙":分块 LOB 行、32 个服务上限、缺表级补充日志、
        // 续放位点已超出日志保留、服务被外部替换。退避热重连只会把停机拖长,
        // 必须一次性停到 ERROR 等人处置。
        for (String detail : java.util.List.of(
                "the transaction contains chunked LOB rows that cannot be assembled",
                "the source already runs 32 YStream services (maximum)",
                "table APP.ORDERS has no table-level supplemental logging",
                "the recover position is outside the retained log",
                "the YStream service was replaced outside Jync")) {
            assertThat(CdcFailureClassifier.classify(YStreamFatalException.blocked(detail)))
                    .as("detail: %s", detail)
                    .isEqualTo(CdcFailureClassifier.Kind.YSTREAM_BLOCKED);
        }
    }

    @Test
    void aYStreamNetworkFailureStillRetries() {
        // 只有带标记的"墙"才 park;同一条流上的网络中断照旧退避重连。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "An I/O error occurred while sending to the backend")))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
    }

    @Test
    void sqlServerLoginAndPermissionDeniedPark() {
        // 18456 login failed(mssql-jdbc 给 SQLState 28000)/ 229,230 权限拒绝。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "Login failed for user 'jync_cdc'.", "28000", 18456)))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "The SELECT permission was denied on the object"
                        + " 'fn_cdc_get_all_changes_dbo_orders_CT'")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
    }

    @Test
    void oracleCredentialAndAccountFailuresParkAsAuthFailure() {
        // ORA-01017(用户名/口令无效)、ORA-28000(账户被锁)、ORA-28001(口令过期)都不是
        // 「换一次连接就会好」的问题。Oracle 驱动给它们的 SQLState 是 72000,落不进 28*
        // 分支;不补消息匹配就归 TRANSIENT,消费者会无限退避重连、永不进入 ERROR,
        // 运维只能在日志里猜。与 MySQL access denied / SQL Server login failed 同类。
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ORA-01017: invalid username/password; logon denied")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ORA-28000: the account is locked")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ORA-28001: the password has expired")))
                .isEqualTo(CdcFailureClassifier.Kind.AUTH_FAILURE);
    }

    @Test
    void transientOracleErrorWinsOverTheArchiveWrapper() {
        // A dropped connection during ADD_LOGFILE is wrapped with the archive wording;
        // it must retry, not park as PURGED.
        java.sql.SQLException wrapped = new java.sql.SQLException(
                "LogMiner cannot add archive file '/arch/1.log' (missing, deleted or not"
                        + " locally accessible on the source)",
                new java.sql.SQLException("ORA-03113: end-of-file on communication channel"));
        assertThat(CdcFailureClassifier.classify(wrapped))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "LogMiner cannot read open transactions before advancing",
                new java.sql.SQLException("ORA-01555: snapshot too old"))))
                .isEqualTo(CdcFailureClassifier.Kind.TRANSIENT);
    }

    @Test
    void describeKeepsTheOuterWrapperContext() {
        java.sql.SQLException wrapped = new java.sql.SQLException(
                "LogMiner cannot add archive file '/arch/1.log'",
                new java.sql.SQLException("ORA-00308: cannot open archived log"));
        assertThat(CdcFailureClassifier.describe(wrapped))
                .contains("LogMiner cannot add archive file '/arch/1.log'")
                .contains("ORA-00308");
    }

    @Test
    void aBinaryBindFormatFailureDescribesTheGaussDbRemedy() {
        String described = CdcFailureClassifier.describe(new java.sql.SQLException(
                "ERROR: incorrect binary data format in bind parameter 1"));

        assertThat(described)
                .startsWith("ERROR: incorrect binary data format in bind parameter 1")
                .contains("batchMode=off");
    }

    @Test
    void ourMissingArchiveFileWrapperIsPurgedNotTransient() {
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "LogMiner cannot add archive file 'D:/APP/ADMIN/ARC_1_1042222.ARC'"
                        + " (missing, deleted or not locally accessible on the source)")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "DM LogMiner cannot start mining at SCN 100 (archive chain gap between the"
                        + " resume point and SCN 200; check V$ARCHIVED_LOG continuity, thread"
                        + " and archive destination): [-2801] error")))
                .as("DM errors are numeric/Chinese; classify our archive-gap wrapper")
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void pgPermanentConfigurationWallsParkInsteadOfRetryingForever() {
        // Existing slot fixed to another plugin, foreign-database slot name collision,
        // unsupported plugin/product combination, and missing selected table/list are all
        // configuration errors: reconnect/backoff cannot change them.
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "PG cdc: replication slot 'jync_1' was created with plugin 'test_decoding',"
                        + " but this project now configures 'pgoutput'. Rebuild the baseline"
                        + " to switch the slot plugin.")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "PG cdc: replication slot 'jync_1' already exists on this server but does"
                        + " not belong to the current database (slot names are cluster-wide)")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "pgoutput CDC is only supported on a native PostgreSQL source; this"
                        + " connection is openGauss")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "binary logical decoding needs a publication; configuring"
                        + " \"jync_pub_1\" failed (relation does not exist)")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
        assertThat(CdcFailureClassifier.classify(new java.sql.SQLException(
                "ERROR: could not access file \"test_decoding\": No such file or directory")))
                .isEqualTo(CdcFailureClassifier.Kind.SCHEMA_CONFLICT);
    }

    @Test
    void sqlStateClass08CountsAsTargetConnectivity() {
        java.sql.SQLException pg = new java.sql.SQLException(
                "An I/O error occurred while sending to the backend.", "08006");
        java.sql.SQLException mssql = new java.sql.SQLException(
                "TCP Provider: An existing connection was forcibly closed", "08S01");
        assertThat(CdcFailureClassifier.isTargetConnectivity(pg)).isTrue();
        assertThat(CdcFailureClassifier.isTargetConnectivity(mssql)).isTrue();
        assertThat(CdcFailureClassifier.isTargetConnectivity(
                new java.sql.SQLException("Data too long for column", "22001"))).isFalse();
    }
}
