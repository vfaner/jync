package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.SimpleTransactionStatus;

import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.repository.CdcPositionRepository;

/**
 * P1-3:位点单调性保护。位点回退的代价是「重放窗口错乱」:崩溃重启后从更老的位点
 * 重拉固然被幂等吸收,但若回退发生在 slot/位点已落定之后(PG rollback 边界、双写
 * 者竞态),记录的位点就不再描述目标端真实状态。三套 advance 都必须:前进→保存,
 * 回退/等值→WARN+拒绝保存。未知格式宁可放行(误拒会卡死位点推进=真丢数据,
 * 放行最多是一次幂等重放)。
 */
class CdcPositionStoreTest {

    private CdcPositionRepository repository;
    private CdcPositionStore store;
    private CdcPosition position;

    @BeforeEach
    void setUp() {
        repository = mock(CdcPositionRepository.class);
        // Interval 0: these tests pin the monotonicity and layout contracts, not the
        // persistence throttle — every accepted advance must reach the repository here.
        store = new CdcPositionStore(repository, 0L, System::currentTimeMillis);
        position = new CdcPosition();
        position.setProjectId(1L);
        when(repository.findByProjectId(1L)).thenReturn(Optional.of(position));
    }

    // —— compareLsn:PG "0/16B3748"(高/低两段 hex)与 SQLServer "0x..."(定长 hex)——

    @Test
    void compareLsnHandlesPgHighLowFormat() {
        assertThat(CdcPositionStore.compareLsn("0/16B3748", "0/16B3740")).isPositive();
        assertThat(CdcPositionStore.compareLsn("0/16B3740", "0/16B3748")).isNegative();
        assertThat(CdcPositionStore.compareLsn("0/16B3748", "0/16B3748")).isZero();
        // 高位段压过低位段:1/0 > 0/FFFFFFFF。
        assertThat(CdcPositionStore.compareLsn("1/0", "0/FFFFFFFF")).isPositive();
        // 大小写不敏感(hex 数值语义)。
        assertThat(CdcPositionStore.compareLsn("0/16b3748", "0/16B3748")).isZero();
    }

    @Test
    void compareLsnHandlesSqlServerHexFormat() {
        assertThat(CdcPositionStore.compareLsn(
                "0x0000002857ae0258000b", "0x0000002857ae0258000a")).isPositive();
        assertThat(CdcPositionStore.compareLsn(
                "0x0000002857ae0258000A", "0x0000002857ae0258000b")).isNegative();
        assertThat(CdcPositionStore.compareLsn(
                "0x0000002857ae0258000a", "0x0000002857ae0258000a")).isZero();
        // 长度不同(不同来源手写值)也按数值比较,不按字符串长度。
        assertThat(CdcPositionStore.compareLsn("0xFF", "0x100")).isNegative();
    }

    @Test
    void compareLsnHandlesThePackedYStreamFormByItsFixedWidth() {
        // YStream 位点是定长打包 hex,写序与字典序一致,所以这里只需按文本比。
        String earlier = YStreamPositionCodec.encode(
                new YStreamPositionCodec.YStreamPosition(10L, 0, 100L, 0, 1));
        String later = YStreamPositionCodec.encode(
                new YStreamPositionCodec.YStreamPosition(10L, 0, 100L, 0, 2));
        assertThat(CdcPositionStore.compareLsn(later, earlier)).isPositive();
        assertThat(CdcPositionStore.compareLsn(earlier, later)).isNegative();
        assertThat(CdcPositionStore.compareLsn(earlier, earlier)).isZero();
    }

    @Test
    void compareLsnOnUnknownFormatIsConservative() {
        // null 参与、无法解析的格式:不给出「回退」结论(误拒会卡死位点推进)。
        assertThat(CdcPositionStore.compareLsn(null, "0/1")).isZero();
        assertThat(CdcPositionStore.compareLsn("0/1", null)).isZero();
        assertThat(CdcPositionStore.compareLsn("garbage", "nonsense")).isZero();
    }

    @Test
    void lsnDistanceLabelReportsTheReplayGap() {
        assertThat(CdcPositionStore.lsnDistanceLabel(
                "1B2C/6CCE0E10", "1B3E/DF8BCDE8")).contains("GiB");
        assertThat(CdcPositionStore.lsnDistanceLabel("0/100", "0/300")).isEqualTo("512 B");
        assertThat(CdcPositionStore.lsnDistanceLabel("garbage", "0/300")).isNull();
    }

    // —— advanceLsn:回退拒绝,前进保存 ——

    @Test
    void lsnRewindIsRejectedAndForwardIsSaved() {
        position.setLsn("0/200");

        store.advanceLsn(1L, "0/100");
        verify(repository, never()).save(any());

        store.advanceLsn(1L, "0/200"); // 等值:已是该值,无需保存
        verify(repository, never()).save(any());

        store.advanceLsn(1L, "0/300");
        verify(repository).save(position);
        assertThat(position.getLsn()).isEqualTo("0/300");
    }

    @Test
    void lsnAdvanceFromNullAlwaysSaves() {
        position.setLsn(null);
        store.advanceLsn(1L, "0/100");
        verify(repository).save(position);
        assertThat(position.getLsn()).isEqualTo("0/100");
    }

    // —— advanceScn:数值比较,回退拒绝 ——

    @Test
    void scnRewindIsRejectedAndForwardIsSaved() {
        position.setScn(100L);

        store.advanceScn(1L, 90L);
        verify(repository, never()).save(any());

        store.advanceScn(1L, 100L);
        verify(repository, never()).save(any());

        store.advanceScn(1L, 101L);
        verify(repository).save(position);
        assertThat(position.getScn()).isEqualTo(101L);
    }

    // —— advance(binlog):同文件比 pos,跨文件比文件名数值段 ——

    @Test
    void aGtidResumeAcceptsALowerBinlogNumberAfterFailover() {
        // GTID resume ignores file/pos. A failover to a primary whose files start lower
        // must still advance, or file, pos AND gtid freeze and the next restart resumes
        // from a stale GTID set (eventually PURGED) while the target is current.
        position.setBinlogFile("mysql-bin.000042");
        position.setBinlogPos(100L);
        position.setGtidSet("uuid:1-10");

        store.advance(1L, "mysql-bin.000001", 500L, "uuid:1-11");

        verify(repository).save(position);
        assertThat(position.getBinlogFile()).isEqualTo("mysql-bin.000001");
        assertThat(position.getBinlogPos()).isEqualTo(500L);
        assertThat(position.getGtidSet()).isEqualTo("uuid:1-11");
    }

    @Test
    void binlogRewindWithinSameFileIsRejected() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(4711L);

        store.advance(1L, "mysql-bin.000007", 4000L, null);
        verify(repository, never()).save(any());

        store.advance(1L, "mysql-bin.000007", 5000L, null);
        verify(repository).save(position);
        assertThat(position.getBinlogPos()).isEqualTo(5000L);
    }

    @Test
    void binlogFileNumericOrderDecidesAcrossFiles() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(4711L);

        // 老文件的高 pos 也是回退。
        store.advance(1L, "mysql-bin.000006", 99999L, null);
        verify(repository, never()).save(any());

        // 新文件的低 pos 是前进。
        store.advance(1L, "mysql-bin.000008", 4L, null);
        verify(repository).save(position);
        assertThat(position.getBinlogFile()).isEqualTo("mysql-bin.000008");
    }

    @Test
    void unparseableBinlogFilePassesThrough() {
        position.setBinlogFile("weird-name");
        position.setBinlogPos(10L);

        // 提不出数值段:放行保存(误拒会卡死位点推进)。
        store.advance(1L, "other-weird", 5L, null);
        verify(repository).save(position);
        assertThat(position.getBinlogFile()).isEqualTo("other-weird");
    }

    @Test
    void gtidSetStillUpdatesOnForwardAdvance() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(4711L);

        store.advance(1L, "mysql-bin.000007", 5000L, "uuid:1-90");
        verify(repository).save(position);
        assertThat(position.getGtidSet()).isEqualTo("uuid:1-90");
    }

    @Test
    void gtidSetUpdatesAtTheSameBinlogAnchor() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(4711L);
        position.setGtidSet("uuid:1-10");

        store.advance(1L, "mysql-bin.000007", 4711L, "uuid:1-11");

        verify(repository).save(position);
        assertThat(position.getGtidSet()).isEqualTo("uuid:1-11");
    }

    @Test
    void aStaleGtidSetDoesNotOverwriteANewerOneAtTheSameAnchor() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(4711L);
        String uuid = "11111111-1111-1111-1111-111111111111";
        position.setGtidSet(uuid + ":1-11");

        store.advance(1L, "mysql-bin.000007", 4711L, uuid + ":1-10");

        verify(repository, never()).save(any());
        assertThat(position.getGtidSet()).isEqualTo(uuid + ":1-11");
    }

    // —— 列布局签名:位点必须带上「本事务按什么列序解码」,重启才能发现 DDL 漂移 ——

    private static String signature(char fill) {
        return String.valueOf(fill).repeat(CdcPositionStore.LAYOUT_SIGNATURE_CHARS);
    }

    @Test
    void layoutSignaturesRoundTripThroughAnyIdentifierCharacter() {
        Map<String, String> layouts = new LinkedHashMap<>();
        layouts.put("app.orders", signature('a'));
        layouts.put("schema:odd.表.名", signature('b'));

        String encoded = CdcPositionStore.encodeLayoutSignatures(layouts);

        assertThat(CdcPositionStore.decodeLayoutSignatures(encoded)).isEqualTo(layouts);
    }

    @Test
    void corruptLayoutTextDecodesToWhatIsStillReadable() {
        String encoded = CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", signature('a')));
        assertThat(CdcPositionStore.decodeLayoutSignatures(encoded + "junk"))
                .containsEntry("app.orders", signature('a'));
        assertThat(CdcPositionStore.decodeLayoutSignatures("not-a-layout:text")).isEmpty();
        assertThat(CdcPositionStore.decodeLayoutSignatures(null)).isEmpty();
    }

    @Test
    void anOverlongCorruptKeyLengthDoesNotBreakLayoutDecoding() {
        // A corrupt length near Integer.MAX_VALUE used to overflow the offset arithmetic and
        // throw StringIndexOutOfBoundsException out of every position read that touched the
        // stored column. The decoder's contract is "keep what is readable", so the bad tail
        // must be ignored and the readable prefix kept.
        String encoded = CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", signature('a')));
        assertThat(CdcPositionStore.decodeLayoutSignatures(encoded + "2147483647:x"))
                .containsEntry("app.orders", signature('a'));
        assertThat(CdcPositionStore.decodeLayoutSignatures("2147483647:x")).isEmpty();
    }

    @Test
    void advanceMergesNewLayoutsAndKeepsTheOtherTables() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);
        position.setSchemaSignatures(CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", signature('a'))));

        store.advance(1L, "mysql-bin.000007", 200L, null,
                Map.of("app.items", signature('b')));

        assertThat(CdcPositionStore.decodeLayoutSignatures(position.getSchemaSignatures()))
                .containsEntry("app.orders", signature('a'))
                .containsEntry("app.items", signature('b'));
    }

    @Test
    void aDdlAdvanceDropsLayoutsItCanNoLongerVouchFor() {
        // DDL 的目标表未知:未在本事务出现的表,其记录布局可能已经作废。保留它会让
        // 重启把一个已经流过的 DDL 误判成漂移。
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);
        position.setSchemaSignatures(CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", signature('a'))));

        store.advance(1L, "mysql-bin.000007", 200L, null,
                Map.of("app.items", signature('b')), true);

        assertThat(CdcPositionStore.decodeLayoutSignatures(position.getSchemaSignatures()))
                .containsOnlyKeys("app.items");
    }

    @Test
    void aLayoutResetAtTheSameAnchorIsStillRecorded() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(200L);
        position.setSchemaSignatures(CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", signature('a'))));

        store.advance(1L, "mysql-bin.000007", 200L, null,
                Map.of("app.items", signature('b')), true);

        assertThat(CdcPositionStore.decodeLayoutSignatures(position.getSchemaSignatures()))
                .containsOnlyKeys("app.items");
        verify(repository).save(position);
    }

    @Test
    void aRejectedRewindDoesNotRecordLayouts() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(500L);

        store.advance(1L, "mysql-bin.000007", 400L, null,
                Map.of("app.orders", signature('a')));

        verify(repository, never()).save(any());
        assertThat(position.getSchemaSignatures()).isNull();
    }

    @Test
    void aBaselineStartForgetsTheLayoutsOfTheInterruptedRun() {
        position.setSchemaSignatures(CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", signature('a'))));

        store.recordBaselineStart(1L, "mysql-bin.000008", 4L, null, 612001L);

        assertThat(position.getSchemaSignatures()).isNull();
    }

    @Test
    void aBaselineStartKeepsTheProjectionSignatureUntilTheBaselineCompletes() {
        // The signature describes the keys that are in Redis NOW. A baseline that has only
        // just anchored has not rewritten them yet, so dropping the signature here loses the
        // only record of their type if the load then fails or is stopped — and the next
        // value-format change reaches the keys unannounced. A completed cache baseline
        // replaces the signature with the contract it actually wrote.
        position.setProjectionSignature("JSON|jync:1:");

        store.recordBaselineStart(1L, "mysql-bin.000008", 4L, null, 612001L);

        assertThat(position.getProjectionSignature()).isEqualTo("JSON|jync:1:");
        assertThat(position.isBaselineDone()).isFalse();
    }

    @Test
    void aTargetSwitchClearsTheAnchorButKeepsTheProjectionSignature() {
        // A kind switch (Redis <-> database) replaces the destination: the anchor and the
        // column layouts describe a target this project no longer writes to. The projection
        // signature does not — it describes the keys this project wrote into Redis, and the
        // switch leaves them untouched. Keeping it is what lets start refuse a value-format
        // change made during a Redis -> JDBC -> Redis round trip instead of answering
        // WRONGTYPE from the baseline.
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(900L);
        position.setGtidSet("uuid:1-5");
        position.setServerId(612001L);
        position.setScn(42L);
        position.setLsn("0/16B3748");
        position.setSchemaSignatures(CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", signature('a'))));
        position.setProjectionSignature("HASH|jync:1:");
        position.setBaselineDone(true);

        store.resetAnchorKeepingProjectionSignature(1L);

        assertThat(position.getBinlogFile()).isNull();
        assertThat(position.getBinlogPos()).isNull();
        assertThat(position.getGtidSet()).isNull();
        assertThat(position.getServerId()).isNull();
        assertThat(position.getScn()).isNull();
        assertThat(position.getLsn()).isNull();
        assertThat(position.getSchemaSignatures()).isNull();
        assertThat(position.isBaselineDone()).isFalse();
        assertThat(position.getProjectionSignature()).isEqualTo("HASH|jync:1:");
        verify(repository).save(position);
    }

    @Test
    void aDatabaseBaselineDoesNotEraseTheRedisContract() {
        // A JDBC baseline never touches Redis, so the contract of the keys still sitting in
        // the cache remains true. Clearing it on completion is how a former Redis project
        // lost the guard after one JDBC run.
        position.setProjectionSignature("HASH|jync:1:");

        store.markBaselineDone(1L);

        assertThat(position.isBaselineDone()).isTrue();
        assertThat(position.getProjectionSignature()).isEqualTo("HASH|jync:1:");
    }

    @Test
    void resettingAMissingPositionRowIsANoOp() {
        when(repository.findByProjectId(2L)).thenReturn(Optional.empty());

        store.resetAnchorKeepingProjectionSignature(2L); // must not throw

        verify(repository, never()).save(any());
    }

    // —— 位点落库节流:一笔已提交的源事务不再各自换一次 H2 写 ——

    /** A store that may persist at most once per simulated second. */
    private CdcPositionStore throttled(AtomicLong now) {
        return new CdcPositionStore(repository, 1_000L, now::get);
    }

    @Test
    void aBurstOfAdvancesWritesThePositionOncePerInterval() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setScn(100L);

        throttled.advanceScn(1L, 101L);
        throttled.advanceScn(1L, 102L);
        throttled.advanceScn(1L, 103L);
        verify(repository, never()).save(any());

        now.addAndGet(1_000L);
        throttled.advanceScn(1L, 104L);

        verify(repository).save(position);
        assertThat(position.getScn()).isEqualTo(104L);
    }

    @Test
    void findShowsTheBufferedPositionBeforeItIsPersisted() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);

        throttled.advanceScn(1L, 150L);

        assertThat(throttled.find(1L).orElseThrow().getScn()).isEqualTo(150L);
        assertThat(position.getScn()).isNull();        // the row itself is untouched
        verify(repository, never()).save(any());
    }

    @Test
    void flushPersistsTheBufferedPositionAtTheCycleBoundary() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);

        throttled.advanceScn(1L, 140L);
        throttled.flush(1L);

        assertThat(position.getScn()).isEqualTo(140L);
        verify(repository, times(1)).save(any());

        throttled.flush(1L);                           // nothing buffered any more
        verify(repository, times(1)).save(any());
    }

    @Test
    void aRewindInsideTheBufferIsStillRejected() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setScn(100L);

        throttled.advanceScn(1L, 120L);
        throttled.advanceScn(1L, 110L);
        throttled.flush(1L);

        assertThat(position.getScn()).isEqualTo(120L);
    }

    @Test
    void bufferedLayoutsOfSeveralTransactionsAreAllRecorded() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);

        throttled.advance(1L, "mysql-bin.000007", 200L, null,
                Map.of("app.orders", signature('a')));
        throttled.advance(1L, "mysql-bin.000007", 300L, null,
                Map.of("app.items", signature('b')));
        throttled.flush(1L);

        assertThat(CdcPositionStore.decodeLayoutSignatures(position.getSchemaSignatures()))
                .containsEntry("app.orders", signature('a'))
                .containsEntry("app.items", signature('b'));
        assertThat(position.getBinlogPos()).isEqualTo(300L);
    }

    @Test
    void aDdlAdvanceDropsLayoutsBufferedBeforeIt() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);

        throttled.advance(1L, "mysql-bin.000007", 200L, null,
                Map.of("app.orders", signature('a')));
        throttled.advance(1L, "mysql-bin.000007", 300L, null,
                Map.of("app.items", signature('b')), true);
        throttled.flush(1L);

        assertThat(CdcPositionStore.decodeLayoutSignatures(position.getSchemaSignatures()))
                .containsOnlyKeys("app.items");
    }

    @Test
    void aResetDropsTheBufferedPosition() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);

        throttled.advance(1L, "mysql-bin.000007", 200L, null);
        throttled.resetAnchorKeepingProjectionSignature(1L);
        throttled.flush(1L);

        assertThat(position.getBinlogFile()).isNull();
        assertThat(position.getBinlogPos()).isNull();
    }

    @Test
    void aCompetingWriterAheadInTheStoreWinsAtFlushTime() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setScn(100L);

        throttled.advanceScn(1L, 150L);
        position.setScn(200L);                         // another node moved the row
        throttled.flush(1L);

        assertThat(position.getScn()).isEqualTo(200L);
        verify(repository, never()).save(any());
    }

    // —— 并发写者:写位点输掉乐观锁不得掀翻 CDC 流 ——
    //
    // 2026-11-20 生产事故:另一条事件流(2.1.0 未断开的旧 keepalive 客户端)与主消费者
    // 同时更新同一行,主消费者在 SELECT 与 UPDATE 之间输掉 opt_version 竞争;
    // StaleObjectStateException 一路冒到 CdcEventStreamHandler.onEvent,被当作致命事件
    // 断开连接,重连又撞上同 server_id 的副本 → SERVER_ID_CONFLICT 停车。位点推进本是
    // 尽力而为:目标事务已提交,丢掉这一次写入最多重放一个幂等窗口,绝不能因此拆流。

    @Test
    void aConcurrentWriterOnThePositionRowDoesNotFailTheBinlogAdvance() {
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);
        when(repository.save(any())).thenThrow(
                new ObjectOptimisticLockingFailureException(CdcPosition.class, 1L));

        assertThatCode(() -> store.advance(1L, "mysql-bin.000007", 200L, null))
                .doesNotThrowAnyException();
    }

    @Test
    void aConcurrentWriterOnThePositionRowDoesNotFailTheScnAdvance() {
        position.setScn(100L);
        when(repository.save(any())).thenThrow(
                new ObjectOptimisticLockingFailureException(CdcPosition.class, 1L));

        assertThatCode(() -> store.advanceScn(1L, 200L)).doesNotThrowAnyException();
    }

    @Test
    void aConcurrentWriterOnThePositionRowDoesNotFailTheLsnAdvance() {
        position.setLsn("0/100");
        when(repository.save(any())).thenThrow(
                new ObjectOptimisticLockingFailureException(CdcPosition.class, 1L));

        assertThatCode(() -> store.advanceLsn(1L, "0/200")).doesNotThrowAnyException();
    }

    @Test
    void aTransientMetadataFailureWhilePersistingDoesNotFailTheBinlogAdvance() {
        // A lock timeout or any other metadata-store hiccup follows the same rule as
        // flush(): the source transaction is already committed on the target, the buffer
        // keeps the newest position, and the next window retries. Only optimistic-lock
        // conflicts used to be absorbed, so an H2 lock timeout escaped into the event
        // handler and dropped the stream for a lost position write.
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);
        when(repository.save(any())).thenThrow(
                new CannotAcquireLockException("Timeout trying to lock table CDC_POSITION"));

        assertThatCode(() -> store.advance(1L, "mysql-bin.000007", 200L, null))
                .doesNotThrowAnyException();
    }

    @Test
    void aConflictedAdvanceIsRetriedAtTheNextWindow() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);
        when(repository.save(any()))
                .thenThrow(new ObjectOptimisticLockingFailureException(CdcPosition.class, 1L))
                .thenReturn(position);

        throttled.advance(1L, "mysql-bin.000007", 200L, null);   // 开缓冲,窗口尚未到
        now.addAndGet(1_000L);
        throttled.advance(1L, "mysql-bin.000007", 300L, null);   // 本窗口的写入输掉竞争
        now.addAndGet(1_000L);
        throttled.advance(1L, "mysql-bin.000007", 400L, null);   // 下一窗口带着最新位点重试

        verify(repository, times(2)).save(any());
        assertThat(position.getBinlogPos()).isEqualTo(400L);
    }

    /**
     * 重置锚点(换源端点/重跑基线)不能被一个已经拿着缓冲区的 flush 撤销:discard() 必须
     * 等正在进行的 persist 结束,且被丢弃的缓冲区此后绝不能再写。否则旧源的 file:pos 会
     * 覆盖回已清空的锚点,下次启动从旧水位对着新源续传 —— 静默跳过整段数据。
     */
    @Test
    void aResetWaitsForAnInFlightFlushSoTheOldWatermarkCannotResurrect() throws Exception {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = throttled(now);
        position.setBinlogFile("mysql-bin.000007");
        position.setBinlogPos(100L);
        throttled.advance(1L, "mysql-bin.000007", 200L, null);   // 只进缓冲,窗口未到

        CountDownLatch insidePersist = new CountDownLatch(1);
        CountDownLatch letFlushFinish = new CountDownLatch(1);
        AtomicBoolean parkOnce = new AtomicBoolean(true);
        when(repository.findByProjectId(1L)).thenAnswer(inv -> {
            if (parkOnce.compareAndSet(true, false)) {
                insidePersist.countDown();
                if (!letFlushFinish.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("the parked flush was never released");
                }
            }
            return Optional.of(position);
        });

        Thread flusher = new Thread(() -> throttled.flush(1L), "cdc-flush");
        flusher.start();
        assertThat(insidePersist.await(5, TimeUnit.SECONDS)).isTrue();

        AtomicBoolean resetDone = new AtomicBoolean();
        Thread resetter = new Thread(() -> {
            throttled.resetAnchorKeepingProjectionSignature(1L);
            resetDone.set(true);
        }, "cdc-reset");
        resetter.start();
        // flush 还持有缓冲区监视器时,reset 不得越过 discard() 直接完成。
        Thread.sleep(200);
        assertThat(resetDone).isFalse();

        letFlushFinish.countDown();
        flusher.join(5_000);
        resetter.join(5_000);

        assertThat(resetDone).isTrue();
        assertThat(position.getBinlogFile()).isNull();
        assertThat(position.getBinlogPos()).isNull();
    }

    @Test
    void aMissingPositionRowIsNotReportedAsDurable() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = new CdcPositionStore(repository, 10_000L, now::get);
        when(repository.findByProjectId(1L)).thenReturn(Optional.empty());

        throttled.advance(1L, "mysql-bin.000007", 200L, null);

        assertThat(throttled.flushDurably(1L)).isFalse();
        verify(repository, never()).save(any());
    }

    @Test
    void anUnreadablePositionRowIsNotReportedAsDurable() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = new CdcPositionStore(repository, 10_000L, now::get);
        when(repository.findByProjectId(1L)).thenThrow(new RuntimeException("metadata store down"));

        throttled.advance(1L, "mysql-bin.000007", 200L, null);

        assertThat(throttled.flushDurably(1L)).isFalse();
        verify(repository, never()).save(any());
    }

    @Test
    void aCommitTimeFailureLeavesTheBufferDirtyForTheNextDurableFlush() {
        AtomicLong now = new AtomicLong(1_000_000L);
        // Long throttle: the advance below only buffers; flushDurably drives the write.
        CdcPositionStore throttled = new CdcPositionStore(repository, 10_000L, now::get);
        AtomicBoolean failCommit = new AtomicBoolean(true);
        PlatformTransactionManager tx = new PlatformTransactionManager() {
            @Override
            public org.springframework.transaction.TransactionStatus getTransaction(
                    TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(org.springframework.transaction.TransactionStatus status) {
                if (failCommit.get()) {
                    throw new UnexpectedRollbackException("commit failed");
                }
            }

            @Override
            public void rollback(org.springframework.transaction.TransactionStatus status) {
            }
        };
        ReflectionTestUtils.setField(throttled, "transactionManager", tx);
        java.util.concurrent.atomic.AtomicReference<CdcPosition> staged =
                new java.util.concurrent.atomic.AtomicReference<>();
        when(repository.findByProjectId(1L)).thenAnswer(inv -> {
            CdcPosition fresh = new CdcPosition();
            fresh.setProjectId(1L);
            fresh.setBinlogFile("mysql-bin.000007");
            fresh.setBinlogPos(100L);
            return Optional.of(fresh);
        });
        when(repository.save(any())).thenAnswer(inv -> {
            CdcPosition saved = inv.getArgument(0);
            staged.set(saved);
            return saved;
        });

        throttled.advance(1L, "mysql-bin.000007", 200L, null);

        assertThat(throttled.flushDurably(1L)).isFalse();
        failCommit.set(false);
        assertThat(throttled.flushDurably(1L)).isTrue();
        verify(repository, times(2)).save(any());
        assertThat(staged.get().getBinlogPos()).isEqualTo(200L);
    }


    @Test
    void aDirtyPendingOverlayKeepsTheRecordedPgSlotIdentity() {
        AtomicLong now = new AtomicLong(1_000_000L);
        CdcPositionStore throttled = new CdcPositionStore(repository, 10_000L, now::get);
        position.setPgSlotName("jync_slot_1");
        position.setPgPublicationName("jync_pub_1");
        position.setPgSourceIdentity("sys=42;db=app");

        throttled.advanceScn(1L, 150L);
        CdcPosition view = throttled.find(1L).orElseThrow();

        assertThat(view.getScn()).isEqualTo(150L);
        assertThat(view.getPgSlotName()).isEqualTo("jync_slot_1");
        assertThat(view.getPgPublicationName()).isEqualTo("jync_pub_1");
        assertThat(view.getPgSourceIdentity()).isEqualTo("sys=42;db=app");
    }

    @Test
    void recordPgSlotIdentityPersistsSlotAndSourceWithoutCreatingMissingRows() {
        assertThat(store.recordPgSlotIdentity(1L, "jync_1", "sys=42;db=app",
                "jync_pub_1")).isTrue();
        assertThat(position.getPgSlotName()).isEqualTo("jync_1");
        assertThat(position.getPgPublicationName()).isEqualTo("jync_pub_1");
        assertThat(position.getPgSourceIdentity()).isEqualTo("sys=42;db=app");
        verify(repository, times(1)).save(position);

        // Same values again: no write.
        assertThat(store.recordPgSlotIdentity(1L, "jync_1", "sys=42;db=app",
                "jync_pub_1")).isFalse();
        verify(repository, times(1)).save(position);

        // The legacy three-argument form keeps working.
        assertThat(store.recordPgSlotIdentity(1L, "jync_1", "sys=42;db=app")).isFalse();

        // A missing position row is not created by this diagnostic metadata call.
        when(repository.findByProjectId(2L)).thenReturn(Optional.empty());
        assertThat(store.recordPgSlotIdentity(2L, "jync_2", "sys=42;db=app")).isFalse();
        verify(repository, times(1)).save(any());
    }
}
