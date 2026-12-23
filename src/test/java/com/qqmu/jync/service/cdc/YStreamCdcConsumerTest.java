package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.YStreamEvent.Operation;
import com.qqmu.jync.service.cdc.YStreamPositionCodec.YStreamPosition;
import com.qqmu.jync.service.cdc.YStreamServiceLifecycle.Outcome;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * The capture loop's contract: a source transaction becomes exactly one target commit, the
 * position advances only after that commit, and anything the stream cannot deliver whole
 * (a chunked row) parks the project instead of applying half of it.
 *
 * <p>The target is a real H2 database — the point of these tests is the row that lands in
 * the target, not the shape of a prepared statement.
 */
class YStreamCdcConsumerTest {

    private static final String H2_URL =
            "jdbc:h2:mem:ystream_cdc;DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";
    private static final long PROJECT = 1L;
    private static final String SERVICE = "JYNC_1_0BADF00D";
    private static final YStreamPosition ANCHOR = new YStreamPosition(100L, 0, 5L, 0, 0);

    private Connection target;
    private MetadataReader reader;
    private DataSourceManager dataSourceManager;
    private SyncLockService.LockHandle lock;
    private CdcPositionStore positionStore;
    private CdcBaselineService baselineService;
    private SyncTaskStore taskStore;
    private CdcRuntimeStats stats;
    private SyncStateWriter stateWriter;
    private YStreamClientFactory clientFactory;
    private YStreamServiceLifecycle lifecycle;
    private SyncContext ctx;
    private YStreamCdcConsumer consumer;
    private final java.util.concurrent.atomic.AtomicLong clock =
            new java.util.concurrent.atomic.AtomicLong(1_700_000_000_000L);
    /** Tables the consumer added to a running service, for the auto-sync test. */
    private final java.util.List<String> serviceAdded = new java.util.ArrayList<>();

    @BeforeEach
    void setUp() throws SQLException {
        target = DriverManager.getConnection(H2_URL, "sa", "");
        try (Statement st = target.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            // The consumer's startup gate reads the source's supplemental log groups.
            st.execute("CREATE TABLE all_log_groups (owner VARCHAR(64),"
                    + " table_name VARCHAR(64), log_group_type VARCHAR(32))");
            st.execute("INSERT INTO all_log_groups VALUES ('APP', 'ORDERS', 'ALL')");
        }

        SyncConfig config = new SyncConfig();
        config.getTables().add("ORDERS");
        config.setObjectSelectionExplicit(true);

        reader = mock(MetadataReader.class);
        when(reader.readTable(any(), eq("APP"), eq("ORDERS")))
                .thenReturn(meta("ORDERS", true));

        positionStore = mock(CdcPositionStore.class);
        baselineService = mock(CdcBaselineService.class);
        taskStore = mock(SyncTaskStore.class);
        clientFactory = mock(YStreamClientFactory.class);
        lifecycle = mock(YStreamServiceLifecycle.class);
        dataSourceManager = mock(DataSourceManager.class);
        try {
            when(dataSourceManager.getConnection(any()))
                    .thenAnswer(invocation -> DriverManager.getConnection(H2_URL, "sa", ""));
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);

        ctx = SyncContext.builder()
                .project(project())
                .config(config)
                .sourceConfig(new DatabaseConfig())
                .targetConfig(new DatabaseConfig())
                .sourceSchema("APP")
                .sourceReader(reader)
                .targetDialect(new GenericSqlDialect())
                .batchSize(10)
                .lockRenewer(() -> true)
                .connectionProvider(cfg -> DriverManager.getConnection(H2_URL, "sa", ""))
                .build();

        stats = new CdcRuntimeStats(clock::get);
        stateWriter = mock(SyncStateWriter.class);
        // These unit tests pin per-transaction application and position advancement; the
        // group-commit path has its own tests below and the real-Yashan IT.
        SyncProperties perTransaction = new SyncProperties();
        perTransaction.getCdc().getYstream().setGroupCommit(false);
        consumer = new YStreamCdcConsumer(project(), lock, ctx, positionStore, baselineService,
                taskStore, stateWriter, dataSourceManager,
                stats, perTransaction, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Statement st = target.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }
        target.close();
    }

    @Test
    void autoSyncAddsTheNewTableToTheRunningService() throws Exception {
        try (Statement st = target.createStatement()) {
            st.execute("INSERT INTO all_log_groups VALUES ('APP', 'ORDERS2', 'ALL')");
        }

        consumer.extendService(SERVICE, List.of("ORDERS2"));

        assertThat(serviceAdded).containsExactly("APP.ORDERS2");
    }

    @Test
    void autoSyncRefusesATableWithoutSupplementalLogging() {
        // H2 rejects Oracle syntax, so this also proves the ALTER runs before ADD_TABLES and
        // its failure carries the statement a DBA can run by hand.
        assertThatThrownBy(() -> consumer.extendService(SERVICE, List.of("ORDERS2")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS");
        assertThat(serviceAdded).isEmpty();
    }

    @Test
    void aDeliveredEventRefreshesTheLastEventTime() throws Exception {
        // Every other engine touches this clock as it delivers; the detail card's
        // 「上次事件」 comes from it. A YStream stream that never does would claim no
        // event was ever applied even while rows are flowing.
        stats.setConnected(true);
        assertThat(stats.snapshot().get("lastEventAt")).isNull();

        consumer.handle(insert("ORDERS", row(9L, "nine"), pos(3)));

        assertThat(stats.snapshot().get("lastEventAt")).isNotNull();
        assertThat(stats.lagSeconds()).isZero();
    }

    @Test
    void aLateDmlRecordsItsSourceDelayAndACommitDoesNotEraseIt() throws Exception {
        // The SCN on a DML carries the moment the source wrote the row. Measuring the
        // arrival clock instead would always say 0; measuring it and then touching
        // "now" again on the commit would throw the number away.
        stats.setConnected(true);
        long sourceAt = clock.get();
        clock.addAndGet(90_000L);

        handle(insert("ORDERS", row(9L, "nine"), pos(3), sourceAt),
                YStreamEvent.commit(pos(4)));

        assertThat(stats.lagSeconds()).isEqualTo(90L);
    }

    private static Project project() {
        Project project = new Project();
        project.setId(PROJECT);
        project.setName("yashan-1");
        return project;
    }

    private static TableMeta meta(String name, boolean withPk) {
        TableMeta meta = new TableMeta();
        meta.setName(name);
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(withPk);
        meta.getColumns().add(id);
        ColumnMeta note = new ColumnMeta();
        note.setName("NAME");
        note.setJdbcType(Types.VARCHAR);
        meta.getColumns().add(note);
        if (withPk) {
            meta.getPrimaryKeys().add("ID");
        }
        return meta;
    }

    private static YStreamPosition pos(long scn) {
        return new YStreamPosition(scn, 1, 42L, 0, 0);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("ID", id);
        values.put("NAME", name);
        return values;
    }

    private YStreamEvent insert(String table, Map<String, Object> values,
                                YStreamPosition position) {
        return insert(table, values, position, clock.get());
    }

    private YStreamEvent insert(String table, Map<String, Object> values,
                                YStreamPosition position, long sourceTimeMillis) {
        return YStreamEvent.row(Operation.INSERT, "APP", table, values, Map.of(), position,
                sourceTimeMillis);
    }

    private YStreamEvent delete(String table, Map<String, Object> oldValues,
                                YStreamPosition position) {
        return YStreamEvent.row(Operation.DELETE, "APP", table, Map.of(), oldValues, position,
                clock.get());
    }

    private YStreamEvent update(String table, Map<String, Object> newValues,
                                Map<String, Object> oldValues, YStreamPosition position) {
        return YStreamEvent.row(Operation.UPDATE, "APP", table, newValues, oldValues, position,
                clock.get());
    }

    private void seedTarget(long id, String name) throws SQLException {
        try (Statement st = target.createStatement()) {
            st.execute("INSERT INTO orders (id, name) VALUES (" + id + ", '" + name + "')");
        }
    }

    private long count(String where) throws SQLException {
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders WHERE " + where)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private void handle(YStreamEvent... events) throws Exception {
        for (YStreamEvent event : events) {
            consumer.handle(event);
        }
    }

    // —— one transaction, one target commit ——

    @Test
    void anInsertIsAppliedAtTheCommitAndOnlyThenDoesThePositionAdvance() throws Exception {
        handle(YStreamEvent.begin(pos(1)));
        handle(insert("ORDERS", row(1, "a"), pos(1)));
        assertThat(count("1=1")).isZero();
        verify(positionStore, never()).advanceLsn(any(), anyString());

        handle(YStreamEvent.commit(pos(2)));

        assertThat(count("id=1")).isEqualTo(1);
        verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(pos(2)));
    }

    @Test
    void anUncommittedTransactionIsNeverApplied() throws Exception {
        handle(YStreamEvent.begin(pos(1)));
        handle(insert("ORDERS", row(1, "a"), pos(1)));

        assertThat(count("1=1")).isZero();
        verify(positionStore, never()).advanceLsn(any(), anyString());
    }

    @Test
    void anUpdateThatMovesThePrimaryKeyLeavesNoGhostRowBehind() throws Exception {
        seedTarget(1, "old");

        handle(YStreamEvent.begin(pos(1)),
                update("ORDERS", row(2, "new"), row(1, "old"), pos(1)),
                YStreamEvent.commit(pos(2)));

        assertThat(count("id=1")).isZero();
        assertThat(count("id=2")).isEqualTo(1);
    }

    /**
     * Measured on YashanDB 23.4.7.100: an UPDATE LCR's new image carries only the columns the
     * statement changed ({@code UPDATE ... SET name=...} delivers just NAME), while the old
     * image is the whole pre-update row. Requiring the key in the new image therefore dropped
     * every ordinary update: the target kept the pre-update values forever and the panel only
     * showed a "no primary-key image" warning.
     */
    @Test
    void anUpdateThatCarriesOnlyTheChangedColumnsStillApplies() throws Exception {
        seedTarget(1, "old");

        Map<String, Object> changed = new LinkedHashMap<>();
        changed.put("NAME", "new");

        handle(YStreamEvent.begin(pos(1)),
                update("ORDERS", changed, row(1, "old"), pos(1)),
                YStreamEvent.commit(pos(2)));

        assertThat(count("id=1 AND name='new'")).isEqualTo(1);
    }

    @Test
    void anUpdateWithoutAKeyInEitherImageIsStillSkipped() throws Exception {
        seedTarget(1, "old");

        Map<String, Object> changed = new LinkedHashMap<>();
        changed.put("NAME", "new");

        handle(YStreamEvent.begin(pos(1)),
                update("ORDERS", changed, changed, pos(1)),
                YStreamEvent.commit(pos(2)));

        // 两张镜像都没有主键:这一行没有身份,只能跳过,不能猜。
        assertThat(count("id=1 AND name='old'")).isEqualTo(1);
    }

    /**
     * A table whose supplemental logging omits the key loses every row; that fact must reach
     * the operator, but once per table and interval, not once per row. The volume stays
     * visible in the runtime counters.
     */
    @Test
    void repeatedKeylessRowsShareOneWarning() throws Exception {
        Map<String, Object> changed = new LinkedHashMap<>();
        changed.put("NAME", "new");
        consumer.setClock(() -> 1_000_000L);

        ListAppender<ILoggingEvent> logs = LogCapture.attach(YStreamCdcConsumer.class);
        try {
            handle(YStreamEvent.begin(pos(1)),
                    update("ORDERS", changed, changed, pos(1)),
                    update("ORDERS", changed, changed, pos(1)),
                    YStreamEvent.commit(pos(2)));
        } finally {
            LogCapture.detach(YStreamCdcConsumer.class, logs);
        }

        assertThat(LogCapture.messagesAt(Level.WARN, logs))
                .filteredOn(message -> message.contains("no primary-key image"))
                .hasSize(1);
        assertThat(stats.snapshot().get("unmappable")).isEqualTo(2L);
    }

    @Test
    void aKeylessRowWarnsAgainAfterTheInterval() throws Exception {
        Map<String, Object> changed = new LinkedHashMap<>();
        changed.put("NAME", "new");
        java.util.concurrent.atomic.AtomicLong now =
                new java.util.concurrent.atomic.AtomicLong(1_000_000L);
        consumer.setClock(now::get);

        ListAppender<ILoggingEvent> logs = LogCapture.attach(YStreamCdcConsumer.class);
        try {
            handle(YStreamEvent.begin(pos(1)),
                    update("ORDERS", changed, changed, pos(1)),
                    YStreamEvent.commit(pos(2)));
            now.addAndGet(300_001L);
            handle(YStreamEvent.begin(pos(3)),
                    update("ORDERS", changed, changed, pos(3)),
                    YStreamEvent.commit(pos(4)));
        } finally {
            LogCapture.detach(YStreamCdcConsumer.class, logs);
        }

        assertThat(LogCapture.messagesAt(Level.WARN, logs))
                .filteredOn(message -> message.contains("no primary-key image"))
                .hasSize(2);
    }

    @Test
    void aDeleteIsAppliedFromTheOldImage() throws Exception {
        seedTarget(1, "gone");

        handle(YStreamEvent.begin(pos(1)),
                delete("ORDERS", row(1, "gone"), pos(1)),
                YStreamEvent.commit(pos(2)));

        assertThat(count("1=1")).isZero();
    }

    // —— filtering ——

    @Test
    void rowsOfTablesTheProjectDoesNotTrackAreIgnored() throws Exception {
        handle(YStreamEvent.begin(pos(1)),
                insert("OTHER", row(1, "a"), pos(1)),
                YStreamEvent.commit(pos(2)));

        assertThat(count("1=1")).isZero();
        verify(reader, never()).readTable(any(), anyString(), eq("OTHER"));
    }

    @Test
    void aTableWithoutAPrimaryKeyIsReadOnceAndItsRowsAreSkipped() throws Exception {
        when(reader.readTable(any(), eq("APP"), eq("ORDERS")))
                .thenReturn(meta("ORDERS", false));

        handle(YStreamEvent.begin(pos(1)),
                insert("ORDERS", row(1, "a"), pos(1)),
                insert("ORDERS", row(2, "b"), pos(1)),
                YStreamEvent.commit(pos(2)));

        assertThat(count("1=1")).isZero();
        verify(reader, times(1)).readTable(any(), anyString(), anyString());
    }

    @Test
    void aTableWithoutAPrimaryKeyIsReportedAsUnsupported() throws Exception {
        // Every other engine lists such a table on the status panel ("No-PK tables"), so
        // the operator sees that its rows are being skipped. On YStream this was a log
        // line only: the panel showed nothing wrong while every change was dropped.
        when(reader.readTable(any(), eq("APP"), eq("ORDERS")))
                .thenReturn(meta("ORDERS", false));

        handle(YStreamEvent.begin(pos(1)),
                insert("ORDERS", row(1, "a"), pos(1)),
                YStreamEvent.commit(pos(2)));

        assertThat(stats.unsupportedTables()).contains("APP.ORDERS");
    }

    @Test
    void aDdlEventIsSkippedAndTheBindingIsReReadForLaterRows() throws Exception {
        handle(YStreamEvent.begin(pos(1)),
                insert("ORDERS", row(1, "a"), pos(1)),
                YStreamEvent.commit(pos(2)),
                YStreamEvent.ddl("APP", "ORDERS", pos(3)),
                YStreamEvent.begin(pos(4)),
                insert("ORDERS", row(2, "b"), pos(4)),
                YStreamEvent.commit(pos(5)));

        // 表结构变了,缓存的列清单必须失效,否则后续行按旧列写入。
        verify(reader, times(2)).readTable(any(), anyString(), anyString());
        assertThat(count("1=1")).isEqualTo(2);
    }

    // —— whole transactions only ——

    @Test
    void aChunkEventParksTheProject() {
        assertThatThrownBy(() -> consumer.handle(YStreamEvent.chunk("APP", "ORDERS", pos(1))))
                .isInstanceOf(YStreamFatalException.class)
                .hasMessageContaining(YStreamFatalException.MARKER);
    }

    @Test
    void aChunkedRowParksTheProjectInsteadOfApplyingHalfOfIt() {
        YStreamEvent chunked = new YStreamEvent(YStreamEvent.Kind.DML, Operation.INSERT,
                "APP", "ORDERS", row(1, "a"), Map.of(), true, pos(1));

        assertThatThrownBy(() -> consumer.handle(chunked))
                .isInstanceOf(YStreamFatalException.class)
                .hasMessageContaining(YStreamFatalException.MARKER);
    }

    @Test
    void unselectedTableChunkAndDdlAreIgnoredInsteadOfParking() throws Exception {
        // A table left in the YStream service by an earlier selection still produces
        // events; they belong to nobody in this project and must not block its stream.
        YStreamEvent chunk = YStreamEvent.chunk("APP", "UNSELECTED", pos(1));
        YStreamEvent chunked = new YStreamEvent(YStreamEvent.Kind.DML, Operation.INSERT,
                "APP", "UNSELECTED", row(1, "a"), Map.of(), true, pos(2));
        YStreamEvent ddl = YStreamEvent.ddl("APP", "UNSELECTED", pos(3));

        assertThat(consumer.handle(chunk)).isZero();
        assertThat(consumer.handle(chunked)).isZero();
        assertThat(consumer.handle(ddl)).isZero();
        assertThat(stats.getLastEventAt()).isNull();
    }

    /**
     * A savepoint copies the whole folded buffer, and the copy lives until the commit. A
     * source that sets a savepoint per row therefore grows the heap by everything buffered so
     * far on every savepoint; the budget has to see that growth, or the project OOMs,
     * reconnects, replays the same transaction and OOMs again.
     */
    @Test
    void aSavepointSnapshotCountsAgainstTheTransactionBudget() throws Exception {
        SyncProperties small = new SyncProperties();
        small.getCdc().setMaxTransactionRows(2);
        YStreamCdcConsumer budgeted = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, mock(SyncStateWriter.class),
                dataSourceManager, new CdcRuntimeStats(), small, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));

        budgeted.handle(YStreamEvent.begin(pos(1)));
        budgeted.handle(insert("ORDERS", row(1, "a"), pos(1)));
        budgeted.handle(insert("ORDERS", row(2, "b"), pos(2)));

        // Two rows fold fine; the savepoint then duplicates both of them.
        assertThatThrownBy(() -> budgeted.handle(YStreamEvent.savepoint(pos(3))))
                .isInstanceOf(CdcTransactionBudget.CdcTransactionTooLargeException.class)
                .hasMessageContaining(CdcTransactionBudget.TOO_LARGE_MARKER)
                .hasMessageContaining("savepoint");

        assertThat(count("1=1")).isZero();
        verify(positionStore, never()).advanceLsn(any(), anyString());
    }

    /**
     * A source retry loop (SAVEPOINT → failed UPSERT → ROLLBACK TO → retry) must not keep
     * the discarded rows' budget charge: that would park a healthy transaction once the
     * loop count crossed maxTransactionRows even though the heap held only the base row
     * plus one snapshot copy.
     */
    @Test
    void repeatedRollbackToSavepointReleasesDiscardedRowBudget() throws Exception {
        SyncProperties small = new SyncProperties();
        small.getCdc().setMaxTransactionRows(4);
        small.getCdc().getYstream().setGroupCommit(false);
        YStreamCdcConsumer budgeted = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, mock(SyncStateWriter.class),
                dataSourceManager, new CdcRuntimeStats(), small, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));

        budgeted.handle(YStreamEvent.begin(pos(1)));
        budgeted.handle(insert("ORDERS", row(1, "kept"), pos(1)));       // 1 row
        budgeted.handle(YStreamEvent.savepoint(100L, pos(2)));           // +1 snapshot = 2
        for (int i = 0; i < 10; i++) {
            budgeted.handle(insert("ORDERS", row(2, "retry"), pos(3))); // 3
            budgeted.handle(YStreamEvent.rollbackToSavepoint(100L, pos(4))); // back to 2
        }
        budgeted.handle(YStreamEvent.commit(pos(5)));

        assertThat(count("1=1")).isEqualTo(1);
        assertThat(count("id=1")).isEqualTo(1);
    }

    @Test
    void groupCommitReleasesSavepointAndDiscardedTransactionBudget() throws Exception {
        SyncProperties grouped = new SyncProperties();
        grouped.getCdc().getYstream().setGroupCommit(true);
        grouped.getCdc().getYstream().setGroupCommitTransactions(2);
        grouped.getCdc().setMaxTransactionRows(3);
        YStreamCdcConsumer budgeted = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, mock(SyncStateWriter.class),
                dataSourceManager, new CdcRuntimeStats(), grouped, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));

        // Committed transaction with a live savepoint: after the commit only its two rows
        // remain charged; the snapshot copy must be released before the group accumulates.
        budgeted.handle(YStreamEvent.begin(pos(1)));
        budgeted.handle(insert("ORDERS", row(1, "a"), pos(1)));
        budgeted.handle(YStreamEvent.savepoint(100L, pos(1)));
        budgeted.handle(insert("ORDERS", row(2, "b"), pos(2)));
        budgeted.handle(YStreamEvent.commit(pos(3)));

        // A rolled-back transaction while the group is open releases its row and snapshot
        // charges too, so the next transaction still fits under the limit.
        budgeted.handle(YStreamEvent.begin(pos(4)));
        budgeted.handle(insert("ORDERS", row(3, "c"), pos(4)));
        budgeted.handle(YStreamEvent.begin(pos(5)));
        budgeted.handle(insert("ORDERS", row(4, "d"), pos(5)));
        assertThat(budgeted.handle(YStreamEvent.commit(pos(6)))).isEqualTo(3);

        assertThat(count("1=1")).isEqualTo(3);
    }

    @Test
    void aReconnectDiscardsTheUnflushedGroupAndReleasesItsBudget() throws Exception {
        SyncProperties grouped = new SyncProperties();
        grouped.getCdc().getYstream().setGroupCommit(true);
        grouped.getCdc().getYstream().setGroupCommitTransactions(2);
        grouped.getCdc().setMaxTransactionRows(2);
        grouped.getCdc().setReconnectBackoffMs(1L);
        grouped.getCdc().setReconnectBackoffMaxMs(1L);
        YStreamCdcConsumer looping = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, stateWriter, dataSourceManager,
                stats, grouped, clientFactory, lifecycle, conn -> new FakeOps(null));
        when(lifecycle.ensure(eq(PROJECT), anyList(), any()))
                .thenReturn(new Outcome(SERVICE, ANCHOR, false));

        Deque<YStreamEvent> firstCycle = new ArrayDeque<>();
        firstCycle.add(YStreamEvent.begin(pos(101)));
        firstCycle.add(insert("ORDERS", row(1, "a"), pos(101)));
        firstCycle.add(YStreamEvent.commit(pos(102)));
        YStreamClientAdapter first = failingAfter(firstCycle,
                new SQLException("stream reset"));

        Deque<YStreamEvent> secondCycle = new ArrayDeque<>();
        // Replay of the first transaction plus a second one; the budget is only 2 rows and
        // the unflushed group was discarded on the reconnect, so both fit and commit.
        secondCycle.add(YStreamEvent.begin(pos(101)));
        secondCycle.add(insert("ORDERS", row(1, "a"), pos(101)));
        secondCycle.add(YStreamEvent.commit(pos(102)));
        secondCycle.add(YStreamEvent.begin(pos(103)));
        secondCycle.add(insert("ORDERS", row(2, "b"), pos(103)));
        secondCycle.add(YStreamEvent.commit(pos(104)));
        secondCycle.add(YStreamEvent.chunk("APP", "ORDERS", pos(105)));
        YStreamClientAdapter second = adapter(secondCycle);

        when(clientFactory.open(any(), any(), any())).thenReturn(first, second);

        looping.run();

        assertThat(count("1=1")).isEqualTo(2);
        verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(pos(104)));
    }

    @Test
    void aTruncateDdlEmptiesTheTargetAndAdvancesThePosition() throws Exception {
        seedTarget(1, "gone");
        handle(YStreamEvent.ddl("APP", "ORDERS", pos(2), "TRUNCATE TABLE ORDERS", true));

        assertThat(count("1=1")).isZero();
        verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(pos(2)));
    }


    @Test
    void anIncompleteInsertImageIsSkippedInsteadOfNullFilling() throws Exception {
        Map<String, Object> partial = new LinkedHashMap<>();
        partial.put("ID", 1L);
        handle(YStreamEvent.begin(pos(1)));
        handle(insert("ORDERS", partial, pos(1)));
        handle(YStreamEvent.commit(pos(2)));

        assertThat(count("1=1")).isZero();
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(1L);
    }

    @Test
    void anIncompleteUpdateImageIsSkippedInsteadOfNullWipingTheTarget() throws Exception {
        seedTarget(1, "keep");
        Map<String, Object> partial = new LinkedHashMap<>();
        partial.put("ID", 1L);
        handle(YStreamEvent.begin(pos(1)));
        handle(update("ORDERS", partial, partial, pos(1)));
        handle(YStreamEvent.commit(pos(2)));

        assertThat(count("id=1 AND name='keep'")).isEqualTo(1);
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(1L);
    }

    @Test
    void aDdlFlushesAnOpenTransactionWithoutAdvancingToTheDdlPosition() throws Exception {
        handle(YStreamEvent.begin(pos(1)));
        handle(insert("ORDERS", row(1, "a"), pos(1)));
        handle(YStreamEvent.ddl("APP", "ORDERS", pos(3)));

        assertThat(count("id=1")).isEqualTo(1);
        verify(positionStore, never()).advanceLsn(any(), anyString());
    }

    @Test
    void groupCommitFlushesWhileAnotherSourceTransactionIsOpen() throws Exception {
        SyncProperties grouped = new SyncProperties();
        grouped.getCdc().getYstream().setGroupCommit(true);
        grouped.getCdc().getYstream().setGroupCommitTransactions(5);
        grouped.getCdc().getYstream().setGroupCommitFlushMs(1);
        YStreamCdcConsumer consumer = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, mock(SyncStateWriter.class),
                dataSourceManager, new CdcRuntimeStats(), grouped, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));

        consumer.handle(YStreamEvent.begin(pos(1)));
        consumer.handle(insert("ORDERS", row(1, "a"), pos(1)));
        assertThat(consumer.handle(YStreamEvent.commit(pos(2)))).isZero();
        consumer.handle(YStreamEvent.begin(pos(3)));
        consumer.handle(insert("ORDERS", row(2, "b"), pos(3)));
        Thread.sleep(5L);

        ReflectionTestUtils.invokeMethod(consumer, "flushGroupIfOverdue");

        assertThat(count("id=1")).isEqualTo(1);   // group landed while tx 2 is still open
        assertThat(count("id=2")).isZero();
        consumer.handle(YStreamEvent.commit(pos(4)));
        Thread.sleep(5L);
        ReflectionTestUtils.invokeMethod(consumer, "flushGroupIfOverdue");
        assertThat(count("1=1")).isEqualTo(2);
    }

    @Test
    void aRollbackRefundsSupersededRowsInsideTheSavepoint() throws Exception {
        SyncProperties small = new SyncProperties();
        small.getCdc().setMaxTransactionRows(2);
        small.getCdc().getYstream().setGroupCommit(false);
        YStreamCdcConsumer budgeted = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, mock(SyncStateWriter.class),
                dataSourceManager, new CdcRuntimeStats(), small, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));

        budgeted.handle(YStreamEvent.begin(pos(1)));
        budgeted.handle(YStreamEvent.savepoint(100L, pos(1)));
        for (int i = 0; i < 3; i++) {
            budgeted.handle(insert("ORDERS", row(1, "first"), pos(2)));
            budgeted.handle(insert("ORDERS", row(1, "last"), pos(3)));
            budgeted.handle(YStreamEvent.rollbackToSavepoint(100L, pos(4)));
        }
        budgeted.handle(insert("ORDERS", row(1, "kept"), pos(5)));
        budgeted.handle(YStreamEvent.commit(pos(6)));

        assertThat(count("id=1 AND name='kept'")).isEqualTo(1);
    }

    @Test
    void groupCommitFoldsTwoSourceTransactionsIntoOneTargetCommit() throws Exception {
        SyncProperties grouped = new SyncProperties();
        grouped.getCdc().getYstream().setGroupCommit(true);
        grouped.getCdc().getYstream().setGroupCommitTransactions(2);
        YStreamCdcConsumer consumer = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, mock(SyncStateWriter.class),
                dataSourceManager, new CdcRuntimeStats(), grouped, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));

        consumer.handle(YStreamEvent.begin(pos(1)));
        consumer.handle(insert("ORDERS", row(1, "a"), pos(1)));
        assertThat(consumer.handle(YStreamEvent.commit(pos(2)))).isZero();
        assertThat(count("1=1")).isZero();
        verify(positionStore, never()).advanceLsn(any(), anyString());

        consumer.handle(YStreamEvent.begin(pos(3)));
        consumer.handle(insert("ORDERS", row(2, "b"), pos(3)));
        assertThat(consumer.handle(YStreamEvent.commit(pos(4)))).isEqualTo(2);

        assertThat(count("1=1")).isEqualTo(2);
        verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(pos(4)));
    }

    @Test
    void aDdlFlushesThePreDdlGroupBeforeTheBindingChanges() throws Exception {
        SyncProperties grouped = new SyncProperties();
        grouped.getCdc().getYstream().setGroupCommit(true);
        YStreamCdcConsumer consumer = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, mock(SyncStateWriter.class),
                dataSourceManager, new CdcRuntimeStats(), grouped, clientFactory, lifecycle,
                conn -> new FakeOps(serviceAdded));

        consumer.handle(YStreamEvent.begin(pos(1)));
        consumer.handle(insert("ORDERS", row(1, "a"), pos(1)));
        assertThat(consumer.handle(YStreamEvent.commit(pos(2)))).isZero();
        assertThat(count("1=1")).isZero();

        consumer.handle(YStreamEvent.ddl("APP", "ORDERS", pos(3)));

        // Pre-DDL work must land before the cached binding is invalidated.
        assertThat(count("id=1")).isEqualTo(1);
        verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(pos(2)));
    }

    @Test
    void anEmptyCommitStillAdvancesThePosition() throws Exception {
        handle(YStreamEvent.begin(pos(1)));
        handle(YStreamEvent.commit(pos(2)));

        // 不前进就会在每次重连时重放整段空事务。
        verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(pos(2)));
    }

    // —— savepoints, end to end ——

    @Test
    void aRollbackToSavepointDropsTheRowsWrittenAfterIt() throws Exception {
        handle(YStreamEvent.begin(pos(1)),
                insert("ORDERS", row(1, "kept"), pos(1)),
                YStreamEvent.savepoint(pos(1)),
                insert("ORDERS", row(2, "rolled back"), pos(1)),
                YStreamEvent.rollbackToSavepoint(pos(1)),
                YStreamEvent.commit(pos(2)));

        assertThat(count("1=1")).isEqualTo(1);
        assertThat(count("id=1")).isEqualTo(1);
    }

    // —— the startup gate ——

    @Test
    void runParksTheProjectWhenASelectedTableHasNoSupplementalLogging() throws Exception {
        try (Statement st = target.createStatement()) {
            st.execute("DELETE FROM all_log_groups");
        }

        consumer.run();

        // 缺补充日志的行不会进流:此时建服务只会得到"看起来在跑但没数据"。
        ArgumentCaptor<String> park = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(PROJECT), park.capture());
        assertThat(park.getValue()).contains("YSTREAM_BLOCKED")
                .contains("ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS");
        verify(lifecycle, never()).ensure(anyLong(), anyList(), any());
    }

    /**
     * Measured on YashanDB 23.4.7.100: the database-wide setting
     * ({@code ALTER DATABASE ... SUPPLEMENTAL LOG DATA (ALL) COLUMNS}, i.e.
     * {@code V$DATABASE.SUPPLEMENTAL_LOG_DATA_ALL=YES}) does <em>not</em> stand in for a
     * table-level group. A table covered only by the database-wide setting keeps its DML
     * out of the stream exactly like an unlogged one — the service stays RUNNING, nothing
     * is captured, and the rows are lost for good. So the gate must read the table-level
     * view alone; "fixing" it to accept the database-wide flag silently drops changes.
     */
    @Test
    void databaseWideAllColumnsLoggingDoesNotCoverATable() throws Exception {
        try (Statement st = target.createStatement()) {
            st.execute("DELETE FROM all_log_groups");
            st.execute("CREATE TABLE \"V$DATABASE\""
                    + " (SUPPLEMENTAL_LOG_DATA_ALL VARCHAR(3))");
            st.execute("INSERT INTO \"V$DATABASE\" VALUES ('YES')");
        }

        assertThat(YStreamCdcConsumer.missingSupplementalLogging(target,
                List.of("app.orders", "app.items")))
                .containsExactly("app.orders", "app.items");
    }

    @Test
    void missingSupplementalLoggingComparesNamesCaseInsensitively() throws Exception {
        try (Statement st = target.createStatement()) {
            st.execute("INSERT INTO all_log_groups VALUES ('APP', 'ITEMS', 'ALL')");
        }

        assertThat(YStreamCdcConsumer.missingSupplementalLogging(target,
                List.of("app.orders", "App.Items"))).isEmpty();
        assertThat(YStreamCdcConsumer.missingSupplementalLogging(target,
                List.of("app.other"))).containsExactly("app.other");
    }

    // —— the loop itself ——

    /**
     * The library returns null for every check point packet — several times a minute on a
     * healthy stream — as well as on an idle poll. Treating the first null as "this cycle is
     * over" made the consumer close and reopen the YStream service on every check point;
     * the immediate re-attach then failed with {@code YAS-02731 YStream server status is
     * invalid, current status: RUNNING} and the project never applied a row.
     */
    @Test
    void aNullFromTheStreamIsACheckPointTickNotTheEndOfTheCycle() throws Exception {
        // LinkedList, not ArrayDeque: null is the event under test.
        Deque<YStreamEvent> script = new java.util.LinkedList<>();
        script.add(null);                        // the first check point every stream sends
        script.add(YStreamEvent.begin(pos(1)));
        script.add(null);
        script.add(insert("ORDERS", row(1, "a"), pos(1)));
        script.add(YStreamEvent.commit(pos(2)));
        script.add(null);
        script.add(YStreamEvent.begin(pos(3)));
        script.add(null);
        script.add(insert("ORDERS", row(2, "b"), pos(3)));
        script.add(YStreamEvent.commit(pos(4)));
        script.add(YStreamEvent.chunk("APP", "ORDERS", pos(9)));   // ends the run

        when(lifecycle.ensure(eq(PROJECT), anyList(), any()))
                .thenReturn(new Outcome(SERVICE, ANCHOR, false));
        // Any anchor: the point of the test is that only ONE open happens at all.
        when(clientFactory.open(any(), any(), any())).thenReturn(adapter(script));

        consumer.run();

        // Both rows land, and the client was never reopened: nulls are ticks, not cycle ends.
        assertThat(count("id=1")).isEqualTo(1);
        assertThat(count("id=2")).isEqualTo(1);
        verify(clientFactory, times(1)).open(any(), any(), any());
    }

    /**
     * The client library forwards its applied position to the source in every check point.
     * Nothing in Jync ever called {@code setAppliedPosition}, so the source kept reporting
     * the position the stream was opened at — the panel's APPLIED_POSITION froze forever
     * while rows were landing in the target, and the source never learned it could prune.
     */
    @Test
    void theStreamIsToldThePositionOnlyAfterTheTargetHasIt() throws Exception {
        YStreamClientAdapter adapter = mock(YStreamClientAdapter.class);
        when(adapter.next()).thenReturn(
                YStreamEvent.begin(pos(1)),
                insert("ORDERS", row(1, "a"), pos(1)),
                YStreamEvent.commit(pos(2)),
                YStreamEvent.chunk("APP", "ORDERS", pos(9)));   // ends the run
        when(lifecycle.ensure(eq(PROJECT), anyList(), any()))
                .thenReturn(new Outcome(SERVICE, ANCHOR, false));
        when(clientFactory.open(any(), any(), any())).thenReturn(adapter);
        // The acknowledgement now requires a durable position write first.
        when(positionStore.flushDurably(PROJECT)).thenReturn(true);

        consumer.run();

        // Data first, acknowledgement second — and nothing in between.
        InOrder inOrder = inOrder(positionStore, adapter);
        inOrder.verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(pos(2)));
        inOrder.verify(adapter).setAppliedPosition(pos(2));
    }

    /**
     * 位置只在目标提交之后前进。{@code lastSeen} 是「见过」的位置,不是「提交过」的位置:
     * 上一轮在收到某事务的 DML、还没收到 COMMIT 时断开,它停在那些从未应用的行上。
     * 下一轮从已提交锚点重新打开,若最先遇到的是不带位置的 COMMIT,沿用上一轮的
     * {@code lastSeen} 就会把存储位置推过一段从未应用的数据——此时进程再崩一次,
     * 重连就跳过这段数据。新一轮必须从锚点重新累积。
     */
    @Test
    void aPositionlessCommitAfterAReconnectNeverAdoptsAPositionThePreviousStreamOnlySaw()
            throws Exception {
        SyncProperties props = new SyncProperties();
        props.getCdc().getYstream().setGroupCommit(false);
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(1L);
        YStreamCdcConsumer looping = new YStreamCdcConsumer(project(), lock, ctx,
                positionStore, baselineService, taskStore, stateWriter, dataSourceManager,
                stats, props, clientFactory, lifecycle, conn -> new FakeOps(null));
        when(lifecycle.ensure(eq(PROJECT), anyList(), any()))
                .thenReturn(new Outcome(SERVICE, ANCHOR, false));

        // 第一轮:看到一行就被断开——该事务从未 COMMIT。
        YStreamPosition seenButNeverCommitted = pos(2);
        Deque<YStreamEvent> firstCycle = new ArrayDeque<>();
        firstCycle.add(YStreamEvent.begin(pos(1)));
        firstCycle.add(insert("ORDERS", row(1, "a"), seenButNeverCommitted));
        YStreamClientAdapter first = failingAfter(firstCycle,
                new SQLException("stream reset"));

        // 第二轮:一个不带位置的 COMMIT(先于任何带位置的事件),随后致命收尾。
        Deque<YStreamEvent> secondCycle = new ArrayDeque<>();
        secondCycle.add(YStreamEvent.begin(null));
        secondCycle.add(YStreamEvent.commit(null));
        secondCycle.add(YStreamEvent.chunk("APP", "ORDERS", pos(9)));
        YStreamClientAdapter second = adapter(secondCycle);

        when(clientFactory.open(any(), any(), any())).thenReturn(first, second);

        looping.run();

        verify(positionStore, never())
                .advanceLsn(PROJECT, YStreamPositionCodec.encode(seenButNeverCommitted));
        verify(positionStore).advanceLsn(PROJECT, YStreamPositionCodec.encode(ANCHOR));
    }

    @Test
    void aFatalStreamFailureParksTheProjectInsteadOfReconnecting() throws Exception {
        Deque<YStreamEvent> script = new ArrayDeque<>();
        script.add(YStreamEvent.begin(pos(1)));
        script.add(YStreamEvent.chunk("APP", "ORDERS", pos(1)));
        when(lifecycle.ensure(eq(PROJECT), anyList(), any()))
                .thenReturn(new Outcome(SERVICE, ANCHOR, false));
        when(clientFactory.open(any(), eq(SERVICE), eq(ANCHOR))).thenReturn(adapter(script));

        consumer.run();

        verify(taskStore).recordCdcFailure(eq(PROJECT),
                contains(CdcFailureClassifier.Kind.YSTREAM_BLOCKED.name()));
    }

    /**
     * Every other engine aggregates its applied rows into the per-table change-log windows
     * and advances the project's last-sync stamp when a window carries rows. YStream never
     * created the logger, so its change log stayed silent and "last sync" never moved even
     * while rows landed.
     */
    @Test
    void appliedRowsAreAggregatedIntoTheChangeLogAndAdvanceLastSync() throws Exception {
        Deque<YStreamEvent> script = new ArrayDeque<>();
        script.add(YStreamEvent.begin(pos(1)));
        script.add(insert("ORDERS", row(1, "a"), pos(1)));
        script.add(YStreamEvent.commit(pos(2)));
        script.add(YStreamEvent.chunk("APP", "ORDERS", pos(9)));   // ends the run

        when(lifecycle.ensure(eq(PROJECT), anyList(), any()))
                .thenReturn(new Outcome(SERVICE, ANCHOR, false));
        when(clientFactory.open(any(), any(), any())).thenReturn(adapter(script));

        consumer.run();

        verify(taskStore).markCdcDataApplied(PROJECT);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<java.util.List<com.qqmu.jync.service.sync.SyncStateWriter.LogRow>> batch =
                ArgumentCaptor.forClass(java.util.List.class);
        verify(stateWriter).recordLogBatch(eq(PROJECT), batch.capture());
        com.qqmu.jync.service.sync.SyncStateWriter.LogRow logged = batch.getValue().get(0);
        assertThat(logged.objectType()).isEqualTo(com.qqmu.jync.model.ObjectType.DATA);
        assertThat(logged.changeType()).isEqualTo(com.qqmu.jync.model.ChangeType.INFO);
        assertThat(logged.details()).contains("1 upserts");
    }

    private static YStreamClientAdapter adapter(Deque<YStreamEvent> script) {
        return new YStreamClientAdapter() {
            @Override
            public YStreamEvent next() {
                return script.poll();
            }

            @Override
            public void setAppliedPosition(YStreamPosition position) {
                // the source's acknowledgement is not under test here
            }

            @Override
            public void close() {
                // nothing to release in the fake
            }
        };
    }

    /** Plays the script, then fails the stream the way a dropped connection would. */
    private static YStreamClientAdapter failingAfter(Deque<YStreamEvent> script,
                                                     Exception failure) {
        return new YStreamClientAdapter() {
            @Override
            public YStreamEvent next() throws Exception {
                YStreamEvent event = script.poll();
                if (event == null) {
                    throw failure;
                }
                return event;
            }

            @Override
            public void setAppliedPosition(YStreamPosition position) {
                // the acknowledgement is not under test here
            }

            @Override
            public void close() {
                // nothing to release in the fake
            }
        };
    }

    /** The lifecycle port is not under test here; the consumer's call to it is. */
    private static final class FakeOps implements YStreamServiceOps {
        private final java.util.List<String> added;

        FakeOps(java.util.List<String> added) {
            this.added = added;
        }

        @Override
        public java.util.List<YStreamServiceAdmin.Service> services(long projectId) {
            return java.util.List.of();
        }

        @Override
        public void create(String serviceName) {
        }

        @Override
        public void addTables(String serviceName, java.util.List<String> qualifiedTables) {
            if (added != null) {
                added.addAll(qualifiedTables);
            }
        }

        @Override
        public void start(String serviceName) {
        }

        @Override
        public void stop(String serviceName) {
        }

        @Override
        public void drop(YStreamServiceAdmin.Service service) {
        }

        @Override
        public java.util.Set<String> captured(String serviceName) {
            return java.util.Set.of();
        }
    }
}
