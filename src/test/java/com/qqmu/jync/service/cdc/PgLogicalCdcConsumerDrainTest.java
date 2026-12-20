package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayDeque;
import java.util.Deque;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * F-11(docker 实证 postgres:16):pg_logical_slot_get_changes 的消费<b>不挂在外层
 * 事务上</b> —— confirmed_flush_lsn 在函数执行时立即推进,ROLLBACK 不回卷。旧实现
 * 依赖「失败 rollback → 下周期重读」:毒事务(如目标缺列 42703)只失败一次就从 slot
 * 永久消失,之后数百周期读到空 slot,行永远丢失。实证序列:
 *
 * <pre>
 * BEGIN; SELECT ... pg_logical_slot_get_changes(...); ROLLBACK;
 * → confirmed_flush_lsn 照推进;新事务再读 → 0 rows
 * </pre>
 *
 * <p>契约(本测试钉住):
 * <ul>
 *   <li>drain 用 {@code pg_logical_slot_peek_changes}(非破坏读),不用 get_changes;</li>
 *   <li>一个 peek 批次里的事务都完成目标 commit + 本地位点后,才按批次最后一个 COMMIT
 *       LSN 调一次 {@code pg_replication_slot_advance(slot, commitLsn)} 显式确认 ——
 *       该调用效果同样不支持事务回滚(实证),故顺序不可提前;</li>
 *   <li>flush 失败 / 半事务:绝不 advance,下周期 peek 原样拿到同一事务,幂等重放;</li>
 *   <li>行数预算切断事务后再次 peek,同一事务会从头返回:BEGIN 时必须清掉半截缓冲,
 *       不得把同一行重复落两次;</li>
 *   <li>空事务(BEGIN 紧跟 COMMIT)也必须确认,否则 slot 永不前进、无限重复 peek。</li>
 * </ul>
 */
class PgLogicalCdcConsumerDrainTest {

    private static final String H2_URL =
            "jdbc:h2:mem:pg_drain;DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";
    private Connection source;          // mock:slot 流由脚本驱动
    private PreparedStatement peekPs;
    private PreparedStatement advancePs;
    private final Deque<ResultSet> script = new ArrayDeque<>();
    private final java.util.concurrent.atomic.AtomicLong clock =
            new java.util.concurrent.atomic.AtomicLong(1_700_000_000_000L);
    private CdcPositionStore positionStore;
    private DataSourceManager dataSourceManager;
    private SyncProperties properties;
    private MetadataReader reader;
    private PgLogicalCdcConsumer consumer;
    private CdcRuntimeStats stats;
    private SyncConfig config;
    /** Every target connection the provider handed out, so leaks are visible. */
    private final java.util.List<Connection> openedTargets = new java.util.ArrayList<>();

    private static ColumnMeta column(String name, int jdbcType, boolean pk) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setPrimaryKey(pk);
        return column;
    }

    /** 一次 peek 调用的返回行:[lsn, test_decoding 文本]。 */
    private void scriptCall(String[]... rows) throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        String[] lsns = new String[rows.length];
        String[] datas = new String[rows.length];
        for (int i = 0; i < rows.length; i++) {
            lsns[i] = rows[i][0];
            datas[i] = rows[i][1];
        }
        int[] row = {-1};
        when(rs.next()).thenAnswer(inv -> ++row[0] < lsns.length);
        if (rows.length > 0) {
            when(rs.getString(1)).thenAnswer(inv -> lsns[row[0]]);
            when(rs.getString(2)).thenAnswer(inv -> datas[row[0]]);
        }
        script.add(rs);
    }

    /** 目标端每次开新连接 — flushTransaction 用完即 close,不能共享同一对象。 */
    private static Connection h2conn() throws SQLException {
        return DriverManager.getConnection(H2_URL, "sa", "");
    }

    @BeforeEach
    void setUp() throws SQLException {
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }

        source = mock(Connection.class);
        when(source.getAutoCommit()).thenReturn(true);
        peekPs = mock(PreparedStatement.class);
        advancePs = mock(PreparedStatement.class);
        when(source.prepareStatement(contains("peek_changes"))).thenReturn(peekPs);
        when(source.prepareStatement(contains("slot_advance"))).thenReturn(advancePs);
        when(peekPs.executeQuery()).thenAnswer(inv -> script.poll());
        ResultSet advanceRs = mock(ResultSet.class);
        when(advanceRs.next()).thenReturn(true);
        // Echo the requested LSN as end_lsn, as a real PG server does.
        String[] requestedLsn = new String[1];
        org.mockito.Mockito.doAnswer(inv -> {
            requestedLsn[0] = inv.getArgument(1);
            return null;
        }).when(advancePs).setString(eq(2), anyString());
        when(advanceRs.getString(1)).thenAnswer(inv -> requestedLsn[0]);
        when(advancePs.executeQuery()).thenReturn(advanceRs);

        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("id");
        reader = mock(MetadataReader.class);
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(meta);

        config = new SyncConfig();
        stats = new CdcRuntimeStats(clock::get);
        SyncContext ctx = SyncContext.builder()
                .config(config)
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .sourceReader(reader)
                .connectionProvider(cfg -> {
                    try {
                        Connection conn = h2conn();
                        openedTargets.add(conn);
                        return conn;
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();

        positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(anyLong())).thenReturn(true);
        dataSourceManager = mock(DataSourceManager.class);
        when(dataSourceManager.getConnection(any())).thenReturn(source);
        properties = new SyncProperties();
        // The per-transaction contract this class pins predates the default-on group commit.
        properties.getCdc().getPg().setGroupCommit(false);

        Project project = new Project();
        project.setId(1L);
        project.setName("pg-1");
        consumer = new PgLogicalCdcConsumer(project,
                mock(SyncLockService.LockHandle.class), ctx, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager,
                stats, properties);
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }
    }

    private int targetRowCount() throws SQLException {
        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static final String BEGIN = "BEGIN 12345";
    private static final String COMMIT = "COMMIT 12345";
    private static String insert(long id, String name) {
        return "table public.orders: INSERT: id[bigint]:" + id + " name[text]:'" + name + "'";
    }

    private static String delete(long id) {
        return "table public.orders: DELETE: id[bigint]:" + id;
    }

    /** 目标端现存主键(升序),用于断言事务净效果。 */
    private java.util.List<Long> targetIds() throws SQLException {
        java.util.List<Long> ids = new java.util.ArrayList<>();
        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id FROM orders ORDER BY id")) {
            while (rs.next()) {
                ids.add(rs.getLong(1));
            }
        }
        return ids;
    }

    /**
     * {@code pg_replication_slot_advance} answers one row on every server the probe admits.
     * If it ever answers none, the slot did NOT move: the old code ignored the empty result
     * and moved its own idea of the position, so every later cycle re-peeked the same
     * transaction with nothing on the panel to show it. Treat it as a failed cycle — the
     * rows already applied are replayed idempotently, exactly like any other retry.
     */
    @Test
    void anAdvanceThatReturnsNoRowFailsTheCycleInsteadOfStallingSilently() throws Exception {
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", COMMIT});
        ResultSet noRow = mock(ResultSet.class);
        when(noRow.next()).thenReturn(false);
        when(advancePs.executeQuery()).thenReturn(noRow);

        assertThatThrownBy(() -> consumer.drain(source, "jync_1"))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("jync_1");

        // The target write happened before the advance; the next cycle replays it.
        assertThat(targetRowCount()).isEqualTo(1);
    }

    @Test
    void deleteThenInsertOfTheSameKeyWithinOneTransactionKeepsTheRow() throws Exception {
        // REPLACE 语义:同一事务里 DELETE 1 → INSERT 1,源端净效果是行存在。
        // flush 先应用全部 upsert 再应用全部 delete,不折叠时最后落的 DELETE 把刚写的行删掉。
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", delete(1)},
                new String[]{"0/1002", insert(1L, "back")},
                new String[]{"0/1003", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).containsExactly(1L);
    }

    @Test
    void aDeleteBeforeAMetadataRefreshStillFoldsAgainstTheReinsertedRow() throws Exception {
        // 源端 ADD COLUMN 之后,一个事务里 DELETE 1 → INSERT 1(REPLACE 语义的手写版):
        // DELETE 的键集只有主键,旧的缓存绑定仍然"描述"它;INSERT 带着新列,不等于旧绑定的
        // 列集,于是触发 refresh,拿到一个新的 CdcTableBinding 对象。缓冲按 binding 对象
        // 身份分桶,这一删一插就落到两个桶里,折叠失效 —— flush 先 upsert 再 delete,
        // 源端仍然存在的行在目标端被删掉,而且没有任何日志。refresh 时必须把已缓冲的
        // DELETE 迁到新绑定上,折叠才看得见它们是同一个主键。
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("ALTER TABLE orders ADD COLUMN note VARCHAR(64)");
        }
        TableMeta stale = new TableMeta();
        stale.setName("orders");
        stale.getColumns().add(column("id", Types.BIGINT, true));
        stale.getColumns().add(column("name", Types.VARCHAR, false));
        stale.getPrimaryKeys().add("id");
        TableMeta widened = new TableMeta();
        widened.setName("orders");
        widened.getColumns().add(column("id", Types.BIGINT, true));
        widened.getColumns().add(column("name", Types.VARCHAR, false));
        widened.getColumns().add(column("note", Types.VARCHAR, false));
        widened.getPrimaryKeys().add("id");
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(stale, widened);

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", delete(1)},
                new String[]{"0/1002", "table public.orders: INSERT: id[bigint]:1"
                        + " name[text]:'back' note[text]:'n'"},
                new String[]{"0/1003", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).containsExactly(1L);
    }

    @Test
    void twoSchemaChangesInARowKeepBothRowsInsteadOfSkippingTheSecond() throws Exception {
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("ALTER TABLE orders ADD COLUMN note VARCHAR(64)");
            st.execute("ALTER TABLE orders ADD COLUMN extra VARCHAR(64)");
        }
        TableMeta stale = new TableMeta();
        stale.setName("orders");
        stale.getColumns().add(column("id", Types.BIGINT, true));
        stale.getColumns().add(column("name", Types.VARCHAR, false));
        stale.getPrimaryKeys().add("id");
        TableMeta widened = new TableMeta();
        widened.setName("orders");
        widened.getColumns().add(column("id", Types.BIGINT, true));
        widened.getColumns().add(column("name", Types.VARCHAR, false));
        widened.getColumns().add(column("note", Types.VARCHAR, false));
        widened.getPrimaryKeys().add("id");
        TableMeta widenedAgain = new TableMeta();
        widenedAgain.setName("orders");
        widenedAgain.getColumns().add(column("id", Types.BIGINT, true));
        widenedAgain.getColumns().add(column("name", Types.VARCHAR, false));
        widenedAgain.getColumns().add(column("note", Types.VARCHAR, false));
        widenedAgain.getColumns().add(column("extra", Types.VARCHAR, false));
        widenedAgain.getPrimaryKeys().add("id");
        when(reader.readTable(any(), anyString(), anyString()))
                .thenReturn(stale, widened, widenedAgain);

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders: INSERT: id[bigint]:1"
                        + " name[text]:'a' note[text]:'n1'"},
                new String[]{"0/1002", "table public.orders: INSERT: id[bigint]:2"
                        + " name[text]:'b' note[text]:'n2' extra[text]:'e2'"},
                new String[]{"0/1003", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).containsExactly(1L, 2L);
        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT extra FROM orders WHERE id = 2")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("e2");
        }
    }

    @Test
    void aRowCarryingAColumnDroppedFromSourceMetadataStillAppliesTheRest() throws Exception {
        // A transaction committed before DROP COLUMN can be replayed after a restart when
        // the fresh metadata no longer lists the column. Project the stale value away and
        // apply the remaining columns; retrying the same row forever would stall the slot.
        TableMeta withoutNote = new TableMeta();
        withoutNote.setName("orders");
        withoutNote.getColumns().add(column("id", Types.BIGINT, true));
        withoutNote.getColumns().add(column("name", Types.VARCHAR, false));
        withoutNote.getPrimaryKeys().add("id");
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(withoutNote);

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders: INSERT: id[bigint]:1"
                        + " name[text]:'a' note[text]:'dropped'"},
                new String[]{"0/1002", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).containsExactly(1L);
        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT name FROM orders WHERE id = 1")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("a");
        }
    }

    @Test
    void truncateEmptiesTheTargetAndLaterInsertsInTheSameTransactionLand() throws Exception {
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("INSERT INTO orders VALUES (1, 'old')");
            st.execute("INSERT INTO orders VALUES (2, 'old2')");
        }
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders: TRUNCATE: restart_seqs cascade"},
                new String[]{"0/1002", insert(3L, "new")},
                new String[]{"0/1003", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).containsExactly(3L);
    }

    @Test
    void truncateAfterInsertInTheSameTransactionLeavesTheTargetEmpty() throws Exception {
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "transient")},
                new String[]{"0/1002", "table public.orders: TRUNCATE: (no-flags)"},
                new String[]{"0/1003", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).isEmpty();
    }

    @Test
    void insertThenDeleteOfTheSameKeyWithinOneTransactionLeavesNoRow() throws Exception {
        // 反方向:INSERT 1 → DELETE 1,净效果是行不存在(折叠后只剩 delete)。
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")},
                new String[]{"0/1002", delete(1)},
                new String[]{"0/1003", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).isEmpty();
    }

    @Test
    void updateThatMovesThePrimaryKeyRemovesTheOldTargetRow() throws Exception {
        // 主键 1→2:old-key 镜像必须变成旧主键的 DELETE,否则目标端同时留下 1 和 2。
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", "table public.orders: UPDATE:"
                        + " old-key: id[bigint]:1 name[text]:'a'"
                        + " new-tuple: id[bigint]:2 name[text]:'a'"},
                new String[]{"0/1003", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(targetIds()).containsExactly(2L);
    }

    @Test
    void successfulTransactionFlushesTargetThenAdvancesSlotToCommitLsn() throws Exception {
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")},
                new String[]{"0/1002", COMMIT});

        int total = consumer.drain(source, "jync_1");

        assertThat(total).isEqualTo(3);
        assertThat(targetRowCount()).isEqualTo(1);
        // 顺序钉死:目标落库 → 本地位点 → slot 确认。slot 位点取 COMMIT 行 LSN。
        InOrder order = inOrder(source, positionStore, advancePs);
        order.verify(source).setAutoCommit(false);
        // flushTransaction persists the position for a transaction that carried rows; the
        // COMMIT branch only persists an empty transaction's LSN. Both precede the batched
        // slot advance.
        order.verify(positionStore, times(1)).advanceLsn(eq(1L), anyString());
        order.verify(advancePs).setString(eq(1), eq("jync_1"));
        order.verify(advancePs).setString(eq(2), eq("0/1002"));
        order.verify(advancePs).executeQuery();
        verify(source, never()).rollback();
        // 提交后的目标连接必须归还池；否则每个事务泄漏一个连接，池耗尽后同库其它任务卡死。
        assertThat(openedTargets).isNotEmpty();
        for (Connection conn : openedTargets) {
            assertThat(conn.isClosed()).as("target connection returned to the pool").isTrue();
        }
    }

    /**
     * A busy batch used to pay one {@code pg_replication_slot_advance} round trip per
     * source transaction. Commits are now acknowledged once per peek batch, to its last
     * COMMIT LSN — the target commits and the local position writes still happen per
     * transaction, so a crash before the batched advance replays them idempotently.
     */
    @Test
    void twoTransactionsInOnePeekAdvanceTheSlotOnceToTheLastCommit() throws Exception {
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", COMMIT},
                new String[]{"0/1003", BEGIN},
                new String[]{"0/1004", insert(2L, "b")},
                new String[]{"0/1005", COMMIT});

        int total = consumer.drain(source, "jync_1");

        assertThat(total).isEqualTo(6);
        assertThat(targetRowCount()).isEqualTo(2);
        // One persistence call per transaction that carried rows (flushTransaction); the
        // COMMIT branch no longer advances the same LSN a second time.
        verify(positionStore, times(2)).advanceLsn(eq(1L), anyString());
        verify(advancePs, times(1)).executeQuery();
        verify(advancePs).setString(2, "0/1005");
    }

    /**
     * Opt-in group commit: the source transactions of one peek batch land in one target
     * transaction, the local position is written once (the last COMMIT), and the slot still
     * advances once to that LSN.
     */
    @Test
    void groupCommitAppliesOnePeekBatchAsOneTargetTransaction() throws Exception {
        properties.getCdc().getPg().setGroupCommit(true);
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", COMMIT},
                new String[]{"0/1003", BEGIN},
                new String[]{"0/1004", insert(2L, "b")},
                new String[]{"0/1005", COMMIT});

        int total = consumer.drain(source, "jync_1");

        assertThat(total).isEqualTo(6);
        assertThat(targetIds()).containsExactly(1L, 2L);
        // One target transaction for both source transactions.
        assertThat(openedTargets).hasSize(1);
        // One local position write, to the batch's last COMMIT.
        verify(positionStore, times(1)).advanceLsn(eq(1L), eq("0/1005"));
        verify(advancePs, times(1)).setString(eq(2), eq("0/1005"));
        verify(advancePs, times(1)).executeQuery();
        for (Connection conn : openedTargets) {
            assertThat(conn.isClosed()).as("target connection returned to the pool").isTrue();
        }
    }

    /**
     * A peek cut inside a source transaction must not publish the complete transactions that
     * precede the cut: they share the buffer with rows the source never committed. The whole
     * batch is discarded and re-peeked, and nothing is acknowledged.
     */
    @Test
    void pollingReadsTheRowLsnOnlyForCommitRows() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        String[] lines = {BEGIN, insert(1L, "a"), COMMIT};
        int[] row = {-1};
        when(rs.next()).thenAnswer(inv -> ++row[0] < lines.length);
        when(rs.getString(1)).thenAnswer(inv -> "0/100" + row[0]);
        when(rs.getString(2)).thenAnswer(inv -> lines[row[0]]);
        script.add(rs);

        consumer.drain(source, "jync_1");

        verify(rs, times(1)).getString(1);
        verify(rs, times(3)).getString(2);
        verify(positionStore, times(1)).advanceLsn(eq(1L), eq("0/1002"));
    }

    @Test
    void groupCommitDiscardsABatchCutInsideATransaction() throws Exception {
        properties.getCdc().getPg().setGroupCommit(true);
        properties.getCdc().getPg().setBatchSize(2);
        // First peek: one complete transaction, then a BEGIN+row without COMMIT.
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", COMMIT},
                new String[]{"0/1003", BEGIN},
                new String[]{"0/1004", insert(2L, "b")});
        // The re-peek returns both transactions, now complete.
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", COMMIT},
                new String[]{"0/1003", BEGIN},
                new String[]{"0/1004", insert(2L, "b")},
                new String[]{"0/1005", COMMIT});
        scriptCall(); // slot empty

        int total = consumer.drain(source, "jync_1");

        assertThat(total).isEqualTo(11);
        assertThat(targetIds()).containsExactly(1L, 2L);
        assertThat(openedTargets).hasSize(1);
        verify(peekPs, times(3)).executeQuery();
        verify(advancePs, times(1)).setString(eq(2), eq("0/1005"));
        verify(advancePs, times(1)).executeQuery();
    }

    /** An empty batch under group commit still moves the local position with the slot. */
    @Test
    void groupCommitStillPersistsAnEmptyTransactionPosition() throws Exception {
        properties.getCdc().getPg().setGroupCommit(true);
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1002", COMMIT});

        int total = consumer.drain(source, "jync_1");

        assertThat(total).isEqualTo(2);
        assertThat(targetRowCount()).isZero();
        verify(positionStore, times(1)).advanceLsn(eq(1L), eq("0/1002"));
        verify(advancePs, times(1)).setString(eq(2), eq("0/1002"));
        verify(advancePs, times(1)).executeQuery();
    }

    @Test
    void theCommitTimestampBecomesTheMeasuredLag() throws Exception {
        // include-timestamp 让 COMMIT 行带上源提交时刻;用它量延迟才是「处理时已经迟了
        // 多久」。旧实现传「现在」,不管落后多少永远读到 0。
        stats.setConnected(true);                       // connectedAt = t0
        long commitAt = clock.get();
        clock.addAndGet(90_000L);                       // 90 秒后才处理到这笔提交
        String commit = "COMMIT 12345 (at " + pgTimestamp(commitAt) + ")";
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")},
                new String[]{"0/1002", commit});

        consumer.drain(source, "jync_1");

        assertThat(stats.lagSeconds()).isEqualTo(90L);
        assertThat(stats.snapshot().get("lastEventAt"))
                .isEqualTo(java.time.Instant.ofEpochMilli(clock.get()));
    }

    private static String pgTimestamp(long epochMillis) {
        return java.time.OffsetDateTime.ofInstant(
                        java.time.Instant.ofEpochMilli(epochMillis),
                        java.time.ZoneId.systemDefault())
                .format(java.time.format.DateTimeFormatter.ofPattern(
                        "yyyy-MM-dd HH:mm:ss.SSSSSSxxx"));
    }

    @Test
    void aTransactionOverTheBufferCapFailsFatalAndAdvancesNothing() throws Exception {
        // 一个源事务 = 一个目标提交,行必须全部驻留内存等 COMMIT。越过上限时 drain 必须
        // 直接失败(分类为 TRANSACTION_TOO_LARGE 而非可重试):重连只会重放同一事务。
        properties.getCdc().setMaxTransactionRows(1);
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", insert(2L, "b")},
                new String[]{"0/1003", COMMIT});

        assertThatThrownBy(() -> consumer.drain(source, "jync_1"))
                .isInstanceOf(CdcTransactionBudget.CdcTransactionTooLargeException.class)
                .hasMessageContaining(CdcTransactionBudget.TOO_LARGE_MARKER);

        assertThat(targetRowCount()).isZero();
        verify(advancePs, never()).executeQuery();
        verify(positionStore, never()).advanceLsn(anyLong(), anyString());
    }

    @Test
    void targetFailureRollsBackAndNeverAdvancesSlot() throws Exception {
        // 目标端开不出连接 → drain 抛出;slot 必须原样不动,下周期 peek 重读同事务。
        SyncContext brokenCtx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .sourceReader(mock(MetadataReader.class))
                .connectionProvider(cfg -> { throw new SQLException("target down"); })
                .build();
        Project project = new Project();
        project.setId(1L);
        project.setName("pg-1");
        PgLogicalCdcConsumer broken = new PgLogicalCdcConsumer(project,
                mock(SyncLockService.LockHandle.class), brokenCtx, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager,
                new CdcRuntimeStats(), properties);
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("id");
        when(((MetadataReader) brokenCtx.getSourceReader())
                .readTable(any(), anyString(), anyString())).thenReturn(meta);
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")},
                new String[]{"0/1002", COMMIT});

        assertThatThrownBy(() -> broken.drain(source, "jync_1"))
                .isInstanceOf(SQLException.class);

        verify(advancePs, never()).executeQuery();
        verify(source).rollback();
        verify(positionStore, never()).advanceLsn(anyLong(), anyString());
        assertThat(targetRowCount()).isZero();
    }

    @Test
    void halfTransactionIsNeverFlushedAndSlotIsNotAdvanced() throws Exception {
        // peek 只拿到 BEGIN+INSERT(下一调用 slot 空):半事务不得落目标,不得 advance。
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")});
        scriptCall(); // 第二次 peek:slot 已空

        int total = consumer.drain(source, "jync_1");

        // 没有提交任何事务 = 没有进展：返回 0 让 run() 走空闲间隔，
        // 返回已 peek 行数会按繁忙轮零延迟重读。
        assertThat(total).isZero();
        assertThat(targetRowCount()).isZero();
        verify(advancePs, never()).executeQuery();
        verify(source).rollback();
        verify(positionStore, never()).advanceLsn(anyLong(), anyString());
    }

    @Test
    void aTransactionThatIsAlwaysTruncatedAtTheBudgetIsRetriedOnlyAFewTimes() throws Exception {
        // peek always restarts at confirmed_flush, so a server that keeps truncating the same
        // transaction at max_changes returns BEGIN + the same batchSize rows on every call.
        // Re-peeking without a bound is a livelock that re-reads those rows forever without
        // reaching COMMIT; the cycle must give up after a few attempts and let the next
        // drain retry from the same position.
        properties.getCdc().getPg().setBatchSize(2);
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")});
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")});
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")});

        int total = consumer.drain(source, "jync_1");

        // 放弃被截断的事务时同样没有提交，必须按空闲计，否则 run() 会零延迟反复重读。
        assertThat(total).isZero();
        assertThat(targetRowCount()).isZero();
        verify(peekPs, times(3)).executeQuery();
        verify(advancePs, never()).executeQuery();
        verify(positionStore, never()).advanceLsn(anyLong(), anyString());
        verify(source).rollback();
    }

    @Test
    void cutoffMidTransactionRepeeksWholeTransactionAndAdvancesAtCommit() throws Exception {
        // batchSize=2:首次 peek 到 BEGIN+INSERT 满预算;二次 peek 整个事务从头返回
        // (BEGIN 再来)——半截缓冲必须丢弃重建,id=1 不得落两次。
        properties.getCdc().getPg().setBatchSize(2);
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")});
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "x")},
                new String[]{"0/1002", insert(2L, "y")},
                new String[]{"0/1003", COMMIT});
        scriptCall(); // 提交后槽已空:满批之后还要再 peek 一次才能判定槽空

        int total = consumer.drain(source, "jync_1");

        assertThat(total).isEqualTo(6);
        assertThat(targetRowCount()).isEqualTo(2);
        verify(peekPs, times(3)).executeQuery();
        verify(advancePs, times(1)).setString(eq(2), eq("0/1003"));
        verify(advancePs, times(1)).executeQuery();
        verify(source, never()).rollback();
    }

    @Test
    void emptyTransactionIsStillConfirmedSoTheSlotMovesForward() throws Exception {
        // BEGIN 紧跟 COMMIT、无数据行:不 advance 会让这个空事务每次 peek 都回来,
        // slot 永远不动。空事务也必须确认到它的 COMMIT 位点。
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1002", COMMIT});

        int total = consumer.drain(source, "jync_1");

        assertThat(total).isEqualTo(2);
        assertThat(targetRowCount()).isZero();
        verify(advancePs, times(1)).setString(eq(2), eq("0/1002"));
        verify(advancePs, times(1)).executeQuery();
    }

    @Test
    void aColumnAddedOnTheSourceAfterTheBindingWasCachedStillLands() throws Exception {
        // 逻辑复制槽的流里没有 DDL 事件(test_decoding 只发行变更),消费者构建 binding 时
        // 读一次源端元数据后永久缓存。源库 ADD COLUMN 之后,新行的 INSERT 带着新列,而
        // 旧 binding 的列清单里没有它 —— upsert 语句整句都不含该列,值静默丢失,既不报错
        // 也不计数,永远不会自愈。行形状与缓存元数据不一致是唯一的信号:必须借此重读。
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("ALTER TABLE orders ADD COLUMN note VARCHAR(64)");
        }
        TableMeta withNote = new TableMeta();
        withNote.setName("orders");
        withNote.getColumns().add(column("id", Types.BIGINT, true));
        withNote.getColumns().add(column("name", Types.VARCHAR, false));
        withNote.getColumns().add(column("note", Types.VARCHAR, false));
        withNote.getPrimaryKeys().add("id");
        // 第一次读(构建缓存)是 DDL 之前的形状,之后是 DDL 之后的形状。
        when(reader.readTable(any(), anyString(), anyString()))
                .thenReturn(ordersMeta(), withNote);

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders: INSERT: id[bigint]:1"
                        + " name[text]:'a' note[text]:'hello'"},
                new String[]{"0/1002", COMMIT});

        consumer.drain(source, "jync_1");

        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT note FROM orders WHERE id = 1")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("hello");
        }
        verify(reader, times(2)).readTable(any(), anyString(), anyString());
    }

    @Test
    void aColumnDroppedOnTheSourceStopsBeingNulledOnTheTarget() throws Exception {
        // 反方向:源库 DROP COLUMN 之后,行里不再有该列。旧 binding 仍按旧列清单构建
        // upsert —— 缺失的列被绑成 NULL,目标端已有的值被凭空抹掉。行形状不一致同样是
        // 唯一信号:刷新后 upsert 只触及仍然存在的列。
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("ALTER TABLE orders ADD COLUMN note VARCHAR(64)");
            st.execute("INSERT INTO orders (id, name, note) VALUES (1, 'a', 'keep me')");
        }
        TableMeta withNote = new TableMeta();
        withNote.setName("orders");
        withNote.getColumns().add(column("id", Types.BIGINT, true));
        withNote.getColumns().add(column("name", Types.VARCHAR, false));
        withNote.getColumns().add(column("note", Types.VARCHAR, false));
        withNote.getPrimaryKeys().add("id");
        when(reader.readTable(any(), anyString(), anyString()))
                .thenReturn(withNote, ordersMeta());

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders: UPDATE:"
                        + " id[bigint]:1 name[text]:'renamed'"},
                new String[]{"0/1002", COMMIT});

        consumer.drain(source, "jync_1");

        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT name, note FROM orders WHERE id = 1")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("renamed");
            assertThat(rs.getString(2)).isEqualTo("keep me");
        }
        verify(reader, times(2)).readTable(any(), anyString(), anyString());
    }

    /**
     * 刷新之后仍凑不齐 binding 列的行(元数据比行宽):槽里可能重放一条 DDL 之前提交的
     * 行 —— slot 在基线之前创建,基线期间源库 ADD COLUMN,基线读到的元数据已是新形状,
     * 而流里先到的是旧元组的行。upsert 会为缺的列绑 NULL,把目标上已有的值(基线的
     * ADD COLUMN 默认值)静默抹掉,且每一行都这样。SQL Server 侧遇到同类情形整段跳过
     * 并计数;PG 这里必须同样跳过这一行(不落 NULL),计入 skippedUnsupported,
     * 位点照常前进(重试同一行只会重复抹一遍)。
     */
    @Test
    void aRowThatOmitsABindingColumnIsSkippedInsteadOfNullingTheTarget() throws Exception {
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("ALTER TABLE orders ADD COLUMN note VARCHAR(64)");
            st.execute("INSERT INTO orders (id, name, note) VALUES (1, 'a', 'keep me')");
        }
        // 源端元数据永远是 DDL 之后的三列形状(基线读在 ADD COLUMN 之后)。
        TableMeta withNote = new TableMeta();
        withNote.setName("orders");
        withNote.getColumns().add(column("id", Types.BIGINT, true));
        withNote.getColumns().add(column("name", Types.VARCHAR, false));
        withNote.getColumns().add(column("note", Types.VARCHAR, false));
        withNote.getPrimaryKeys().add("id");
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(withNote);

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders: UPDATE:"
                        + " id[bigint]:1 name[text]:'renamed'"},
                new String[]{"0/1002", COMMIT});

        consumer.drain(source, "jync_1");

        try (Connection c = h2conn();
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT note FROM orders WHERE id = 1")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1))
                    .as("缺列的行不得把目标上已有的值绑成 NULL")
                    .isEqualTo("keep me");
        }
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(1L);
        // 跳过不是停滞:行不可能自己补齐,位点照常确认(SQL Server 的同类策略)。
        verify(advancePs, times(1)).executeQuery();
    }

    /** 未修改的 TOAST 列:test_decoding 打印占位符,真实值不在流里。 */
    private static String toastUpdate(long id, String name) {
        return "table public.orders: UPDATE: id[bigint]:" + id
                + " name[text]:'" + name + "' body[text]:unchanged-toast-datum";
    }

    @Test
    void unchangedToastRowsThatCannotBeAppliedAreCountedPerTable() throws Exception {
        // 默认开启部分列更新,但这三行在主键 1/2/3 上目标都没有对应的行:缺值的行不能
        // 插入,只能像旧语义一样按表计入 missing-Lob(CDC 状态面板可见),等重载补齐。
        scriptCall(
                new String[]{"0/2000", BEGIN},
                new String[]{"0/2001", toastUpdate(1, "a")},
                new String[]{"0/2002", toastUpdate(2, "b")},
                new String[]{"0/2003", toastUpdate(3, "c")},
                new String[]{"0/2004", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(stats.getSkippedMissingLob()).isEqualTo(3);
        assertThat(stats.missingLobByTable()).containsEntry("public.orders", 3L);
    }

    @Test
    void toastRowsOfTablesOutsideTheProjectAreNotCounted() throws Exception {
        // 槽解码整个数据库:其他表的 TOAST 行与本项目无关,既不是本项目的丢数,
        // 也不该把通用计数推高(更不该参与 strike-out)。
        config.getTables().add("orders");
        scriptCall(
                new String[]{"0/2000", BEGIN},
                new String[]{"0/2001", "table public.audit_log: UPDATE: id[bigint]:1"
                        + " body[text]:unchanged-toast-datum"},
                new String[]{"0/2002", COMMIT});

        consumer.drain(source, "jync_1");

        assertThat(stats.getSkippedMissingLob()).isZero();
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(0L);
    }

    /** 目标表 orders 的原始形状:id 主键 + name。 */
    private static TableMeta ordersMeta() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("id");
        return meta;
    }

    @Test
    void multiplePeekBatchesInOneCycleReuseThePreparedStatementAndBindings() throws Exception {
        properties.getCdc().getPg().setBatchSize(2L);
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", insert(2L, "b")},
                new String[]{"0/1003", COMMIT});
        scriptCall(); // second peek returns nothing and ends the cycle

        consumer.drain(source, "jync_1");

        verify(source, times(1)).prepareStatement(contains("peek_changes"));
        verify(peekPs, times(1)).setString(1, "jync_1");
        verify(peekPs, times(1)).setLong(2, 2L);
        verify(peekPs, times(2)).executeQuery();
        assertThat(targetIds()).containsExactly(1L, 2L);
    }

    @Test
    void repeatedDrainCyclesReuseTheCachedPeekStatementOnTheSameConnection() throws Exception {
        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", insert(1L, "a")},
                new String[]{"0/1002", COMMIT});
        scriptCall(
                new String[]{"0/2000", BEGIN},
                new String[]{"0/2001", insert(2L, "b")},
                new String[]{"0/2002", COMMIT});

        consumer.drain(source, "jync_1");
        consumer.drain(source, "jync_1");

        verify(source, times(1)).prepareStatement(contains("peek_changes"));
        verify(peekPs, times(1)).setString(1, "jync_1");
        verify(peekPs, times(2)).executeQuery();
        assertThat(targetIds()).containsExactly(1L, 2L);
    }

    @Test
    void leafPartitionRowsAreAppliedThroughTheSelectedParent() throws Exception {
        config.getTables().add("orders");
        Connection catalog = mock(Connection.class);
        PreparedStatement catalogPs = mock(PreparedStatement.class);
        ResultSet catalogRs = mock(ResultSet.class);
        when(catalogRs.next()).thenReturn(true, false);
        when(catalogRs.getString(1)).thenReturn("public");
        when(catalogRs.getString(2)).thenReturn("orders_p2026");
        when(catalogRs.getString(3)).thenReturn("public");
        when(catalogRs.getString(4)).thenReturn("orders");
        when(catalogPs.executeQuery()).thenReturn(catalogRs);
        when(catalog.prepareStatement(contains("pg_inherits"))).thenReturn(catalogPs);
        consumer.refreshPartitionMap(catalog);

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders_p2026: INSERT:"
                        + " id[bigint]:1 name[text]:'partitioned'"},
                new String[]{"0/1002", COMMIT});

        consumer.drain(source, "jync_1");

        verify(reader).readTable(any(), eq("public"), eq("orders"));
        assertThat(targetIds()).containsExactly(1L);
    }

    @Test
    void explicitlySelectedLeafPartitionStaysItsOwnTable() throws Exception {
        config.getTables().add("orders_p2026");
        try (Connection c = h2conn(); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE orders_p2026 (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }
        TableMeta leafMeta = ordersMeta();
        leafMeta.setName("orders_p2026");
        when(reader.readTable(any(), eq("public"), eq("orders_p2026"))).thenReturn(leafMeta);
        Connection catalog = mock(Connection.class);
        PreparedStatement catalogPs = mock(PreparedStatement.class);
        ResultSet catalogRs = mock(ResultSet.class);
        when(catalogRs.next()).thenReturn(true, false);
        when(catalogRs.getString(1)).thenReturn("public");
        when(catalogRs.getString(2)).thenReturn("orders_p2026");
        when(catalogRs.getString(3)).thenReturn("public");
        when(catalogRs.getString(4)).thenReturn("orders");
        when(catalogPs.executeQuery()).thenReturn(catalogRs);
        when(catalog.prepareStatement(contains("pg_inherits"))).thenReturn(catalogPs);
        consumer.refreshPartitionMap(catalog);

        scriptCall(
                new String[]{"0/1000", BEGIN},
                new String[]{"0/1001", "table public.orders_p2026: INSERT:"
                        + " id[bigint]:1 name[text]:'leaf'"},
                new String[]{"0/1002", COMMIT});

        consumer.drain(source, "jync_1");

        verify(reader).readTable(any(), eq("public"), eq("orders_p2026"));
        try (Connection c = h2conn(); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders_p2026")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isEqualTo(1);
        }
    }

    @Test
    void aTableWithoutAPrimaryKeyIsInspectedOnceNotOncePerRow() throws Exception {
        // 无主键表的事件无法应用(BindingSupplier 返回 null),但空结果不进缓存:
        // 每一条事件都要重新开一个源连接、重读一遍元数据、再打一行同样的 WARN。
        // 一条无主键的热表就是连接池 + 日志的双重风暴。SqlServerCdcConsumer 已用
        // 哨兵缓存空结果解决同一问题,PG 这里漏了。
        TableMeta noPk = new TableMeta();
        noPk.setName("nopk");
        noPk.getColumns().add(column("id", Types.BIGINT, false));
        when(reader.readTable(any(), eq("public"), eq("nopk"))).thenReturn(noPk);

        scriptCall(
                new String[]{"0/2000", BEGIN},
                new String[]{"0/2001", "table public.nopk: INSERT: id[bigint]:1"},
                new String[]{"0/2002", "table public.nopk: INSERT: id[bigint]:2"},
                new String[]{"0/2003", COMMIT});

        consumer.drain(source, "jync_1");

        verify(reader, times(1)).readTable(any(), eq("public"), eq("nopk"));
    }
}
