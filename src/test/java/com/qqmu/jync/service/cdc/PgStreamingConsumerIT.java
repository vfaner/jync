package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * 流式传输的端到端验收：真实 PostgreSQL 的 pgoutput 槽经 START_REPLICATION 推送到消费者，
 * 解码后写入 H2 目标，并按已提交 LSN 推进本地位点。
 * 显式运行：{@code mvn test -Dtest=PgStreamingConsumerIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class PgStreamingConsumerIT {

    private static final String H2_URL =
            "jdbc:h2:mem:pg_stream_consumer;DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";
    private static final String SLOT = "jync_1";

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("pgstreamconsumer")
                    .withUsername("jync")
                    .withPassword("jync")
                    .withCommand("postgres", "-c", "wal_level=logical");

    private CdcPositionStore positionStore;
    private SyncProperties properties;
    private PgLogicalCdcConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        try (Connection targets = h2(); Statement st = targets.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }

        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            st.execute("DROP TABLE IF EXISTS orders");
            st.execute("CREATE TABLE orders (id bigint PRIMARY KEY, name varchar(64))");
            st.execute("DROP PUBLICATION IF EXISTS jync_pub_1");
            st.execute("CREATE PUBLICATION jync_pub_1 FOR TABLE orders");
            try (ResultSet rs = st.executeQuery("SELECT pg_drop_replication_slot('"
                    + SLOT + "')")) {
                // A previous interrupted run may have left it behind.
            } catch (SQLException ignored) {
                // No such slot.
            }
            st.execute("SELECT pg_create_logical_replication_slot('" + SLOT
                    + "', 'pgoutput')");
            st.execute("INSERT INTO orders VALUES (1, 'a')");
            st.execute("INSERT INTO orders VALUES (2, 'b')");
        }

        properties = new SyncProperties();
        properties.getCdc().getPg().setPlugin("pgoutput");
        properties.getCdc().getPg().setStreaming(true);
        properties.getCdc().getPg().setIdleFlushMs(100);
        properties.getCdc().getPg().setStreamingIdleMs(100);
        properties.getCdc().setApplyBatchSize(100);

        consumer = newConsumer();
    }

    private PgLogicalCdcConsumer newConsumer() throws Exception {
        return newConsumer(null);
    }

    private PgLogicalCdcConsumer newConsumer(CdcTargetTransactionFactory txFactory)
            throws Exception {
        DatabaseConfig sourceConfig = new DatabaseConfig();
        sourceConfig.setType(DatabaseType.POSTGRESQL);

        TableMeta meta = new TableMeta();
        meta.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(Types.VARCHAR);
        meta.getColumns().add(id);
        meta.getColumns().add(name);
        meta.getPrimaryKeys().add("id");
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(meta);

        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .sourceConfig(sourceConfig)
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .sourceReader(reader)
                .connectionProvider(cfg -> h2())
                .build();

        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        when(dataSourceManager.openReplicationConnection(any())).thenAnswer(inv ->
                DriverManager.getConnection(
                        DataSourceManager.replicationUrl(POSTGRES.getJdbcUrl()),
                        POSTGRES.getUsername(), POSTGRES.getPassword()));

        positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(anyLong())).thenReturn(true);
        Project project = new Project();
        project.setId(1L);
        project.setName("pg-stream");
        if (txFactory != null) {
            return new PgLogicalCdcConsumer(project, lock, ctx, positionStore,
                    mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                    mock(SyncStateWriter.class), dataSourceManager,
                    new CdcRuntimeStats(), properties, txFactory);
        }
        return new PgLogicalCdcConsumer(project, lock, ctx, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager,
                new CdcRuntimeStats(), properties);
    }

    @AfterEach
    void tearDown() throws Exception {
        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot('" + SLOT + "')");
            st.execute("DROP PUBLICATION IF EXISTS jync_pub_1");
            st.execute("DROP TABLE IF EXISTS orders");
        } catch (SQLException ignored) {
            // Best effort: the container is discarded with the test class anyway.
        }
        try (Connection targets = h2(); Statement st = targets.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void aRealStreamAppliesTwoTransactionsToTheTarget() throws Exception {
        int rows = consumer.drainStreaming(SLOT);

        assertThat(rows).isPositive();
        try (Connection targets = h2(); Statement st = targets.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name FROM orders ORDER BY id")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(1L);
            assertThat(rs.getString(2)).isEqualTo("a");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(2L);
            assertThat(rs.getString(2)).isEqualTo("b");
            assertThat(rs.next()).isFalse();
        }
        verify(positionStore, atLeastOnce()).advanceLsn(anyLong(), anyString());
    }

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void aRealUpdateCarriesBeforeWhenReplicaIdentityIsFull() throws Exception {
        // Start the slot after the seed INSERTs so the stream carries only the UPDATE below.
        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot('" + SLOT + "')");
            st.execute("SELECT pg_create_logical_replication_slot('" + SLOT
                    + "', 'pgoutput')");
            st.execute("ALTER TABLE orders REPLICA IDENTITY FULL");
            st.execute("UPDATE orders SET name = 'updated' WHERE id = 1");
        }
        RecordingTarget recorded = new RecordingTarget();
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        when(factory.open(any(), any())).thenReturn(recorded);
        PgLogicalCdcConsumer withBefore = newConsumer(factory);
        org.springframework.test.util.ReflectionTestUtils.setField(
                withBefore, "includeBefore", true);

        assertThat(withBefore.drainStreaming(SLOT)).isPositive();

        assertThat(recorded.calls).anySatisfy(call -> {
            assertThat(call.before()).isNotNull();
            assertThat(call.before()).containsEntry("name", "a");
            assertThat(call.rows()).anySatisfy(row ->
                    assertThat(row).containsEntry("name", "updated"));
        });
    }

    private static final class RecordingTarget implements CdcTargetTransaction {
        private record Call(List<Map<String, Object>> rows,
                            Map<String, Object> before) {
        }

        private final List<Call> calls = new java.util.ArrayList<>();

        @Override
        public void applyUpserts(CdcTableBinding binding,
                                 List<Map<String, Object>> rows) {
            calls.add(new Call(new java.util.ArrayList<>(rows), null));
        }

        @Override
        public void applyUpsertsWithBefore(CdcTableBinding binding,
                                           List<Map<String, Object>> rows,
                                           List<Map<String, Object>> beforeRows) {
            for (int i = 0; i < rows.size(); i++) {
                Map<String, Object> before = i < beforeRows.size()
                        ? beforeRows.get(i) : null;
                List<Map<String, Object>> rowList = new java.util.ArrayList<>();
                rowList.add(rows.get(i));
                calls.add(new Call(rowList, before == null ? null : before));
            }
        }

        @Override
        public void applyDeletes(CdcTableBinding binding,
                                 List<Map<String, Object>> rows) {
        }

        @Override
        public void commit() {
        }

        @Override
        public void close() {
        }
    }

    /** One source transaction far larger than the apply batch must land completely. */
    @Test
    @org.junit.jupiter.api.Timeout(120)
    void aLargeTransactionStreamsCompletely() throws Exception {
        try (Connection admin = admin()) {
            admin.setAutoCommit(false);
            try (java.sql.PreparedStatement ps = admin.prepareStatement(
                    "INSERT INTO orders VALUES (?, ?)")) {
                for (int i = 1000; i < 4000; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "r" + i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            admin.commit();
        }

        // Force the per-cycle message budget below the transaction size: cutting the
        // stream inside a transaction would discard it and replay the same prefix forever.
        properties.getCdc().getPg().setMaxRowsPerCycle(100L);

        assertThat(consumer.drainStreaming(SLOT)).isPositive();

        assertThat(targetCount()).isEqualTo(2 + 3000);
    }

    /**
     * A stop while the stream is idle must not wait for the 30-second idle window: closing
     * the replication stream is what unblocks the driver's read.
     */
    @Test
    @org.junit.jupiter.api.Timeout(60)
    void requestStopClosesAnIdleStream() throws Exception {
        properties.getCdc().getPg().setStreamingIdleMs(30_000);
        PgLogicalCdcConsumer slow = newConsumer();
        Thread stream = new Thread(() -> {
            try {
                slow.drainStreaming(SLOT);
            } catch (Exception ignored) {
                // Closing the stream under the read is the stop path itself.
            }
        }, "pg-stream-stop-test");
        stream.setDaemon(true);
        stream.start();

        long deadline = System.currentTimeMillis() + 15_000;
        while (targetCount() < 2 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(targetCount()).isEqualTo(2);

        long started = System.nanoTime();
        slow.requestStop();
        stream.join(5_000);
        assertThat(stream.isAlive()).isFalse();
        assertThat((System.nanoTime() - started) / 1_000_000L).isLessThan(5_000L);
    }

    private static int targetCount() throws SQLException {
        try (Connection targets = h2(); Statement st = targets.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static Connection admin() throws Exception {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static Connection h2() throws SQLException {
        return DriverManager.getConnection(H2_URL, "sa", "");
    }
}
