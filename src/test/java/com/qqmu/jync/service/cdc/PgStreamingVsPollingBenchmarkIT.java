package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;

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
 * 流式（START_REPLICATION）与轮询（peek_changes）的 A/B 基准：真实 PostgreSQL 源 +
 * H2 目标，测量单事务端到端延迟与积压吞吐。轮询按生产节奏在空转周期后休眠
 * {@code idle-poll-ms}（500ms），流式以服务端推送为准。
 * 结果只打印，不与机器速度绑定。
 * 显式运行：{@code mvn test -Dtest=PgStreamingVsPollingBenchmarkIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class PgStreamingVsPollingBenchmarkIT {

    private static final String H2_URL =
            "jdbc:h2:mem:pg_stream_bench;DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";
    private static final String SLOT = "jync_1";
    private static final int LATENCY_SAMPLES = 20;
    private static final int THROUGHPUT_ROWS = 500;

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("pgstreambench")
                    .withUsername("jync")
                    .withPassword("jync")
                    .withCommand("postgres", "-c", "wal_level=logical");

    @Test
    @org.junit.jupiter.api.Timeout(240)
    void streamingVersusPolling() throws Exception {
        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            st.execute("CREATE TABLE orders (id bigint PRIMARY KEY, name varchar(64))");
            st.execute("CREATE PUBLICATION jync_pub_1 FOR TABLE orders");
        }
        try (Connection target = h2(); Statement st = target.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }

        resetTargetAndSlot();
        double pollLatency = latency(false);
        resetTargetAndSlot();
        double streamLatency = latency(true);
        resetTargetAndSlot();
        double pollRate = throughput(false);
        resetTargetAndSlot();
        double streamRate = throughput(true);

        System.out.println("[pg streaming benchmark]"
                + " latency: polling=" + String.format(java.util.Locale.ROOT, "%.1f", pollLatency)
                + "ms streaming=" + String.format(java.util.Locale.ROOT, "%.1f", streamLatency)
                + "ms"
                + " throughput: polling=" + String.format(java.util.Locale.ROOT, "%.0f", pollRate)
                + "tx/s streaming=" + String.format(java.util.Locale.ROOT, "%.0f", streamRate)
                + "tx/s");
        assertThat(pollLatency).isPositive();
        assertThat(streamLatency).isPositive();
        assertThat(pollRate).isPositive();
        assertThat(streamRate).isPositive();
    }

    /**
     * Both transports run as long-lived background loops, exactly like the consumer
     * thread: polling drains and sleeps idle-poll-ms when the slot is empty; streaming
     * keeps START_REPLICATION open and is pushed the new row. Measuring a single direct
     * call would favor polling (the row is already committed when the call starts) and
     * charge streaming one connection setup per sample.
     */
    private double latency(boolean streaming) throws Exception {
        PgLogicalCdcConsumer consumer = consumer(streaming, 1_000);
        Connection source = admin();
        java.util.concurrent.atomic.AtomicBoolean stop =
                new java.util.concurrent.atomic.AtomicBoolean();
        Thread transport = new Thread(() -> {
            try {
                while (!stop.get()) {
                    if (streaming) {
                        consumer.drainStreaming(SLOT);
                    } else if (consumer.drain(source, SLOT) == 0) {
                        Thread.sleep(500);      // the run loop's idle poll
                    }
                }
            } catch (Exception e) {
                if (!stop.get()) {
                    throw new RuntimeException(e);
                }
            }
        }, "pg-bench-transport");
        transport.setDaemon(true);
        transport.start();
        Thread.sleep(500);                      // let the transport open its stream/loop

        long totalMs = 0;
        try (Connection inserter = admin()) {
            for (int i = 1; i <= LATENCY_SAMPLES; i++) {
                try (Statement st = inserter.createStatement()) {
                    st.execute("INSERT INTO orders VALUES (" + i + ", 'r" + i + "')");
                }
                long started = System.nanoTime();
                while (targetCount() < i) {
                    Thread.sleep(1);
                }
                totalMs += (System.nanoTime() - started) / 1_000_000L;
            }
        } finally {
            stop.set(true);
            consumer.requestStop();             // closes the stream / cancels the poll
            transport.join(5_000);
            source.close();
        }
        return totalMs / (double) LATENCY_SAMPLES;
    }

    private double throughput(boolean streaming) throws Exception {
        PgLogicalCdcConsumer consumer = consumer(streaming, 10);
        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            for (int i = 1; i <= THROUGHPUT_ROWS; i++) {
                st.execute("INSERT INTO orders VALUES (" + i + ", 'r" + i + "')");
            }
        }
        long started = System.nanoTime();
        try (Connection source = admin()) {
            while (targetCount() < THROUGHPUT_ROWS) {
                if (streaming) {
                    consumer.drainStreaming(SLOT);
                } else if (consumer.drain(source, SLOT) == 0) {
                    Thread.sleep(50);
                }
            }
        }
        long elapsedNs = System.nanoTime() - started;
        return THROUGHPUT_ROWS * 1_000_000_000.0 / Math.max(1, elapsedNs);
    }

    private PgLogicalCdcConsumer consumer(boolean streaming, long idleFlushMs)
            throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.getCdc().getPg().setPlugin("pgoutput");
        properties.getCdc().getPg().setStreaming(streaming);
        properties.getCdc().getPg().setIdleFlushMs(idleFlushMs);
        properties.getCdc().getPg().setStreamingIdleMs(idleFlushMs);
        properties.getCdc().setApplyBatchSize(200);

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
                .batchSize(200)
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

        Project project = new Project();
        project.setId(1L);
        project.setName("pg-stream-bench");
        return new PgLogicalCdcConsumer(project, lock, ctx, mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager,
                new CdcRuntimeStats(), properties);
    }

    private void resetTargetAndSlot() throws Exception {
        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            st.execute("TRUNCATE orders");
            try (ResultSet ignored = st.executeQuery(
                    "SELECT pg_drop_replication_slot('" + SLOT + "')")) {
                // dropped
            } catch (SQLException e) {
                if (!"42704".equals(e.getSQLState())) {
                    throw e;
                }
            }
            st.execute("SELECT pg_create_logical_replication_slot('" + SLOT
                    + "', 'pgoutput')");
        }
        try (Connection target = h2(); Statement st = target.createStatement()) {
            st.execute("DELETE FROM orders");
        }
    }

    private static int targetCount() throws Exception {
        try (Connection target = h2(); Statement st = target.createStatement();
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
