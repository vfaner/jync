package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.LinkedHashSet;
import java.util.List;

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
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.service.converter.PostgresqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * {@code sync.full-load-drop-indexes} 的 A/B 基准：同一张 20 万行表、两个非唯一二级索引，
 * 分别保留索引与装载期间删除/重建索引跑一次真实全量。结果只打印，不与机器速度绑定。
 * 显式运行：{@code mvn test -Dtest=FullLoadIndexBenchmarkIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class FullLoadIndexBenchmarkIT {

    private static final int ROWS = 200_000;

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("indexbench")
                    .withUsername("jync")
                    .withPassword("jync");

    @Test
    void droppingSecondaryIndexesSpeedsUpTheBaseline() throws Exception {
        try (Connection bootstrap = open(); Statement st = bootstrap.createStatement()) {
            st.execute("CREATE SCHEMA src");
            st.execute("CREATE SCHEMA tgt");
            st.execute("CREATE TABLE src.orders (id bigint PRIMARY KEY, order_no text,"
                    + " amount numeric(12,2), payload text)");
            st.execute("INSERT INTO src.orders SELECT g, 'ORD' || g, g % 1000,"
                    + " repeat('x', 200) FROM generate_series(1, " + ROWS + ") g");
            st.execute("CREATE TABLE tgt.orders (LIKE src.orders INCLUDING ALL)");
        }

        resetTarget();
        long keptMs = run(false);
        resetTarget();
        long droppedMs = run(true);

        System.out.println("[index benchmark] rows=" + ROWS
                + " keepIndexes=" + keptMs + "ms"
                + " dropRebuildIndexes=" + droppedMs + "ms"
                + " speedup=" + String.format(java.util.Locale.ROOT, "%.2f",
                        keptMs / (double) Math.max(1, droppedMs)));
        assertThat(keptMs).isPositive();
        assertThat(droppedMs).isPositive();
    }

    private void resetTarget() throws Exception {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            st.execute("TRUNCATE tgt.orders");
            st.execute("DROP INDEX IF EXISTS tgt.orders_order_no_idx");
            st.execute("DROP INDEX IF EXISTS tgt.orders_amount_idx");
            st.execute("CREATE INDEX orders_order_no_idx ON tgt.orders (order_no)");
            st.execute("CREATE INDEX orders_amount_idx ON tgt.orders (amount)");
        }
    }

    private long run(boolean dropIndexes) throws Exception {
        try (Connection source = open();
             Connection target = DriverManager.getConnection(
                     POSTGRES.getJdbcUrl() + "?reWriteBatchedInserts=true",
                     POSTGRES.getUsername(), POSTGRES.getPassword())) {
            SyncProperties properties = new SyncProperties();
            properties.setChunkSize(100_000);
            properties.setFullLoadParallelism(1);
            properties.setFullLoadBatchSize(2_000);
            properties.setFullLoadDropIndexes(dropIndexes);

            SyncConfig config = new SyncConfig();
            config.setSyncData(true);
            config.setObjectSelectionExplicit(true);
            config.setTables(new LinkedHashSet<>(List.of("orders")));

            DatabaseConfig pgSource = new DatabaseConfig();
            pgSource.setType(DatabaseType.POSTGRESQL);
            DatabaseConfig pgTarget = new DatabaseConfig();
            pgTarget.setType(DatabaseType.POSTGRESQL);
            Project project = new Project();
            project.setId(12L);
            SyncContext ctx = SyncContext.builder()
                    .project(project)
                    .config(config)
                    .sourceConfig(pgSource)
                    .targetConfig(pgTarget)
                    .sourceType(DatabaseType.POSTGRESQL)
                    .targetType(DatabaseType.POSTGRESQL)
                    .sourceSchema("src")
                    .targetSchema("tgt")
                    .sourceDialect(new PostgresqlDialect())
                    .targetDialect(new PostgresqlDialect())
                    .batchSize(2_000)
                    .fullLoadBatchSize(2_000)
                    .fullLoadFetchSize(2_000)
                    .fullLoadParallelism(1)
                    .build();

            DataSyncService service = new DataSyncService(properties,
                    mock(ChunkCheckpointRepository.class));
            CursorStrategy strategy = CursorStrategy.identity("id", Types.BIGINT,
                    "numeric primary key");
            long started = System.nanoTime();
            DataSyncService.TableSyncResult result = service.syncTable(
                    source, target, ordersMeta(), strategy, new SyncProgress(), ctx);
            long elapsed = (System.nanoTime() - started) / 1_000_000L;
            assertThat(result.isSuccess()).as(result.getError()).isTrue();
            try (Statement st = target.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM tgt.orders")) {
                rs.next();
                assertThat(rs.getLong(1)).isEqualTo(ROWS);
            }
            return elapsed;
        }
    }

    private static Connection open() throws Exception {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static TableMeta ordersMeta() {
        TableMeta table = new TableMeta();
        table.setName("orders");
        table.setColumns(List.of(
                column("id", Types.BIGINT), column("order_no", Types.VARCHAR),
                column("amount", Types.DECIMAL), column("payload", Types.VARCHAR)));
        table.setPrimaryKeys(List.of("id"));
        return table;
    }

    private static ColumnMeta column(String name, int type) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(type);
        return column;
    }
}
