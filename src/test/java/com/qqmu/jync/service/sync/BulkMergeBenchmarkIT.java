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
 * 非空目标全量的 A/B 基准：批量 upsert vs 暂存表合并，走真实 DataSyncService。
 * 显式运行：{@code mvn test -Dtest=BulkMergeBenchmarkIT}；结果只打印，不在断言里绑定机器速度。
 */
@Testcontainers(disabledWithoutDocker = true)
class BulkMergeBenchmarkIT {

    private static final int ROWS = Integer.parseInt(System.getenv()
            .getOrDefault("JYNC_BULK_MERGE_BENCH_ROWS", "200000"));

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("bench")
                    .withUsername("jync")
                    .withPassword("jync");

    @Test
    void batchedUpsertVersusStagingMerge() throws Exception {
        try (Connection bootstrap = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement st = bootstrap.createStatement()) {
            st.execute("CREATE SCHEMA src");
            st.execute("CREATE SCHEMA tgt");
            st.execute("CREATE TABLE src.orders (id bigint PRIMARY KEY, order_no text,"
                    + " amount numeric(12,2), payload text)");
            st.execute("INSERT INTO src.orders SELECT g, 'ORD' || g, g % 1000,"
                    + " repeat('x', 200) FROM generate_series(1, " + ROWS + ") g");
            st.execute("CREATE TABLE tgt.orders (LIKE src.orders INCLUDING ALL)");
            st.execute("INSERT INTO tgt.orders SELECT * FROM src.orders");
        }

        long batchedMs = run(false);
        resetTarget();
        long mergeMs = run(true);

        System.out.println("[bulk-merge benchmark] rows=" + ROWS
                + " batchedUpsert=" + batchedMs + "ms"
                + " stagingMerge=" + mergeMs + "ms"
                + " speedup=" + String.format(java.util.Locale.ROOT, "%.2f",
                        batchedMs / (double) Math.max(1, mergeMs)));
        assertThat(batchedMs).isPositive();
        assertThat(mergeMs).isPositive();
    }

    private void resetTarget() throws Exception {
        try (Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement st = conn.createStatement()) {
            st.execute("TRUNCATE tgt.orders");
            st.execute("INSERT INTO tgt.orders SELECT * FROM src.orders");
        }
    }

    private long run(boolean bulkMerge) throws Exception {
        try (Connection source = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
             Connection target = DriverManager.getConnection(
                     POSTGRES.getJdbcUrl() + "?reWriteBatchedInserts=true",
                     POSTGRES.getUsername(), POSTGRES.getPassword())) {
            SyncProperties properties = new SyncProperties();
            properties.setChunkSize(100_000);
            properties.setFullLoadParallelism(1);
            properties.setFullLoadBatchSize(2_000);
            properties.setBulkMergeBaseline(bulkMerge);
            properties.setBulkMergeMinRows(0);

            SyncConfig config = new SyncConfig();
            config.setSyncData(true);
            config.setObjectSelectionExplicit(true);
            config.setTables(new LinkedHashSet<>(List.of("orders")));
            config.setBulkMergeBaseline(bulkMerge);

            DatabaseConfig pgSource = new DatabaseConfig();
            pgSource.setType(DatabaseType.POSTGRESQL);
            DatabaseConfig pgTarget = new DatabaseConfig();
            pgTarget.setType(DatabaseType.POSTGRESQL);
            Project project = new Project();
            project.setId(11L);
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
