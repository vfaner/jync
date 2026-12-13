package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Map;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.repository.ChunkCheckpointRepository;
import com.qqmu.jync.service.cdc.LogCapture;
import com.qqmu.jync.service.converter.PostgresqlDialect;
import com.qqmu.jync.service.metadata.PostgresMetadataReader;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * {@code sync.full-load-drop-indexes} 的真库验收：首次全量前删除非唯一二级索引，装载结束
 * 后按原定义重建；唯一索引始终保留；开关关闭时不动索引。
 * 显式运行：{@code mvn test -Dtest=DataSyncServiceFullLoadIndexIT}；没有 Docker 时整类跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServiceFullLoadIndexIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("indexit")
                    .withUsername("jync")
                    .withPassword("jync");

    private static final String SRC = "src_orders";
    private static final String TGT = "tgt_orders";
    private static final int ROWS = 2_500;
    private static final int CHUNK = 500;
    private static final String DDL =
            " (id INT PRIMARY KEY, order_no TEXT, note TEXT)";

    @BeforeAll
    static void prepare() throws SQLException {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + SRC);
            st.execute("CREATE TABLE " + SRC + DDL);
            st.execute("INSERT INTO " + SRC
                    + " SELECT g, 'no-' || g, 'note-' || g FROM generate_series(1, "
                    + ROWS + ") g");
        }
    }

    @Test
    void secondaryIndexesAreDroppedForTheLoadAndRebuiltAfterwards() throws SQLException {
        recreateTarget();
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = run(true);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(TGT)).isEqualTo(ROWS);
        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .anyMatch(message -> message.contains("Dropped 1 secondary index(es)"));
        // Rebuilt from pg_get_indexdef with the same definition.
        assertThat(indexExists("tgt_orders_note_idx")).isTrue();
        // A unique index is never dropped: the reload's correctness cannot depend on it.
        assertThat(indexExists("tgt_orders_order_no_uq")).isTrue();
        assertThat(indexDefinition("tgt_orders_note_idx"))
                .contains("CREATE INDEX tgt_orders_note_idx")
                .contains("(note)");
    }

    @Test
    void theDefaultKeepsSecondaryIndexesInPlace() throws SQLException {
        recreateTarget();
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        DataSyncService.TableSyncResult result;
        try {
            result = run(false);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
        }

        assertThat(result.isSuccess()).as(result.getError()).isTrue();
        assertThat(count(TGT)).isEqualTo(ROWS);
        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .noneMatch(message -> message.contains("secondary index(es)"));
        assertThat(indexExists("tgt_orders_note_idx")).isTrue();
    }

    private DataSyncService.TableSyncResult run(boolean dropIndexes) throws SQLException {
        ChunkCheckpointRepository checkpoints = mock(ChunkCheckpointRepository.class);
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(CHUNK);
        properties.setFullLoadParallelism(1);
        properties.setFullLoadDropIndexes(dropIndexes);

        SyncConfig config = new SyncConfig();
        config.setTableNameMapping(new LinkedHashMap<>(Map.of(SRC, TGT)));

        DatabaseConfig sourceCfg = new DatabaseConfig();
        sourceCfg.setId(31L);
        sourceCfg.setType(DatabaseType.POSTGRESQL);
        DatabaseConfig targetCfg = new DatabaseConfig();
        targetCfg.setId(32L);
        targetCfg.setType(DatabaseType.POSTGRESQL);

        Project project = new Project();
        project.setId(4L);
        project.setName("full-load-index-it");

        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(sourceCfg)
                .targetConfig(targetCfg)
                .sourceType(DatabaseType.POSTGRESQL)
                .targetType(DatabaseType.POSTGRESQL)
                .sourceSchema("public")
                .targetSchema("public")
                .sourceDialect(new PostgresqlDialect())
                .targetDialect(new PostgresqlDialect())
                .batchSize(100)
                .fullLoadBatchSize(100)
                .fullLoadFetchSize(100)
                .fullLoadParallelism(1)
                .connectionProvider(cfg -> open())
                .build();

        TableMeta meta;
        try (Connection conn = open()) {
            meta = new PostgresMetadataReader().readTable(conn, "public", SRC);
        }
        CursorStrategy strategy = CursorStrategy.identity("id", Types.INTEGER,
                "integer primary key");

        DataSyncService service = new DataSyncService(properties, checkpoints);
        try (Connection sourceConn = open(); Connection targetConn = open()) {
            return service.syncTable(sourceConn, targetConn, meta, strategy,
                    new SyncProgress(), ctx);
        }
    }

    private static void recreateTarget() throws SQLException {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + TGT);
            st.execute("CREATE TABLE " + TGT + DDL);
            st.execute("CREATE INDEX tgt_orders_note_idx ON " + TGT + " (note)");
            st.execute("CREATE UNIQUE INDEX tgt_orders_order_no_uq ON " + TGT
                    + " (order_no)");
        }
    }

    private static Connection open() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static long count(String table) throws SQLException {
        try (Connection conn = open(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static boolean indexExists(String name) throws SQLException {
        try (Connection conn = open();
             java.sql.PreparedStatement ps = conn.prepareStatement(
                     "SELECT to_regclass(?)")) {
            ps.setString(1, "public." + name);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getString(1) != null;
            }
        }
    }

    private static String indexDefinition(String name) throws SQLException {
        try (Connection conn = open();
             java.sql.PreparedStatement ps = conn.prepareStatement(
                     "SELECT pg_get_indexdef(to_regclass(?))")) {
            ps.setString(1, "public." + name);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }
}
