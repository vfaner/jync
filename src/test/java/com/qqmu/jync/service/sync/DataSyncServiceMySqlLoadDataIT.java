package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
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
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * MySQL 全量的 LOAD DATA 真库验收：空目标直接 LOAD DATA；非空目标 LOAD DATA 进暂存表
 * 再 ON DUPLICATE KEY UPDATE 合并。包含 tab/换行/反斜杠/空串/NULL 的转义验证。
 * 显式运行：{@code mvn test -Dtest=DataSyncServiceMySqlLoadDataIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServiceMySqlLoadDataIT {

    @Container
    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("loaddata")
                    .withUsername("jync")
                    .withPassword("jync")
                    .withCommand("mysqld", "--local-infile=1");

    private static String url() {
        String url = MYSQL.getJdbcUrl();
        return url.contains("?") ? url + "&allowLoadLocalInfile=true"
                : url + "?allowLoadLocalInfile=true";
    }

    @Test
    void anEmptyTargetLoadsThroughLoadData() throws Exception {
        try (Connection source = h2Source();
             Connection target = DriverManager.getConnection(url(),
                     MYSQL.getUsername(), MYSQL.getPassword())) {
            try (Statement st = target.createStatement()) {
                st.execute("DROP TABLE IF EXISTS ORDERS");
                st.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, ORDER_NO VARCHAR(32),"
                        + " AMOUNT DECIMAL(10,2), ACTIVE TINYINT(1), NOTE TEXT)");
            }
            DataSyncService.TableSyncResult result = run(source, target, false);

            assertThat(result.isSuccess()).as(result.getError()).isTrue();
            assertThat(targetRows(target)).containsExactly(
                    "1|a|1.50|1|a\tb\nc\\d",
                    "2||2.50|0|",
                    "3|three|3.50|1|null");
        }
    }

    @Test
    void aClientWithoutLocalInfileFallsBackToBatchedInsert() throws Exception {
        String url = MYSQL.getJdbcUrl();
        String noLocal = (url.contains("?") ? url + "&" : url + "?")
                + "allowLoadLocalInfile=false";
        try (Connection source = h2Source();
             Connection target = DriverManager.getConnection(noLocal,
                     MYSQL.getUsername(), MYSQL.getPassword())) {
            try (Statement st = target.createStatement()) {
                st.execute("DROP TABLE IF EXISTS ORDERS");
                st.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, ORDER_NO VARCHAR(32),"
                        + " AMOUNT DECIMAL(10,2), ACTIVE TINYINT(1), NOTE TEXT)");
            }
            DataSyncService.TableSyncResult result = run(source, target, false);

            assertThat(result.isSuccess()).as(result.getError()).isTrue();
            assertThat(targetRows(target)).hasSize(3);
        }
    }

    @Test
    void aNonEmptyTargetLoadsIntoStagingThenMerges() throws Exception {
        try (Connection source = h2Source();
             Connection target = DriverManager.getConnection(url(),
                     MYSQL.getUsername(), MYSQL.getPassword())) {
            try (Statement st = target.createStatement()) {
                st.execute("DROP TABLE IF EXISTS ORDERS");
                st.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, ORDER_NO VARCHAR(32),"
                        + " AMOUNT DECIMAL(10,2), ACTIVE TINYINT(1), NOTE TEXT)");
                st.execute("INSERT INTO ORDERS VALUES (1, 'OLD-1', 10.00, 1, 'old')");
                st.execute("INSERT INTO ORDERS VALUES (2, 'OLD-2', 20.00, 1, 'old')");
            }
            DataSyncService.TableSyncResult result = run(source, target, true);

            assertThat(result.isSuccess()).as(result.getError()).isTrue();
            assertThat(targetRows(target)).containsExactly(
                    "1|a|1.50|1|a\tb\nc\\d",
                    "2||2.50|0|",
                    "3|three|3.50|1|null");
        }
    }

    @Test
    void binaryColumnsTravelThroughHexAndUnhex() throws Exception {
        try (Connection source = DriverManager.getConnection(
                "jdbc:h2:mem:mysql_load_blobs;DB_CLOSE_DELAY=-1", "sa", "");
             Connection target = DriverManager.getConnection(url(),
                     MYSQL.getUsername(), MYSQL.getPassword())) {
            try (Statement st = source.createStatement()) {
                st.execute("CREATE TABLE BLOBS (ID BIGINT PRIMARY KEY, PAYLOAD VARBINARY(100))");
                st.execute("INSERT INTO BLOBS VALUES (1, X'0001FF0A0D5C41')");
                st.execute("INSERT INTO BLOBS VALUES (2, NULL)");
                st.execute("INSERT INTO BLOBS VALUES (3, X'')");
            }
            try (Statement st = target.createStatement()) {
                st.execute("DROP TABLE IF EXISTS BLOBS");
                st.execute("CREATE TABLE BLOBS (ID BIGINT PRIMARY KEY,"
                        + " PAYLOAD VARBINARY(100))");
            }

            DataSyncService.TableSyncResult result = runBlobs(source, target);
            assertThat(result.isSuccess()).as(result.getError()).isTrue();

            try (Statement st = target.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT ID, PAYLOAD FROM BLOBS ORDER BY ID")) {
                rs.next();
                assertThat(rs.getBytes(2))
                        .containsExactly(0x00, 0x01, (byte) 0xFF, 0x0A, 0x0D, 0x5C, 0x41);
                rs.next();
                assertThat(rs.getBytes(2)).isNull();
                rs.next();
                assertThat(rs.getBytes(2)).isEmpty();
            }
        }
    }

    private DataSyncService.TableSyncResult runBlobs(Connection source, Connection target)
            throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(0);
        properties.setFullLoadBatchSize(2);
        SyncConfig config = new SyncConfig();
        config.setSyncData(true);
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of("BLOBS")));
        DatabaseConfig targetConfig = new DatabaseConfig();
        targetConfig.setType(DatabaseType.MYSQL);
        Project project = new Project();
        project.setId(22L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .targetConfig(targetConfig)
                .targetType(DatabaseType.MYSQL)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new MySqlDialect())
                .targetSchema("loaddata")
                .batchSize(2)
                .build();
        DataSyncService service = new DataSyncService(properties,
                mock(ChunkCheckpointRepository.class));
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        ColumnMeta payload = new ColumnMeta();
        payload.setName("PAYLOAD");
        payload.setJdbcType(Types.VARBINARY);
        TableMeta meta = new TableMeta();
        meta.setName("BLOBS");
        meta.setColumns(List.of(id, payload));
        meta.setPrimaryKeys(List.of("ID"));
        return service.syncTable(source, target, meta,
                CursorStrategy.identity("ID", Types.BIGINT, "numeric primary key"),
                new SyncProgress(), ctx);
    }

    @Test
    void aStreamedTextColumnIsMaterializedForLoadData() throws Exception {
        // A CLOB/TEXT column used to disqualify the whole table (the text file cannot take
        // a live LobValue). With the cap enabled the value is materialized, LOAD DATA is
        // kept, and the same rows land.
        try (Connection source = h2Source("CLOB");
             Connection target = DriverManager.getConnection(url(),
                     MYSQL.getUsername(), MYSQL.getPassword())) {
            try (Statement st = target.createStatement()) {
                st.execute("DROP TABLE IF EXISTS ORDERS");
                st.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, ORDER_NO VARCHAR(32),"
                        + " AMOUNT DECIMAL(10,2), ACTIVE TINYINT(1), NOTE TEXT)");
            }
            DataSyncService.TableSyncResult result =
                    run(source, target, false, ordersMeta(Types.CLOB));

            assertThat(result.isSuccess()).as(result.getError()).isTrue();
            // A materialization failure would set the fallback notice; the fast path must
            // have rendered the streamed value, not disabled itself.
            assertThat(result.getNotice()).isNull();
            assertThat(targetRows(target)).containsExactly(
                    "1|a|1.50|1|a\tb\nc\\d",
                    "2||2.50|0|",
                    "3|three|3.50|1|null");
        }
    }

    private DataSyncService.TableSyncResult run(Connection source, Connection target,
                                                boolean bulkMerge) throws Exception {
        return run(source, target, bulkMerge, ordersMeta());
    }

    private DataSyncService.TableSyncResult run(Connection source, Connection target,
                                                boolean bulkMerge, TableMeta meta)
            throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(0);
        properties.setFullLoadBatchSize(2);
        properties.setBulkMergeBaseline(bulkMerge);
        properties.setBulkMergeMinRows(0);

        SyncConfig config = new SyncConfig();
        config.setSyncData(true);
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of("ORDERS")));
        config.setBulkMergeBaseline(bulkMerge);

        DatabaseConfig targetConfig = new DatabaseConfig();
        targetConfig.setType(DatabaseType.MYSQL);
        Project project = new Project();
        project.setId(21L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .targetConfig(targetConfig)
                .targetType(DatabaseType.MYSQL)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new MySqlDialect())
                .targetSchema("loaddata")
                .batchSize(2)
                .build();

        DataSyncService service = new DataSyncService(properties,
                mock(ChunkCheckpointRepository.class));
        CursorStrategy strategy = CursorStrategy.identity("ID", Types.BIGINT,
                "numeric primary key");
        return service.syncTable(source, target, meta, strategy,
                new SyncProgress(), ctx);
    }

    private static Connection h2Source() throws Exception {
        return h2Source("VARCHAR(100)");
    }

    private static Connection h2Source(String noteType) throws Exception {
        Connection conn = DriverManager.getConnection(
                "jdbc:h2:mem:mysql_load_src;DB_CLOSE_DELAY=-1", "sa", "");
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS ORDERS");
            st.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, ORDER_NO VARCHAR(32),"
                    + " AMOUNT DECIMAL(10,2), ACTIVE BOOLEAN, NOTE " + noteType + ")");
            st.execute("INSERT INTO ORDERS VALUES (1, 'a', 1.50, true, 'a\tb\nc\\d')");
            st.execute("INSERT INTO ORDERS VALUES (2, '', 2.50, false, '')");
            st.execute("INSERT INTO ORDERS VALUES (3, 'three', 3.50, true, NULL)");
        }
        return conn;
    }

    private static List<String> targetRows(Connection target) throws Exception {
        List<String> rows = new ArrayList<>();
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT ID, ORDER_NO, AMOUNT, ACTIVE, NOTE"
                     + " FROM ORDERS ORDER BY ID")) {
            while (rs.next()) {
                rows.add(rs.getLong(1) + "|" + rs.getString(2) + "|"
                        + rs.getBigDecimal(3).setScale(2).toPlainString() + "|"
                        + rs.getInt(4) + "|"
                        + (rs.getObject(5) == null ? "null" : rs.getString(5)));
            }
        }
        return rows;
    }

    private static TableMeta ordersMeta() {
        return ordersMeta(Types.VARCHAR);
    }

    private static TableMeta ordersMeta(int noteType) {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        ColumnMeta orderNo = new ColumnMeta();
        orderNo.setName("ORDER_NO");
        orderNo.setJdbcType(Types.VARCHAR);
        ColumnMeta amount = new ColumnMeta();
        amount.setName("AMOUNT");
        amount.setJdbcType(Types.DECIMAL);
        ColumnMeta active = new ColumnMeta();
        active.setName("ACTIVE");
        active.setJdbcType(Types.BOOLEAN);
        ColumnMeta note = new ColumnMeta();
        note.setName("NOTE");
        note.setJdbcType(noteType);
        TableMeta table = new TableMeta();
        table.setName("ORDERS");
        table.setColumns(List.of(id, orderNo, amount, active, note));
        table.setPrimaryKeys(List.of("ID"));
        return table;
    }
}
