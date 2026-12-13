package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MSSQLServerContainer;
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
import com.qqmu.jync.service.converter.SqlServerDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * 非空目标暂存合并的 SQL Server 真库验收：SELECT ... INTO 克隆列、批量 INSERT 进暂存、
 * 一条 {@code MERGE} 合并。镜像只有 amd64，这里显式指定平台以便在 arm64 主机上通过
 * Docker 模拟运行。显式运行：{@code mvn test -Dtest=DataSyncServiceBulkMergeMssqlIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServiceBulkMergeMssqlIT {

    @Container
    @SuppressWarnings("resource")
    private static final MSSQLServerContainer<?> MSSQL =
            new MSSQLServerContainer<>(
                    DockerImageName.parse("mcr.microsoft.com/mssql/server:2022-latest"))
                    .acceptLicense()
                    .withCreateContainerCmdModifier(cmd -> cmd.withPlatform("linux/amd64"))
                    .withStartupTimeoutSeconds(600);

    private final SqlServerDialect dialect = new SqlServerDialect();

    @Test
    void aStagedBatchMergesIntoANonEmptyTarget() throws Exception {
        try (Connection conn = DriverManager.getConnection(MSSQL.getJdbcUrl(),
                MSSQL.getUsername(), MSSQL.getPassword());
             Statement st = conn.createStatement()) {
            st.execute("IF OBJECT_ID(N'[ORDERS]', N'U') IS NOT NULL DROP TABLE [ORDERS]");
            st.execute("CREATE TABLE [ORDERS] ([ID] INT PRIMARY KEY,"
                    + " [ORDER_NO] NVARCHAR(32) NOT NULL,"
                    + " [AMOUNT] DECIMAL(12,2) NOT NULL)");
            st.execute("INSERT INTO [ORDERS] VALUES (1, 'OLD-1', 10)");
            st.execute("INSERT INTO [ORDERS] VALUES (2, 'OLD-2', 20)");

            String stage = "JY_STG_1_TEST";
            st.execute(DataSyncService.stagingCreateSql(dialect, null, stage, "ORDERS",
                    List.of("ID", "ORDER_NO", "AMOUNT")));

            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO [" + stage + "] ([ID], [ORDER_NO], [AMOUNT])"
                            + " VALUES (?, ?, ?)")) {
                addRow(ps, 1, "NEW-1", "11.00");
                addRow(ps, 2, "NEW-2", "22.00");
                addRow(ps, 3, "NEW-3", "33.00");
                ps.executeBatch();
            }

            st.execute(DataSyncService.stagingMergeSql(dialect, null, "ORDERS", stage,
                    List.of("ID", "ORDER_NO", "AMOUNT"), List.of("ID")));

            try (ResultSet rs = st.executeQuery(
                    "SELECT [ID], [ORDER_NO], [AMOUNT] FROM [ORDERS] ORDER BY [ID]")) {
                List<String> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(rs.getInt(1) + "|" + rs.getString(2) + "|"
                            + rs.getBigDecimal(3).setScale(2).toPlainString());
                }
                assertThat(rows).containsExactly(
                        "1|NEW-1|11.00", "2|NEW-2|22.00", "3|NEW-3|33.00");
            }
            st.execute("DROP TABLE [" + stage + "]");
        }
    }

    /**
     * End-to-end through the real writer: H2 source, SQL Server target with existing rows,
     * staging SELECT INTO + BulkCopy + MERGE. This is the path production runs, not just the
     * SQL shapes.
     */
    @Test
    void theStagingWriterMergesThroughTheSqlServerBulkPath() throws Exception {
        ChunkCheckpointRepository checkpoints =
                org.mockito.Mockito.mock(ChunkCheckpointRepository.class);
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(0);                 // classic path, straight into copyRows
        properties.setBulkMergeBaseline(true);
        properties.setBulkMergeMinRows(0);
        SyncConfig config = new SyncConfig();
        config.setSyncData(true);
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of("ORDERS")));
        config.setBulkMergeBaseline(true);
        DatabaseConfig targetConfig = new DatabaseConfig();
        targetConfig.setType(DatabaseType.SQLSERVER);
        Project project = new Project();
        project.setId(9L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new SqlServerDialect())
                .targetConfig(targetConfig)
                .targetType(DatabaseType.SQLSERVER)
                .batchSize(50)
                .build();

        try (Connection src = DriverManager.getConnection(
                "jdbc:h2:mem:mssql_stage_src;DB_CLOSE_DELAY=-1", "sa", "");
             Connection tgt = DriverManager.getConnection(MSSQL.getJdbcUrl(),
                     MSSQL.getUsername(), MSSQL.getPassword())) {
            try (Statement st = src.createStatement()) {
                st.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY,"
                        + " ORDER_NO VARCHAR(32), AMOUNT DECIMAL(12,2))");
                st.execute("INSERT INTO ORDERS VALUES (1,'NEW-1',11),"
                        + " (2,'NEW-2',22), (3,'NEW-3',33)");
            }
            try (Statement st = tgt.createStatement()) {
                st.execute("IF OBJECT_ID(N'[ORDERS]', N'U') IS NOT NULL DROP TABLE [ORDERS]");
                st.execute("CREATE TABLE [ORDERS] ([ID] BIGINT PRIMARY KEY,"
                        + " [ORDER_NO] NVARCHAR(32), [AMOUNT] DECIMAL(12,2))");
                st.execute("INSERT INTO [ORDERS] VALUES (1,'OLD-1',10)");
                st.execute("INSERT INTO [ORDERS] VALUES (2,'OLD-2',20)");

                DataSyncService service = new DataSyncService(properties, checkpoints);
                DataSyncService.TableSyncResult result = service.syncTable(
                        src, tgt, ordersMeta(),
                        CursorStrategy.identity("ID", java.sql.Types.BIGINT,
                                "numeric primary key"),
                        new SyncProgress(), ctx);
                assertThat(result.isSuccess()).as(result.getError()).isTrue();

                try (ResultSet rs = st.executeQuery(
                        "SELECT [ID], [ORDER_NO], [AMOUNT] FROM [ORDERS] ORDER BY [ID]")) {
                    List<String> rows = new ArrayList<>();
                    while (rs.next()) {
                        rows.add(rs.getLong(1) + "|" + rs.getString(2) + "|"
                                + rs.getBigDecimal(3).setScale(2).toPlainString());
                    }
                    assertThat(rows).containsExactly(
                            "1|NEW-1|11.00", "2|NEW-2|22.00", "3|NEW-3|33.00");
                }
            }
        }
    }

    /**
     * SELECT ... INTO must not copy the IDENTITY property: the staging table receives the
     * source's explicit key values through BulkCopy, and the MERGE writes them into the
     * identity target (with IDENTITY_INSERT armed by the load).
     */
    @Test
    void selectIntoDoesNotCarryIdentityIntoTheStagingTable() throws Exception {
        try (Connection conn = DriverManager.getConnection(MSSQL.getJdbcUrl(),
                MSSQL.getUsername(), MSSQL.getPassword());
             Statement st = conn.createStatement()) {
            st.execute("IF OBJECT_ID(N'[SRC]', N'U') IS NOT NULL DROP TABLE [SRC]");
            st.execute("IF OBJECT_ID(N'[STG]', N'U') IS NOT NULL DROP TABLE [STG]");
            st.execute("CREATE TABLE [SRC] ([ID] INT IDENTITY(1,1) PRIMARY KEY,"
                    + " [NAME] NVARCHAR(20))");
            st.execute("INSERT INTO [SRC] ([NAME]) VALUES ('a')");

            SyncContext ctx = SyncContext.builder().targetSchema("dbo").build();
            Map<String, String> casts = DataSyncService.identityCastTypes(conn, ctx, "SRC");
            assertThat(casts).containsEntry("ID", "int");
            st.execute(DataSyncService.stagingCreateSql(dialect, "dbo", "STG", "SRC",
                    List.of("ID", "NAME"), casts));
            try (ResultSet rs = st.executeQuery(
                    "SELECT COLUMNPROPERTY(OBJECT_ID(N'[dbo].[STG]'), N'ID', N'IsIdentity')")) {
                rs.next();
                assertThat(rs.getInt(1)).isZero();
            }
            st.execute("DROP TABLE [SRC]");
            st.execute("DROP TABLE [STG]");
        }
    }

    private static TableMeta ordersMeta() {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(java.sql.Types.BIGINT);
        ColumnMeta orderNo = new ColumnMeta();
        orderNo.setName("ORDER_NO");
        orderNo.setJdbcType(java.sql.Types.VARCHAR);
        ColumnMeta amount = new ColumnMeta();
        amount.setName("AMOUNT");
        amount.setJdbcType(java.sql.Types.DECIMAL);
        TableMeta table = new TableMeta();
        table.setName("ORDERS");
        table.setColumns(List.of(id, orderNo, amount));
        table.setPrimaryKeys(List.of("ID"));
        return table;
    }


    /**
     * An identity target must receive the source's explicit keys. The decision comes from
     * the TARGET catalog (the source column here is a plain key), IDENTITY_INSERT is armed,
     * and SQLServerBulkCopy runs with KeepIdentity=true. Before those fixes the driver
     * dropped the identity mapping and SQL Server generated 1,2 instead of 7,9.
     */
    @Test
    void identityTargetKeepsTheSourceKeysThroughBulkCopy() throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(0);
        SyncConfig config = new SyncConfig();
        config.setSyncData(true);
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of("IDT")));
        DatabaseConfig targetConfig = new DatabaseConfig();
        targetConfig.setType(DatabaseType.SQLSERVER);
        Project project = new Project();
        project.setId(10L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new SqlServerDialect())
                .targetConfig(targetConfig)
                .targetType(DatabaseType.SQLSERVER)
                .batchSize(50)
                .build();

        try (Connection src = DriverManager.getConnection(
                "jdbc:h2:mem:mssql_identity_src;DB_CLOSE_DELAY=-1", "sa", "");
             Connection tgt = DriverManager.getConnection(MSSQL.getJdbcUrl(),
                     MSSQL.getUsername(), MSSQL.getPassword())) {
            try (Statement st = src.createStatement()) {
                st.execute("CREATE TABLE IDT (ID BIGINT PRIMARY KEY, NAME VARCHAR(64))");
                st.execute("INSERT INTO IDT VALUES (7,'seven'), (9,'nine')");
            }
            try (Statement st = tgt.createStatement()) {
                st.execute("IF OBJECT_ID(N'[IDT]', N'U') IS NOT NULL DROP TABLE [IDT]");
                st.execute("CREATE TABLE [IDT] ([ID] BIGINT IDENTITY(1,1) PRIMARY KEY,"
                        + " [NAME] NVARCHAR(64))");

                DataSyncService service = new DataSyncService(properties,
                        org.mockito.Mockito.mock(ChunkCheckpointRepository.class));
                DataSyncService.TableSyncResult result = service.syncTable(
                        src, tgt, idtMeta(),
                        CursorStrategy.identity("ID", java.sql.Types.BIGINT,
                                "numeric primary key"),
                        new SyncProgress(), ctx);
                assertThat(result.isSuccess()).as(result.getError()).isTrue();

                try (ResultSet rs = st.executeQuery("SELECT [ID], [NAME] FROM [IDT]"
                        + " ORDER BY [ID]")) {
                    List<String> rows = new ArrayList<>();
                    while (rs.next()) {
                        rows.add(rs.getLong(1) + "|" + rs.getString(2));
                    }
                    assertThat(rows).containsExactly("7|seven", "9|nine");
                }
            }
        }
    }


    /** A VARCHAR source into an NVARCHAR target must keep non-codepage characters. */
    @Test
    void unicodeValuesReachAnNvarcharTarget() throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(0);
        SyncConfig config = new SyncConfig();
        config.setSyncData(true);
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of("UNI")));
        DatabaseConfig targetConfig = new DatabaseConfig();
        targetConfig.setType(DatabaseType.SQLSERVER);
        Project project = new Project();
        project.setId(11L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new SqlServerDialect())
                .targetConfig(targetConfig)
                .targetType(DatabaseType.SQLSERVER)
                .batchSize(50)
                .build();

        try (Connection src = DriverManager.getConnection(
                "jdbc:h2:mem:mssql_unicode_src;DB_CLOSE_DELAY=-1", "sa", "");
             Connection tgt = DriverManager.getConnection(MSSQL.getJdbcUrl(),
                     MSSQL.getUsername(), MSSQL.getPassword())) {
            try (Statement st = src.createStatement()) {
                st.execute("CREATE TABLE UNI (ID BIGINT PRIMARY KEY, NAME VARCHAR(64))");
                st.execute("INSERT INTO UNI VALUES (1, '宝宝😀')");
            }
            try (Statement st = tgt.createStatement()) {
                st.execute("IF OBJECT_ID(N'[UNI]', N'U') IS NOT NULL DROP TABLE [UNI]");
                st.execute("CREATE TABLE [UNI] ([ID] BIGINT PRIMARY KEY,"
                        + " [NAME] NVARCHAR(64))");

                DataSyncService service = new DataSyncService(properties,
                        org.mockito.Mockito.mock(ChunkCheckpointRepository.class));
                DataSyncService.TableSyncResult result = service.syncTable(
                        src, tgt, uniMeta(),
                        CursorStrategy.identity("ID", java.sql.Types.BIGINT,
                                "numeric primary key"),
                        new SyncProgress(), ctx);
                assertThat(result.isSuccess()).as(result.getError()).isTrue();

                try (ResultSet rs = st.executeQuery("SELECT [NAME] FROM [UNI] WHERE [ID] = 1")) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getString(1)).isEqualTo("宝宝😀");
                }
            }
        }
    }

    private static TableMeta uniMeta() {
        com.qqmu.jync.dto.meta.TableMeta table = new com.qqmu.jync.dto.meta.TableMeta();
        table.setName("UNI");
        com.qqmu.jync.dto.meta.ColumnMeta id = new com.qqmu.jync.dto.meta.ColumnMeta();
        id.setName("ID");
        id.setJdbcType(java.sql.Types.BIGINT);
        com.qqmu.jync.dto.meta.ColumnMeta name = new com.qqmu.jync.dto.meta.ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(java.sql.Types.VARCHAR);
        table.getColumns().add(id);
        table.getColumns().add(name);
        table.getPrimaryKeys().add("ID");
        return table;
    }

    private static TableMeta idtMeta() {
        com.qqmu.jync.dto.meta.TableMeta table = new com.qqmu.jync.dto.meta.TableMeta();
        table.setName("IDT");
        com.qqmu.jync.dto.meta.ColumnMeta id = new com.qqmu.jync.dto.meta.ColumnMeta();
        id.setName("ID");
        id.setJdbcType(java.sql.Types.BIGINT);
        com.qqmu.jync.dto.meta.ColumnMeta name = new com.qqmu.jync.dto.meta.ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(java.sql.Types.VARCHAR);
        table.getColumns().add(id);
        table.getColumns().add(name);
        table.getPrimaryKeys().add("ID");
        return table;
    }

    private static void addRow(PreparedStatement ps, int id, String orderNo, String amount)
            throws Exception {
        ps.setInt(1, id);
        ps.setString(2, orderNo);
        ps.setBigDecimal(3, new BigDecimal(amount));
        ps.addBatch();
    }
}
