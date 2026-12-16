package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.dto.TablePreview;
import com.qqmu.jync.dto.TableContentAudit;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.etl.EtlSource;
import com.qqmu.jync.service.etl.EtlSourceColumn;
import com.qqmu.jync.service.etl.EtlSourceCursor;
import com.qqmu.jync.service.etl.EtlSourceFactory;
import com.qqmu.jync.service.etl.EtlSourceProbe;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;
import com.qqmu.jync.service.sync.ContentAuditRunner;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.TablePreviewService;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Real-database matrix: Apache IoTDB 2.0.10 (table model) as a polling source into PostgreSQL 16.
 *
 * <p>The source table has a TIME column and two TAG columns, so the row identity is
 * {@code (time, region, device_id)} and the target has to recreate that composite key. The
 * tests also cover the server dictionary (SHOW TABLES / DESC), the timestamp cursor, deletion
 * comparison by primary key and every table-model type Jync maps. The URL must carry
 * {@code sql_dialect=table}: the tree model and an IoTDB write path are out of scope.
 */
@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:iotdbit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false",
        "app.update-check.enabled=false",
        // Several pages and a window-sampled split for the five-row full load.
        "sync.chunk-size=2"
})
class IotdbSourceIT {

    private static final String IMAGE = "apache/iotdb:2.0.10-standalone";
    private static final String SOURCE_DB = "it_jync";
    private static final String TABLE = "events";
    private static final String DELETE_TABLE = "vtab";
    private static final String META_TABLE = "meta_check";
    private static final int ROWS = 5;
    private static final String USER = "root";
    private static final String PASSWORD = "root";
    private static final int RPC_PORT = 6667;
    private static final String CONTAINER_MEMORY = "768M";

    /**
     * The image's datanode-env.sh pins MEMORY_SIZE= and overwrites the environment variable,
     * so the startup command rewrites the config files before starting the node. dn_rpc_address
     * must bind 0.0.0.0 or the published port cannot reach the DataNode.
     */
    private static String containerStartupCommand() {
        return "set -e; "
                + "set_property() { key=\"$1\"; value=\"$2\"; file=\"$3\"; "
                + "sed -i \"/^${key}=/d\" \"$file\"; printf '%s=%s\\n' \"$key\" \"$value\" >> \"$file\"; "
                + "grep -q \"^${key}=${value}$\" \"$file\" || { echo \"failed to set ${key}\" >&2; exit 1; }; }; "
                + "set_property MEMORY_SIZE " + CONTAINER_MEMORY + " /iotdb/conf/datanode-env.sh; "
                + "set_property dn_rpc_address 0.0.0.0 /iotdb/conf/iotdb-system.properties; "
                + "set_property data_region_per_data_node 20 /iotdb/conf/iotdb-system.properties; "
                + "set_property data_region_group_extension_policy CUSTOM /iotdb/conf/iotdb-system.properties; "
                + "set_property default_data_region_group_num_per_database 2 /iotdb/conf/iotdb-system.properties; "
                + "exec /iotdb/sbin/entrypoint.sh all";
    }

    @Container
    private static final GenericContainer<?> IOTDB =
            new GenericContainer<>(DockerImageName.parse(IMAGE))
                    .withExposedPorts(RPC_PORT)
                    .withCommand("bash", "-c", containerStartupCommand())
                    .waitingFor(new WaitAllStrategy()
                            .withStrategy(Wait.forLogMessage(
                                    ".*Congratulations, IoTDB DataNode is set up successfully.*", 1))
                            .withStrategy(Wait.forListeningPort())
                            .withStartupTimeout(Duration.ofMinutes(3)));

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("tgt").withUsername("test").withPassword("test");

    @Autowired private ProjectRepository projectRepository;
    @Autowired private DatabaseConfigRepository databaseConfigRepository;
    @Autowired private SyncContextFactory contextFactory;
    @Autowired private SyncEngine syncEngine;
    @Autowired private ContentAuditRunner contentAuditRunner;
    @Autowired private TablePreviewService tablePreviewService;
    @Autowired private MetadataReaderFactory readerFactory;
    @Autowired private EtlSourceFactory etlSourceFactory;
    @Autowired private CryptoUtil cryptoUtil;

    @Test
    void iotdbTableLoadsWithItsCompositeKeyAndPollsNewRows() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS " + TABLE,
                "CREATE TABLE " + TABLE + " (time TIMESTAMP TIME, region STRING TAG,"
                        + " device_id STRING TAG, temperature FLOAT FIELD, total INT64 FIELD,"
                        + " active BOOLEAN FIELD, note TEXT FIELD, day DATE FIELD,"
                        + " raw BLOB FIELD)",
                "INSERT INTO " + TABLE + " (time, region, device_id, temperature, total,"
                        + " active, note, day, raw) VALUES "
                        + "('2026-01-01T00:00:01', 'north', 'd1', 1.5, 100, true, 'evt-1', '2026-01-01', X'0102'), "
                        + "('2026-01-01T00:00:02', 'north', 'd1', 2.5, 200, false, 'evt-2', '2026-01-02', X'0304'), "
                        + "('2026-01-01T00:00:01', 'south', 'd2', 3.5, 300, true, 'evt-3', '2026-01-03', X'0506'), "
                        + "('2026-01-01T00:00:03', 'north', 'd1', 4.5, 400, true, 'evt-4', '2026-01-04', X'0708'), "
                        + "('2026-01-01T00:00:04', 'south', 'd2', 5.5, 500, false, 'evt-5', '2026-01-05', X'090A')");
        Project project = savedProject("iotdb-source-it", TABLE, "time", false);

        SyncResult first = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));

        assertThat(first.isSuccess()).as("首轮错误: %s", first.getErrors()).isTrue();
        assertThat(first.getRowsInserted()).isEqualTo(ROWS);
        assertThat(targetRowCount(TABLE)).isEqualTo(ROWS);
        assertThat(targetPrimaryKey(TABLE)).containsExactly("time", "region", "device_id");
        assertThat(targetTypes(TABLE))
                .containsEntry("time", "timestamp without time zone")
                .containsEntry("region", "character varying")
                .containsEntry("device_id", "character varying")
                .containsEntry("temperature", "real")
                .containsEntry("total", "bigint")
                .containsEntry("active", "boolean")
                .containsEntry("note", "character varying")
                .containsEntry("day", "date")
                .containsEntry("raw", "bytea");
        assertThat(targetRow("evt-1"))
                .containsEntry("time", "2026-01-01 00:00:01.0")
                .containsEntry("temperature", "1.5")
                .containsEntry("total", "100")
                .containsEntry("active", "true")
                .containsEntry("day", "2026-01-01")
                .containsEntry("raw", "0102");

        SyncResult second = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(second.isSuccess()).as("空转错误: %s", second.getErrors()).isTrue();
        assertThat(second.totalRows()).isZero();
        assertThat(targetRowCount(TABLE)).isEqualTo(ROWS);

        source("INSERT INTO " + TABLE + " (time, region, device_id, temperature, total,"
                + " active, note, day, raw) VALUES "
                + "('2026-01-01T00:00:10', 'east', 'd3', 6.5, 600, true, 'evt-6', '2026-01-06', X'0B0C')");
        SyncResult third = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(third.isSuccess()).as("增量错误: %s", third.getErrors()).isTrue();
        assertThat(third.totalRows()).isEqualTo(1);
        assertThat(targetRowCount(TABLE)).isEqualTo(ROWS + 1);
        assertThat(targetNotes(TABLE)).contains("evt-6");
    }

    /**
     * Deletion detection compares the source and target by the table's real key. The text TAG
     * is part of that key, and the source time condition is bound as a Timestamp because the
     * driver refuses a STRING literal against a TIMESTAMP column.
     */
    @Test
    void deletionSyncMatchesTheTagBearingKey() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS " + DELETE_TABLE,
                "CREATE TABLE " + DELETE_TABLE + " (ts TIMESTAMP TIME, sn STRING TAG,"
                        + " val DOUBLE FIELD)",
                "INSERT INTO " + DELETE_TABLE + " (ts, sn, val) VALUES "
                        + "('2026-01-01T00:00:01', 'sn-1', 1.0), "
                        + "('2026-01-01T00:00:02', 'sn-2', 2.0), "
                        + "('2026-01-01T00:00:03', 'sn-3', 3.0)");
        Project project = savedProject("iotdb-delete-it", DELETE_TABLE, "ts", true);

        SyncResult first = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(first.isSuccess()).as("删除检测首轮错误: %s", first.getErrors()).isTrue();
        assertThat(targetVtabNames()).containsExactly("sn-1", "sn-2", "sn-3");

        try (Connection conn = sourceConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "DELETE FROM " + DELETE_TABLE + " WHERE ts = ?")) {
            ps.setTimestamp(1, Timestamp.valueOf("2026-01-01 00:00:02"));
            ps.execute();
        }
        SyncResult second = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(second.isSuccess()).as("删除轮错误: %s", second.getErrors()).isTrue();
        assertThat(targetVtabNames()).as("只有源库真正删除的那一行")
                .containsExactly("sn-1", "sn-3");
    }

    @Test
    void metadataReaderReadsTheTableModelDictionary() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS " + META_TABLE,
                "CREATE TABLE " + META_TABLE + " (site STRING TAG, ts TIMESTAMP TIME,"
                        + " reading DOUBLE FIELD, note TEXT FIELD, flag BOOLEAN FIELD,"
                        + " day DATE FIELD, raw BLOB FIELD, count32 INT32 FIELD)");

        MetadataReader reader = readerFactory.forType(DatabaseType.IOTDB);
        try (Connection conn = sourceConnection()) {
            assertThat(reader.resolveDefaultSchema(conn)).isEqualTo(SOURCE_DB);
            assertThat(reader.listTableNames(conn, SOURCE_DB))
                    .contains(META_TABLE)
                    .doesNotContain("information_schema");
            TableMeta table = reader.readTable(conn, SOURCE_DB, META_TABLE);
            assertThat(table.getPrimaryKeys()).containsExactly("ts", "site");
            assertThat(table.column("site").map(ColumnMeta::getSize).orElseThrow())
                    .isEqualTo(240);
            assertThat(table.column("ts").map(ColumnMeta::isNullable).orElseThrow()).isFalse();
            assertThat(table.column("reading").map(ColumnMeta::getJdbcType).orElseThrow())
                    .isEqualTo(Types.DOUBLE);
            assertThat(table.column("note").map(ColumnMeta::getJdbcType).orElseThrow())
                    .isEqualTo(Types.VARCHAR);
            assertThat(table.column("count32").map(ColumnMeta::getJdbcType).orElseThrow())
                    .isEqualTo(Types.INTEGER);
            assertThat(reader.resolveDefaultSchema(conn)).isEqualTo(SOURCE_DB);
            assertThat(reader.estimateRowCount(conn, SOURCE_DB, META_TABLE)).isZero();
        }
    }

    /**
     * The ETL source path uses its own statement setup: the driver refuses the
     * (resultSetType, concurrency) prepareStatement overload, so the plain form is required.
     * The probe opens the extraction inside a derived table and reads its columns without rows.
     */
    @Test
    void etlSourceReadsTheTableModelThroughThePlainStatementOverload() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS etl_table",
                "CREATE TABLE etl_table (time TIMESTAMP TIME, site STRING TAG,"
                        + " reading DOUBLE FIELD, note TEXT FIELD)",
                "INSERT INTO etl_table (time, site, reading, note) VALUES "
                        + "('2026-01-01T00:00:01', 'north', 1.25, 'a'), "
                        + "('2026-01-01T00:00:02', 'south', 2.5, 'b')");
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.IOTDB);
        config.setHost(IOTDB.getHost());
        config.setPort(IOTDB.getMappedPort(RPC_PORT));
        config.setDatabaseName(SOURCE_DB);
        config.setSchemaName(SOURCE_DB);
        config.setUsername(USER);
        EtlTask task = new EtlTask();
        task.setSourceSql("SELECT time, site, reading, note FROM etl_table ORDER BY time, site");
        task.setWriteMode(EtlWriteMode.APPEND);

        try (EtlSource source = etlSourceFactory.open(config, cfg ->
                DriverManager.getConnection(
                        "jdbc:iotdb://" + IOTDB.getHost() + ":"
                                + IOTDB.getMappedPort(RPC_PORT) + "/" + SOURCE_DB
                                + "?sql_dialect=table", USER, PASSWORD))) {
            EtlSourceProbe probe = source.probe(task, 10);
            assertThat(probe.columns()).extracting(EtlSourceColumn::name)
                    .containsExactly("time", "site", "reading", "note");

            try (EtlSourceCursor cursor = source.query(task, null)) {
                assertThat(cursor.columns()).extracting(EtlSourceColumn::name)
                        .containsExactly("time", "site", "reading", "note");
                List<List<Object>> rows = new ArrayList<>();
                while (cursor.next()) {
                    List<Object> row = new ArrayList<>();
                    for (int i = 1; i <= cursor.columns().size(); i++) {
                        row.add(cursor.getObject(i));
                    }
                    rows.add(row);
                }
                assertThat(rows).hasSize(2);
                assertThat(rows.get(0).get(0)).isInstanceOf(Timestamp.class);
                assertThat(rows.get(0).get(1)).isEqualTo("north");
                assertThat(((Number) rows.get(0).get(2)).doubleValue()).isEqualTo(1.25d);
                assertThat(rows.get(0).get(3)).isEqualTo("a");
            }
        }
    }

    @Test
    void etlSourceKeepsNullableTimestampAndDateNull() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS etl_null_temporal",
                "CREATE TABLE etl_null_temporal (time TIMESTAMP TIME, site STRING TAG,"
                        + " val DOUBLE FIELD, seen TIMESTAMP FIELD, day DATE FIELD)",
                "INSERT INTO etl_null_temporal (time, site, val) VALUES "
                        + "('2026-01-03T00:00:00', 'north', 1.0)",
                "INSERT INTO etl_null_temporal (time, site, val, seen, day) VALUES "
                        + "('2026-01-03T00:00:01', 'north', 2.0, '1970-01-01T00:00:00', '1970-01-01')");
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.IOTDB);
        config.setHost(IOTDB.getHost());
        config.setPort(IOTDB.getMappedPort(RPC_PORT));
        config.setDatabaseName(SOURCE_DB);
        config.setSchemaName(SOURCE_DB);
        config.setUsername(USER);
        EtlTask task = new EtlTask();
        task.setSourceSql("SELECT site, val, seen, day FROM etl_null_temporal ORDER BY time, site");
        task.setWriteMode(EtlWriteMode.APPEND);

        try (EtlSource source = etlSourceFactory.open(config, cfg ->
                DriverManager.getConnection(
                        "jdbc:iotdb://" + IOTDB.getHost() + ":"
                                + IOTDB.getMappedPort(RPC_PORT) + "/" + SOURCE_DB
                                + "?sql_dialect=table", USER, PASSWORD));
             EtlSourceCursor cursor = source.query(task, null)) {
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.getObject(3)).isNull();
            assertThat(cursor.getObject(4)).isNull();
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.getObject(3)).isInstanceOf(Timestamp.class);
            assertThat(((Timestamp) cursor.getObject(3)).toLocalDateTime())
                    .isEqualTo(LocalDateTime.of(1970, 1, 1, 0, 0));
            assertThat(cursor.getObject(4)).isInstanceOf(java.sql.Date.class);
            assertThat(((java.sql.Date) cursor.getObject(4)).toLocalDate())
                    .isEqualTo(java.time.LocalDate.of(1970, 1, 1));
        }
    }

    @Test
    void nullableTimestampFieldStaysNullAndEpochZeroSurvives() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS null_ts",
                "CREATE TABLE null_ts (time TIMESTAMP TIME, site STRING TAG,"
                        + " val DOUBLE FIELD, seen TIMESTAMP FIELD)",
                "INSERT INTO null_ts (time, site, val) VALUES "
                        + "('2026-01-02T00:00:00', 'north', 1.0)",
                "INSERT INTO null_ts (time, site, val, seen) VALUES "
                        + "('2026-01-02T00:00:01', 'north', 2.0, '1970-01-01T00:00:00')");
        Project project = savedProject("null-ts-it", "null_ts", "time", false);

        SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(result.isSuccess()).as("同步错误: %s", result.getErrors()).isTrue();

        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT val, seen FROM public.null_ts ORDER BY val")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getTimestamp(2)).isNull();
            assertThat(rs.next()).isTrue();
            assertThat(rs.getTimestamp(2).toLocalDateTime())
                    .isEqualTo(LocalDateTime.of(1970, 1, 1, 0, 0));
        }
    }

    @Test
    void nullableDateFieldStaysNullAndEpochZeroSurvives() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS null_date",
                "CREATE TABLE null_date (time TIMESTAMP TIME, site STRING TAG,"
                        + " val DOUBLE FIELD, day DATE FIELD)",
                "INSERT INTO null_date (time, site, val) VALUES "
                        + "('2026-01-02T00:00:00', 'north', 1.0)",
                "INSERT INTO null_date (time, site, val, day) VALUES "
                        + "('2026-01-02T00:00:01', 'north', 2.0, '1970-01-01')");
        Project project = savedProject("null-date-it", "null_date", "time", false);

        SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(result.isSuccess()).as("同步错误: %s", result.getErrors()).isTrue();

        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT val, day FROM public.null_date ORDER BY val")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getDate(2)).isNull();
            assertThat(rs.next()).isTrue();
            assertThat(rs.getDate(2).toLocalDate())
                    .isEqualTo(java.time.LocalDate.of(1970, 1, 1));
        }
    }

    @Test
    void aNullTagFailsBeforeAnyRowIsWritten() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS nulltag",
                "CREATE TABLE nulltag (time TIMESTAMP TIME, region STRING TAG,"
                        + " device_id STRING TAG, val DOUBLE FIELD)",
                "INSERT INTO nulltag (time, region, device_id, val) VALUES "
                        + "('2026-01-02T00:00:00', 'north', 'd1', 1.0)",
                "INSERT INTO nulltag (time, device_id, val) VALUES "
                        + "('2026-01-02T00:00:01', 'd1', 2.0)");
        Project project = savedProject("nulltag-fails", "nulltag", "time", false);

        SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));

        assertThat(result.isSuccess()).as("空 TAG 不得静默成功").isFalse();
        assertThat(String.join(" ", result.getErrors()))
                .contains("nulltag")
                .contains("region")
                .contains("NULL TAG");
        assertThat(targetRowCount("nulltag")).isZero();
    }

    @Test
    void aNullTagInAnIncrementalWindowFails() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS nulltag_inc",
                "CREATE TABLE nulltag_inc (time TIMESTAMP TIME, region STRING TAG,"
                        + " device_id STRING TAG, val DOUBLE FIELD)",
                "INSERT INTO nulltag_inc (time, region, device_id, val) VALUES "
                        + "('2026-01-02T00:00:00', 'north', 'd1', 1.0)");
        Project project = savedProject("nulltag-inc", "nulltag_inc", "time", false);

        SyncResult first = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(first.isSuccess()).as("首轮错误: %s", first.getErrors()).isTrue();

        source("INSERT INTO nulltag_inc (time, device_id, val) VALUES "
                + "('2026-01-02T00:00:05', 'd1', 2.0)");
        SyncResult second = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));

        assertThat(second.isSuccess()).as("增量空 TAG 不得静默成功").isFalse();
        assertThat(String.join(" ", second.getErrors()))
                .contains("nulltag_inc")
                .contains("region")
                .contains("NULL TAG");
    }

    @Test
    void aTagOverTheIndexableBudgetFailsInsteadOfTruncating() throws Exception {
        createSourceDatabase();
        String tooLong = "x".repeat(241);
        source("DROP TABLE IF EXISTS longtag",
                "CREATE TABLE longtag (time TIMESTAMP TIME, sn STRING TAG, val DOUBLE FIELD)",
                "INSERT INTO longtag (time, sn, val) VALUES "
                        + "('2026-01-02T00:00:00', '" + tooLong + "', 1.0)");
        Project project = savedProject("longtag-it", "longtag", "time", false);

        SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));

        assertThat(result.isSuccess()).as("超长 TAG 不得静默截断").isFalse();
        assertThat(String.join(" ", result.getErrors()))
                .contains("longtag")
                .contains("sn")
                .contains("241 characters")
                .contains("240");
        assertThat(targetRowCount("longtag")).isZero();
    }

    @Test
    void specialFieldValuesAndReorderedEtlColumnsKeepTheirTypes() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS edge_types",
                "CREATE TABLE edge_types (time TIMESTAMP TIME, site STRING TAG,"
                        + " s STRING FIELD, t TEXT FIELD, b BOOLEAN FIELD, i32 INT32 FIELD,"
                        + " i64 INT64 FIELD, f FLOAT FIELD, d DOUBLE FIELD, day DATE FIELD,"
                        + " seen TIMESTAMP FIELD, raw BLOB FIELD)",
                "INSERT INTO edge_types (time, site, d) VALUES "
                        + "('2026-01-02T00:00:00', '设备😀', NULL)",
                "INSERT INTO edge_types (time, site, s, t, b, i32, i64, f, d, day, seen, raw) VALUES "
                        + "('2026-01-02T00:00:01', 'dev-2', 'text', 'long-text', true,"
                        + " -2147483648, 9223372036854775807, -1.25, 3.141592653589793,"
                        + " '1969-12-31', '1969-12-31T23:59:59.123', X'00FF')");
        Project project = savedProject("edge-types-it", "edge_types", "time", false);

        SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(result.isSuccess()).as("同步错误: %s", result.getErrors()).isTrue();
        assertThat(targetRowCount("edge_types")).isEqualTo(2);

        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT site, s, t, b, i32, i64, f, d, day, seen, raw"
                             + " FROM public.edge_types ORDER BY time")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("设备😀");
            for (int i = 2; i <= 11; i++) {
                assertThat(rs.getObject(i)).as("第 %d 列应为 NULL", i).isNull();
            }
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("dev-2");
            assertThat(rs.getString(2)).isEqualTo("text");
            assertThat(rs.getString(3)).isEqualTo("long-text");
            assertThat(rs.getBoolean(4)).isTrue();
            assertThat(rs.getInt(5)).isEqualTo(-2147483648);
            assertThat(rs.getLong(6)).isEqualTo(9223372036854775807L);
            assertThat(rs.getFloat(7)).isEqualTo(-1.25f);
            assertThat(rs.getDouble(8)).isEqualTo(3.141592653589793d);
            assertThat(rs.getDate(9).toLocalDate())
                    .isEqualTo(java.time.LocalDate.of(1969, 12, 31));
            assertThat(rs.getTimestamp(10).toLocalDateTime())
                    .isEqualTo(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123_000_000));
            assertThat(rs.getBytes(11)).containsExactly(0x00, (byte) 0xFF);
        }

        TablePreview preview = tablePreviewService.preview(project.getId(), "edge_types",
                TablePreviewService.Side.SOURCE);
        assertThat(preview.rows()).hasSize(2);
        assertThat(preview.rows().get(0).get(0)).isEqualTo("2026-01-02 00:00:00.0");
        assertThat(preview.rows().get(1)).contains("dev-2");

        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.IOTDB);
        config.setHost(IOTDB.getHost());
        config.setPort(IOTDB.getMappedPort(RPC_PORT));
        config.setDatabaseName(SOURCE_DB);
        config.setSchemaName(SOURCE_DB);
        config.setUsername(USER);
        EtlTask task = new EtlTask();
        task.setSourceSql("SELECT site, d, seen, time, f FROM edge_types ORDER BY time, site");
        task.setWriteMode(EtlWriteMode.APPEND);
        try (EtlSource source = etlSourceFactory.open(config, cfg ->
                DriverManager.getConnection(
                        "jdbc:iotdb://" + IOTDB.getHost() + ":"
                                + IOTDB.getMappedPort(RPC_PORT) + "/" + SOURCE_DB
                                + "?sql_dialect=table", USER, PASSWORD));
             EtlSourceCursor cursor = source.query(task, null)) {
            EtlSourceProbe probe = source.probe(task, 10);
            assertThat(probe.columns()).extracting(EtlSourceColumn::name)
                    .containsExactly("site", "d", "seen", "time", "f");
            assertThat(cursor.columns()).extracting(EtlSourceColumn::jdbcType)
                    .containsExactly(Types.VARCHAR, Types.DOUBLE, Types.TIMESTAMP,
                            Types.TIMESTAMP, Types.REAL);
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.getObject(1)).isEqualTo("设备😀");
            assertThat(cursor.getObject(2)).isNull();
            assertThat(cursor.getObject(3)).isNull();
        }
    }

    @Test
    void nonStandardColumnOrderStillSyncsCorrectly() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS edge_order",
                "CREATE TABLE edge_order (site STRING TAG, val DOUBLE FIELD,"
                        + " ts TIMESTAMP TIME, region STRING TAG)",
                "INSERT INTO edge_order (site, val, ts, region) VALUES "
                        + "('s1', 1.0, '2026-01-04T00:00:01', 'north'),"
                        + "('s2', 2.0, '2026-01-04T00:00:02', 'south'),"
                        + "('s3', 3.0, '2026-01-04T00:00:03', 'north'),"
                        + "('s4', 4.0, '2026-01-04T00:00:04', 'south'),"
                        + "('s5', 5.0, '2026-01-04T00:00:05', 'north')");
        Project project = savedProject("edge-order-it", "edge_order", "ts", false);

        SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));

        assertThat(result.isSuccess()).as("同步错误: %s", result.getErrors()).isTrue();
        assertThat(targetRowCount("edge_order")).isEqualTo(5);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT site, val, ts, region FROM public.edge_order ORDER BY val LIMIT 2")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("s1");
            assertThat(rs.getDouble(2)).isEqualTo(1.0);
            assertThat(rs.getTimestamp(3).toLocalDateTime())
                    .isEqualTo(LocalDateTime.of(2026, 1, 4, 0, 0, 1));
            assertThat(rs.getString(4)).isEqualTo("north");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("s2");
            assertThat(rs.getString(4)).isEqualTo("south");
        }

        source("INSERT INTO edge_order (site, val, ts, region) VALUES "
                + "('s6', 6.0, '2026-01-04T00:00:06', 'south')");
        SyncResult incremental = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(incremental.isSuccess()).as("增量错误: %s", incremental.getErrors()).isTrue();
        assertThat(incremental.totalRows()).isEqualTo(1);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT ts, site, region FROM public.edge_order WHERE val = 6.0")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getTimestamp(1).toLocalDateTime())
                    .isEqualTo(LocalDateTime.of(2026, 1, 4, 0, 0, 6));
            assertThat(rs.getString(2)).isEqualTo("s6");
            assertThat(rs.getString(3)).isEqualTo("south");
        }

        TableContentAudit audit = contentAuditRunner.auditProject(project.getId(), "edge_order");
        assertThat(audit.status()).as("内容核对明细: %s", audit.detail())
                .isEqualTo(TableContentAudit.Status.OK);
        assertThat(audit.sampled()).isPositive();
        assertThat(audit.mismatched()).isZero();
    }

    @Test
    void dateCursorSupportsIncrementalWindows() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS date_cursor",
                "CREATE TABLE date_cursor (time TIMESTAMP TIME, site STRING TAG,"
                        + " val DOUBLE FIELD, day DATE FIELD)",
                "INSERT INTO date_cursor (time, site, val, day) VALUES "
                        + "('2026-01-06T00:00:01', 'north', 1.0, '2026-01-06')");
        Project project = savedProject("date-cursor-it", "date_cursor", "day", false);

        SyncResult first = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(first.isSuccess()).as("首轮错误: %s", first.getErrors()).isTrue();

        source("INSERT INTO date_cursor (time, site, val, day) VALUES "
                + "('2026-01-06T00:00:02', 'north', 2.0, '2026-01-07')");
        SyncResult second = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
        assertThat(second.isSuccess()).as("DATE 游标增量错误: %s", second.getErrors()).isTrue();
        assertThat(targetRowCount("date_cursor")).isEqualTo(2);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT val FROM public.date_cursor ORDER BY day")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getDouble(1)).isEqualTo(1.0);
            assertThat(rs.next()).isTrue();
            assertThat(rs.getDouble(1)).isEqualTo(2.0);
        }
    }

    @Test
    void etlResumeBoundaryUsesPlainStatementAndInlineTimestamp() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS etl_resume",
                "CREATE TABLE etl_resume (time TIMESTAMP TIME, site STRING TAG, val DOUBLE FIELD)",
                "INSERT INTO etl_resume (time, site, val) VALUES "
                        + "('2026-01-05T00:00:01', 'north', 1.0),"
                        + "('2026-01-05T00:00:02', 'north', 2.0),"
                        + "('2026-01-05T00:00:03', 'south', 3.0)");
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.IOTDB);
        config.setHost(IOTDB.getHost());
        config.setPort(IOTDB.getMappedPort(RPC_PORT));
        config.setDatabaseName(SOURCE_DB);
        config.setSchemaName(SOURCE_DB);
        config.setUsername(USER);
        EtlTask task = new EtlTask();
        task.setSourceSql("SELECT time, site, val FROM etl_resume ORDER BY time, site");
        task.setResumeKeyColumn("time");
        task.setWriteMode(EtlWriteMode.APPEND);
        try (EtlSource source = etlSourceFactory.open(config, cfg ->
                DriverManager.getConnection(
                        "jdbc:iotdb://" + IOTDB.getHost() + ":"
                                + IOTDB.getMappedPort(RPC_PORT) + "/" + SOURCE_DB
                                + "?sql_dialect=table", USER, PASSWORD));
             EtlSourceCursor cursor = source.query(task,
                     new com.qqmu.jync.service.etl.EtlCheckpointValue(
                             Types.TIMESTAMP, "2026-01-05T00:00:01"))) {
            List<Object> rows = new ArrayList<>();
            while (cursor.next()) {
                rows.add(cursor.getObject(1) + "|" + cursor.getObject(2) + "|"
                        + cursor.getObject(3));
            }
            assertThat(rows).containsExactly(
                    "2026-01-05 00:00:02.0|north|2.0",
                    "2026-01-05 00:00:03.0|south|3.0");
        }
    }

    @Test
    void stringAndNumericCursorsSupportIncrementalWindows() throws Exception {
        createSourceDatabase();
        source("DROP TABLE IF EXISTS str_cur",
                "CREATE TABLE str_cur (time TIMESTAMP TIME, site STRING TAG,"
                        + " val DOUBLE FIELD, label STRING FIELD)",
                "INSERT INTO str_cur (time, site, val, label) VALUES "
                        + "('2026-01-07T00:00:01', 'north', 1.0, 'a-row')");
        Project strProject = savedProject("str-cursor-it", "str_cur", "label", false);
        SyncResult strFirst = syncEngine.runCycle(contextFactory.build(strProject, "it-lock", null));
        assertThat(strFirst.isSuccess()).as("字符串游标首轮错误: %s", strFirst.getErrors()).isTrue();
        source("INSERT INTO str_cur (time, site, val, label) VALUES "
                + "('2026-01-07T00:00:02', 'north', 2.0, 'b-row')");
        SyncResult strSecond = syncEngine.runCycle(contextFactory.build(strProject, "it-lock", null));
        assertThat(strSecond.isSuccess()).as("字符串游标增量错误: %s", strSecond.getErrors()).isTrue();
        assertThat(targetRowCount("str_cur")).isEqualTo(2);

        source("DROP TABLE IF EXISTS num_cur",
                "CREATE TABLE num_cur (time TIMESTAMP TIME, site STRING TAG,"
                        + " val INT64 FIELD, name STRING FIELD)",
                "INSERT INTO num_cur (time, site, val, name) VALUES "
                        + "('2026-01-07T00:00:01', 'north', 10, 'n1')");
        Project numProject = savedProject("num-cursor-it", "num_cur", "val", false);
        SyncResult numFirst = syncEngine.runCycle(contextFactory.build(numProject, "it-lock", null));
        assertThat(numFirst.isSuccess()).as("数值游标首轮错误: %s", numFirst.getErrors()).isTrue();
        source("INSERT INTO num_cur (time, site, val, name) VALUES "
                + "('2026-01-07T00:00:02', 'north', 20, 'n2')");
        SyncResult numSecond = syncEngine.runCycle(contextFactory.build(numProject, "it-lock", null));
        assertThat(numSecond.isSuccess()).as("数值游标增量错误: %s", numSecond.getErrors()).isTrue();
        assertThat(targetRowCount("num_cur")).isEqualTo(2);
    }

    private void createSourceDatabase() throws Exception {
        Class.forName(DatabaseType.IOTDB.getDriverClassName());
        try (Connection conn = DriverManager.getConnection(
                "jdbc:iotdb://" + IOTDB.getHost() + ":" + IOTDB.getMappedPort(RPC_PORT)
                        + "/?sql_dialect=table", USER, PASSWORD);
             Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE IF NOT EXISTS " + SOURCE_DB);
        }
    }

    private void source(String... statements) throws Exception {
        try (Connection conn = sourceConnection(); Statement st = conn.createStatement()) {
            for (String sql : statements) {
                st.execute(sql);
            }
        }
    }

    private Connection sourceConnection() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:iotdb://" + IOTDB.getHost() + ":" + IOTDB.getMappedPort(RPC_PORT)
                        + "/" + SOURCE_DB + "?sql_dialect=table", USER, PASSWORD);
    }

    private Project savedProject(String name, String table, String cursorColumn,
                                 boolean syncDeletes) {
        DatabaseConfig source = savedConfig(name + "-src", DatabaseType.IOTDB, SOURCE_DB,
                SOURCE_DB, IOTDB.getHost(), IOTDB.getMappedPort(RPC_PORT),
                ConnectionRole.SOURCE, USER, PASSWORD);
        DatabaseConfig target = savedConfig(name + "-tgt", DatabaseType.POSTGRESQL, "tgt",
                "public", POSTGRES.getHost(), POSTGRES.getMappedPort(5432),
                ConnectionRole.TARGET, "test", "test");
        SyncConfig config = new SyncConfig();
        // An empty selection means every source table; pin the one this project exercises so
        // the other test tables in the same database cannot inflate the row counts.
        config.setTables(Set.of(table));
        config.setObjectSelectionExplicit(true);
        // Explicit: IoTDB's TIME column is not one of the generic cursor-name hints.
        config.setCursorColumns(Map.of(table, cursorColumn));
        config.setSyncDeletes(syncDeletes);
        Project project = new Project();
        project.setName(name);
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(false);
        return projectRepository.save(project);
    }

    private DatabaseConfig savedConfig(String name, DatabaseType type, String database,
            String schema, String host, int port, ConnectionRole role, String username,
            String password) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(type);
        config.setRole(role);
        config.setHost(host);
        config.setPort(port);
        config.setDatabaseName(database);
        config.setSchemaName(schema);
        config.setUsername(username);
        config.setPassword(cryptoUtil.encrypt(password));
        return databaseConfigRepository.save(config);
    }

    private long targetRowCount(String table) throws Exception {
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM public." + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private List<String> targetPrimaryKey(String table) throws Exception {
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT a.attname FROM pg_index i"
                             + " JOIN pg_attribute a ON a.attrelid = i.indrelid"
                             + " AND a.attnum = ANY(i.indkey)"
                             + " WHERE i.indrelid = 'public." + table
                             + "'::regclass AND i.indisprimary"
                             + " ORDER BY array_position(i.indkey, a.attnum)")) {
            List<String> keys = new ArrayList<>();
            while (rs.next()) {
                keys.add(rs.getString(1));
            }
            return keys;
        }
    }

    private Map<String, String> targetTypes(String table) throws Exception {
        Map<String, String> types = new LinkedHashMap<>();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT column_name, data_type FROM information_schema.columns"
                             + " WHERE table_schema = 'public' AND table_name = '" + table + "'")) {
            while (rs.next()) {
                types.put(rs.getString(1), rs.getString(2));
            }
        }
        return types;
    }

    private Map<String, String> targetRow(String note) throws Exception {
        Map<String, String> row = new LinkedHashMap<>();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT time, temperature, total, active, day, raw FROM public.events"
                             + " WHERE note = '" + note + "'")) {
            assertThat(rs.next()).isTrue();
            row.put("time", String.valueOf(rs.getTimestamp(1)));
            row.put("temperature", String.valueOf(rs.getFloat(2)));
            row.put("total", String.valueOf(rs.getLong(3)));
            row.put("active", String.valueOf(rs.getBoolean(4)));
            row.put("day", String.valueOf(rs.getDate(5).toLocalDate()));
            row.put("raw", hex(rs.getBytes(6)));
        }
        return row;
    }

    private List<String> targetNotes(String table) throws Exception {
        List<String> values = new ArrayList<>();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT note FROM public." + table + " ORDER BY note")) {
            while (rs.next()) {
                values.add(rs.getString(1));
            }
        }
        return values;
    }

    private List<String> targetVtabNames() throws Exception {
        List<String> values = new ArrayList<>();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT sn FROM public.vtab ORDER BY ts")) {
            while (rs.next()) {
                values.add(rs.getString(1));
            }
        }
        return values;
    }

    private static String hex(byte[] bytes) {
        StringBuilder text = new StringBuilder();
        for (byte b : bytes) {
            text.append(String.format("%02x", b));
        }
        return text.toString();
    }

    private Connection targetConnection() throws Exception {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), "test", "test");
    }
}
