package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.IotdbDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.etl.EtlCheckpointStore;
import com.qqmu.jync.service.etl.EtlCheckpointValue;
import com.qqmu.jync.service.etl.EtlConnectionProvider;
import com.qqmu.jync.service.etl.EtlRunResult;
import com.qqmu.jync.service.etl.EtlRunner;

/**
 * Real IoTDB 2.0.10 table-model ETL target: pre-created tables, APPEND-only mode, no generated
 * DDL, the driver's read-only column metadata, and the type adaptations the 2.0.10
 * PreparedStatement requires.
 */
@Testcontainers(disabledWithoutDocker = true)
class IotdbEtlTargetIT {

    private static final String IMAGE = "apache/iotdb:2.0.10-standalone";
    private static final int RPC_PORT = 6667;
    private static final String DATABASE = "etl_tgt";
    private static final String CONTAINER_MEMORY = "768M";
    private static final BigDecimal HIGH_PRECISION_DECIMAL =
            new BigDecimal("12345678901234567.123456789");

    private static String containerStartupCommand() {
        return "set -e; "
                + "set_property() { key=\"$1\"; value=\"$2\"; file=\"$3\"; "
                + "sed -i \"/^${key}=/d\" \"$file\"; printf '%s=%s\\n' \"$key\" \"$value\" >> \"$file\"; "
                + "grep -q \"^${key}=${value}$\" \"$file\" || { echo \"failed to set ${key}\" >&2; exit 1; }; }; "
                + "set_property MEMORY_SIZE " + CONTAINER_MEMORY + " /iotdb/conf/datanode-env.sh; "
                + "set_property dn_rpc_address 0.0.0.0 /iotdb/conf/iotdb-system.properties; "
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

    @Test
    void appendWritesThePrecreatedTableWithTypedBindingsAndSkipsExtraSourceColumns()
            throws Exception {
        String sourceUrl = sourceUrl();
        seedAllTypesSource(sourceUrl);
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_all",
                "CREATE TABLE etl_all (time TIMESTAMP TIME, tag STRING TAG, flag BOOLEAN FIELD,"
                        + " tiny INT32 FIELD, small INT32 FIELD, n INT32 FIELD, l INT64 FIELD,"
                        + " f FLOAT FIELD, d DOUBLE FIELD, dec DOUBLE FIELD, s STRING FIELD,"
                        + " visit_day DATE FIELD, raw BLOB FIELD)");

        EtlRunResult result = run(sourceUrl, "etl_all", EtlWriteMode.APPEND, null, null,
                "SELECT time, tag, flag, tiny, small, n, l, f, d, dec, s, visit_day, raw, extra"
                        + " FROM src ORDER BY time");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(2);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT time, tag, flag, tiny, small, n, l, f, d,"
                     + " dec, s, visit_day, raw FROM etl_all ORDER BY time")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getTimestamp(1).toLocalDateTime())
                    .isEqualTo(LocalDateTime.of(2026, 1, 2, 0, 0, 1));
            assertThat(rs.getString(2)).isEqualTo("north");
            assertThat(rs.getBoolean(3)).isTrue();
            assertThat(rs.getInt(4)).isEqualTo(1);
            assertThat(rs.getInt(5)).isEqualTo(2);
            assertThat(rs.getInt(6)).isEqualTo(3);
            assertThat(rs.getLong(7)).isEqualTo(9_000_000_000L);
            assertThat(rs.getFloat(8)).isEqualTo(1.25f);
            assertThat(rs.getDouble(9)).isEqualTo(2.5d);
            assertThat(rs.getDouble(10)).isEqualTo(12.34d);
            assertThat(rs.getString(11)).isEqualTo("hello");
            assertThat(rs.getDate(12).toLocalDate())
                    .isEqualTo(java.time.LocalDate.of(2026, 1, 3));
            assertThat(rs.getBytes(13)).containsExactly((byte) 1, (byte) 2);
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(2)).isEqualTo("south");
            assertThat(rs.getObject(3)).isNull();
            assertThat(rs.getObject(6)).isNull();
            assertThat(rs.getObject(10)).isNull();
            assertThat(rs.getObject(11)).isNull();
        }
    }

    @Test
    void aMissingTargetFailsWithoutCreatingAnyTable() throws Exception {
        String sourceUrl = sourceUrl();
        seedSimpleSource(sourceUrl);
        ensureTargetDatabase();

        EtlRunResult result = run(sourceUrl, "etl_missing", EtlWriteMode.APPEND, null, null,
                "SELECT time, tag, v FROM src ORDER BY time");

        assertThat(result.success()).isFalse();
        assertThat(String.valueOf(result.errorMessage()))
                .contains("error.etl.iotdb.targetTableMissing");
        assertThatThrownBy(() -> {
            try (Connection conn = targetConnection(); Statement st = conn.createStatement()) {
                st.executeQuery("SELECT * FROM etl_missing WHERE 1 = 0").close();
            }
        }).isInstanceOf(SQLException.class);
    }

    @Test
    void appendSplitsLargeResultsIntoMultiRowSegmentsAndKeepsEveryRow() throws Exception {
        String sourceUrl = sourceUrl();
        try (Connection conn = DriverManager.getConnection(sourceUrl, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE src (time TIMESTAMP, tag VARCHAR(20), v DOUBLE)");
        }
        try (Connection conn = DriverManager.getConnection(sourceUrl, "sa", "");
             PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO src VALUES (?, ?, ?)")) {
            for (int i = 0; i < 2001; i++) {
                ps.setTimestamp(1, new Timestamp(1767225600000L + i * 1000L));
                ps.setString(2, "bulk");
                ps.setDouble(3, i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_bulk",
                "CREATE TABLE etl_bulk (time TIMESTAMP TIME, tag STRING TAG, v DOUBLE FIELD)");

        EtlRunResult result = run(sourceUrl, "etl_bulk", EtlWriteMode.APPEND, null, null,
                "SELECT time, tag, v FROM src");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(2001);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM etl_bulk")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(2001L);
        }
    }

    @Test
    void aStringTimestampFromTheExtractionStillLoadsIntoTheTimestampColumn()
            throws Exception {
        String sourceUrl = sourceUrl();
        seedSimpleSource(sourceUrl);
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_string_ts",
                "CREATE TABLE etl_string_ts (time TIMESTAMP TIME, tag STRING TAG,"
                        + " v DOUBLE FIELD)");

        EtlRunResult result = run(sourceUrl, "etl_string_ts", EtlWriteMode.APPEND, null, null,
                "SELECT CAST(time AS VARCHAR) AS time, tag, v FROM src ORDER BY time");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT time, v FROM etl_string_ts")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getTimestamp(1).toLocalDateTime())
                    .isEqualTo(LocalDateTime.of(2026, 1, 2, 0, 0, 1));
            assertThat(rs.getDouble(2)).isEqualTo(1.5d);
        }
    }

    @Test
    void aHighPrecisionDecimalBindsAsDoubleAsDocumented() throws Exception {
        String sourceUrl = sourceUrl();
        seedDecimalSource(sourceUrl);
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_decimal_double",
                "CREATE TABLE etl_decimal_double (time TIMESTAMP TIME, tag STRING TAG,"
                        + " amount DOUBLE FIELD)");

        EtlRunResult result = run(sourceUrl, "etl_decimal_double", EtlWriteMode.APPEND,
                null, null, "SELECT time, tag, amount FROM src ORDER BY time");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT amount FROM etl_decimal_double")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getDouble(1)).isEqualTo(HIGH_PRECISION_DECIMAL.doubleValue());
        }
    }

    @Test
    void aStringCastKeepsAHighPrecisionDecimalExact() throws Exception {
        String sourceUrl = sourceUrl();
        seedDecimalSource(sourceUrl);
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_decimal_string",
                "CREATE TABLE etl_decimal_string (time TIMESTAMP TIME, tag STRING TAG,"
                        + " amount STRING FIELD)");

        EtlRunResult result = run(sourceUrl, "etl_decimal_string", EtlWriteMode.APPEND,
                null, null, "SELECT time, tag, CAST(amount AS VARCHAR) AS amount"
                        + " FROM src ORDER BY time");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT amount FROM etl_decimal_string")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1))
                    .isEqualTo("12345678901234567.123456789");
        }
    }

    @Test
    void appendQuotesReservedAndSpecialColumnNames() throws Exception {
        String sourceUrl = sourceUrl();
        try (Connection conn = DriverManager.getConnection(sourceUrl, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE src (time TIMESTAMP, tag VARCHAR(20),"
                    + " \"select\" DOUBLE, \"a$b\" VARCHAR(20))");
            st.execute("INSERT INTO src (time, tag, \"select\", \"a$b\") VALUES"
                    + " ('2026-01-02 00:00:01', 'north', 2.5, 'ok')");
        }
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_quoted_columns",
                "CREATE TABLE etl_quoted_columns (time TIMESTAMP TIME, tag STRING TAG,"
                        + " \"select\" DOUBLE FIELD, \"a$b\" STRING FIELD)");

        EtlRunResult result = run(sourceUrl, "etl_quoted_columns", EtlWriteMode.APPEND,
                null, null, "SELECT time, tag, \"select\", \"a$b\" FROM src"
                        + " ORDER BY time");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT \"select\", \"a$b\" FROM etl_quoted_columns")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getDouble(1)).isEqualTo(2.5d);
            assertThat(rs.getString(2)).isEqualTo("ok");
        }
    }

    @Test
    void aReservedTargetTableNameIsQuotedInEveryStatement() throws Exception {
        String sourceUrl = sourceUrl();
        seedSimpleSource(sourceUrl);
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS \"order\"",
                "CREATE TABLE \"order\" (time TIMESTAMP TIME, tag STRING TAG, v DOUBLE FIELD)");

        EtlRunResult result = run(sourceUrl, "order", EtlWriteMode.APPEND, null, null,
                "SELECT time, tag, v FROM src ORDER BY time");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(1);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM \"order\"")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(1L);
        }
    }

    @Test
    void aFailedLaterSegmentLeavesEarlierRowsAndARerunCompletes() throws Exception {
        String sourceUrl = sourceUrl();
        try (Connection conn = DriverManager.getConnection(sourceUrl, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE src (time TIMESTAMP, tag VARCHAR(20), v BIGINT)");
        }
        try (Connection conn = DriverManager.getConnection(sourceUrl, "sa", "");
             PreparedStatement ps = conn.prepareStatement("INSERT INTO src VALUES (?, ?, ?)")) {
            for (int i = 0; i < 2001; i++) {
                ps.setTimestamp(1, new Timestamp(1767225600000L + i * 1000L));
                ps.setString(2, "partial");
                ps.setLong(3, i == 2000 ? 3_000_000_000L : i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_partial",
                "CREATE TABLE etl_partial (time TIMESTAMP TIME, tag STRING TAG,"
                        + " v INT32 FIELD)");

        EtlRunResult failed = run(sourceUrl, "etl_partial", EtlWriteMode.APPEND, null, null,
                "SELECT time, tag, v FROM src ORDER BY time");
        assertThat(failed.success()).isFalse();
        assertThat(failed.rowsWritten()).isEqualTo(2000);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM etl_partial")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(2000L);
        }

        try (Connection conn = DriverManager.getConnection(sourceUrl, "sa", "");
             Statement st = conn.createStatement()) {
            st.executeUpdate("UPDATE src SET v = 2000 WHERE v = 3000000000");
        }
        EtlRunResult rerun = run(sourceUrl, "etl_partial", EtlWriteMode.APPEND, null, null,
                "SELECT time, tag, v FROM src ORDER BY time");
        assertThat(rerun.success()).as(String.valueOf(rerun.errorMessage())).isTrue();
        assertThat(rerun.rowsWritten()).isEqualTo(2001);
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM etl_partial")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(2001L);
        }
    }

    @Test
    void aPreSqlMayCreateTheMissingTarget() throws Exception {
        String sourceUrl = sourceUrl();
        seedSimpleSource(sourceUrl);
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_presql");

        EtlRunResult result = run(sourceUrl, "etl_presql", EtlWriteMode.APPEND,
                "CREATE TABLE etl_presql (time TIMESTAMP TIME, tag STRING TAG, v DOUBLE FIELD)",
                null, "SELECT time, tag, v, CAST('extra' AS VARCHAR) AS extra"
                        + " FROM src ORDER BY time");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        assertThat(result.rowsWritten()).isEqualTo(1);
        assertThat(result.skippedColumns()).hasSize(1);
        assertThat(result.skippedColumns().get(0)).isEqualToIgnoringCase("extra");
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT tag, v FROM etl_presql")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("north");
            assertThat(rs.getDouble(2)).isEqualTo(1.5d);
        }
    }

    @Test
    void nonAppendModesAreRefusedBeforeAnyTargetWrite() throws Exception {
        String sourceUrl = sourceUrl();
        seedSimpleSource(sourceUrl);
        ensureTargetDatabase();
        executeTarget("DROP TABLE IF EXISTS etl_modes",
                "CREATE TABLE etl_modes (time TIMESTAMP TIME, tag STRING TAG, v DOUBLE FIELD)",
                "INSERT INTO etl_modes (time, tag, v) VALUES"
                        + " ('2026-01-01T00:00:00', 'keep', 99.0)");

        for (EtlWriteMode mode : List.of(EtlWriteMode.UPSERT, EtlWriteMode.OVERWRITE,
                EtlWriteMode.RANGE_OVERWRITE)) {
            EtlRunResult result = run(sourceUrl, "etl_modes", mode, null, "time > '2026-01-01 00:00:00'",
                    "SELECT time, tag, v FROM src ORDER BY time");
            assertThat(result.success()).as(mode.name()).isFalse();
            assertThat(String.valueOf(result.errorMessage())).as(mode.name())
                    .contains("error.etl.iotdb.writeMode");
        }
        try (Connection conn = targetConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM etl_modes")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(1L);
        }
    }

    private EtlRunResult run(String sourceUrl, String targetTable, EtlWriteMode mode,
                             String preSql, String rangeCondition, String sourceSql) {
        EtlRunner runner = new EtlRunner(
                new SqlDialectFactory(List.of(new IotdbDialect()), new GenericSqlDialect()),
                new MemoryCheckpoints());
        DatabaseConfig source = new DatabaseConfig();
        source.setId(1L);
        source.setName("h2-src");
        source.setType(DatabaseType.H2);
        source.setCustomUrl(sourceUrl);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(2L);
        target.setName("iotdb-target");
        target.setType(DatabaseType.IOTDB);
        target.setHost(IOTDB.getHost());
        target.setPort(IOTDB.getMappedPort(RPC_PORT));
        target.setDatabaseName(DATABASE);
        target.setUsername("root");
        target.setPassword("root");
        EtlConnectionProvider connections = config -> config.getId() == 1L
                ? DriverManager.getConnection(sourceUrl, "sa", "")
                : targetConnection();
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setSourceSql(sourceSql);
        task.setTargetTable(targetTable);
        task.setWriteMode(mode);
        task.setPreSql(preSql);
        task.setRangeCondition(rangeCondition);
        return runner.run(task, source, target, connections);
    }

    private static String sourceUrl() {
        return "jdbc:h2:mem:iotdb-target-src-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
    }

    private static void seedSimpleSource(String url) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE src (time TIMESTAMP, tag VARCHAR(20), v DOUBLE)");
            st.execute("INSERT INTO src VALUES ('2026-01-02 00:00:01', 'north', 1.5)");
        }
    }

    private static void seedDecimalSource(String url) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE src (time TIMESTAMP, tag VARCHAR(20),"
                    + " amount DECIMAL(30,9))");
        }
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             PreparedStatement ps = conn.prepareStatement("INSERT INTO src VALUES (?, ?, ?)")) {
            ps.setTimestamp(1, Timestamp.valueOf("2026-01-02 00:00:01"));
            ps.setString(2, "north");
            ps.setBigDecimal(3, HIGH_PRECISION_DECIMAL);
            ps.executeUpdate();
        }
    }

    private static void seedAllTypesSource(String url) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE src (time TIMESTAMP, tag VARCHAR(20), flag BOOLEAN,"
                    + " tiny TINYINT, small SMALLINT, n INT, l BIGINT, f REAL, d DOUBLE,"
                    + " dec DECIMAL(12,2), s VARCHAR(100), visit_day DATE, raw VARBINARY(16),"
                    + " extra VARCHAR(10))");
        }
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             PreparedStatement ps = conn.prepareStatement("INSERT INTO src VALUES"
                     + " (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            ps.setTimestamp(1, Timestamp.valueOf("2026-01-02 00:00:01"));
            ps.setString(2, "north");
            ps.setBoolean(3, true);
            ps.setByte(4, (byte) 1);
            ps.setShort(5, (short) 2);
            ps.setInt(6, 3);
            ps.setLong(7, 9_000_000_000L);
            ps.setFloat(8, 1.25f);
            ps.setDouble(9, 2.5d);
            ps.setBigDecimal(10, new BigDecimal("12.34"));
            ps.setString(11, "hello");
            ps.setDate(12, java.sql.Date.valueOf("2026-01-03"));
            ps.setBytes(13, new byte[]{1, 2});
            ps.setString(14, "ignored");
            ps.addBatch();
            ps.setTimestamp(1, Timestamp.valueOf("2026-01-02 00:00:02"));
            ps.setString(2, "south");
            ps.setObject(3, null);
            ps.setNull(4, Types.TINYINT);
            ps.setNull(5, Types.SMALLINT);
            ps.setNull(6, Types.INTEGER);
            ps.setNull(7, Types.BIGINT);
            ps.setNull(8, Types.REAL);
            ps.setNull(9, Types.DOUBLE);
            ps.setNull(10, Types.DECIMAL);
            ps.setNull(11, Types.VARCHAR);
            ps.setNull(12, Types.DATE);
            ps.setNull(13, Types.VARBINARY);
            ps.setString(14, "ignored");
            ps.addBatch();
            ps.executeBatch();
        }
    }

    private static void ensureTargetDatabase() throws Exception {
        Class.forName(DatabaseType.IOTDB.getDriverClassName());
        try (Connection conn = DriverManager.getConnection(
                "jdbc:iotdb://" + IOTDB.getHost() + ":" + IOTDB.getMappedPort(RPC_PORT)
                        + "/?sql_dialect=table", "root", "root");
             Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE);
        }
    }

    private static Connection targetConnection() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:iotdb://" + IOTDB.getHost() + ":" + IOTDB.getMappedPort(RPC_PORT)
                        + "/" + DATABASE + "?sql_dialect=table", "root", "root");
    }

    private static void executeTarget(String... statements) throws Exception {
        Class.forName(DatabaseType.IOTDB.getDriverClassName());
        try (Connection conn = targetConnection(); Statement st = conn.createStatement()) {
            for (String sql : statements) {
                st.execute(sql);
            }
        }
    }

    private static final class MemoryCheckpoints implements EtlCheckpointStore {
        private final Map<Long, EtlCheckpointValue> values = new HashMap<>();

        @Override
        public EtlCheckpointValue load(Long taskId) {
            return values.get(taskId);
        }

        @Override
        public void save(Long taskId, int jdbcType, String value) {
            values.put(taskId, new EtlCheckpointValue(jdbcType, value));
        }

        @Override
        public void clear(Long taskId) {
            values.remove(taskId);
        }
    }
}
