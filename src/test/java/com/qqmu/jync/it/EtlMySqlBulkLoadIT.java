package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.etl.EtlCheckpointStore;
import com.qqmu.jync.service.etl.EtlCheckpointValue;
import com.qqmu.jync.service.etl.EtlConnectionProvider;
import com.qqmu.jync.service.etl.EtlRunResult;
import com.qqmu.jync.service.etl.EtlRunner;

/**
 * Real MySQL 8 acceptance for the ETL bulk paths: LOAD DATA for APPEND/OVERWRITE,
 * LOAD DATA into a temporary staging table + ON DUPLICATE KEY UPDATE for UPSERT, and the
 * batched-insert fallback when the server has {@code local_infile=OFF}.
 * Explicit run: {@code mvn test -Dtest=EtlMySqlBulkLoadIT}.
 */
@Testcontainers(disabledWithoutDocker = true)
class EtlMySqlBulkLoadIT {

    @Container
    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("etl")
                    .withUsername("jync")
                    .withPassword("jync")
                    .withCommand("mysqld", "--local-infile=1");

    private static String sourceUrl() {
        return "jdbc:h2:mem:etl-src-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
    }

    private static String targetUrl() {
        return MYSQL.getJdbcUrl() + (MYSQL.getJdbcUrl().contains("?") ? "&" : "?")
                + "allowLoadLocalInfile=true&rewriteBatchedStatements=true"
                + "&useSSL=false&allowPublicKeyRetrieval=true";
    }

    @Test
    void appendAndOverwriteLoadThroughLoadData() throws Exception {
        String src = sourceUrl();
        seedSource(src);
        try (Connection root = DriverManager.getConnection(MYSQL.getJdbcUrl(),
                "root", MYSQL.getPassword()); Statement st = root.createStatement()) {
            st.execute("DROP TABLE IF EXISTS dst_append");
            st.execute("CREATE TABLE dst_append (id BIGINT PRIMARY KEY, name VARCHAR(100),"
                    + " payload VARBINARY(16), flag TINYINT)");
        }
        long before = comLoad();

        EtlRunResult append = run(src, "dst_append", EtlWriteMode.APPEND, null, "append-target");
        assertThat(append.success()).as(String.valueOf(append.errorMessage())).isTrue();
        assertThat(targetRows("dst_append")).containsExactly(
                "1|a\\tb\\nc\\d|0aff|1",
                "2|null|null|0",
                "3|three|01|1");
        assertThat(comLoad()).isGreaterThan(before);

        // OVERWRITE: DELETE + LOAD DATA, then commit as one load transaction.
        try (Connection c = DriverManager.getConnection(targetUrl(), "jync", "jync");
             Statement st = c.createStatement()) {
            st.execute("INSERT INTO dst_append VALUES (99, 'old', NULL, 0)");
        }
        long beforeOverwrite = comLoad();
        EtlRunResult overwrite = run(src, "dst_append", EtlWriteMode.OVERWRITE, null,
                "overwrite-target");
        assertThat(overwrite.success()).as(String.valueOf(overwrite.errorMessage())).isTrue();
        assertThat(targetRows("dst_append")).containsExactly(
                "1|a\\tb\\nc\\d|0aff|1",
                "2|null|null|0",
                "3|three|01|1");
        assertThat(comLoad()).isGreaterThan(beforeOverwrite);
    }

    @Test
    void upsertLoadsIntoStagingAndMergesWithOnDuplicateKey() throws Exception {
        String src = sourceUrl();
        seedSource(src);
        try (Connection root = DriverManager.getConnection(MYSQL.getJdbcUrl(),
                "root", MYSQL.getPassword()); Statement st = root.createStatement()) {
            st.execute("DROP TABLE IF EXISTS dst_upsert");
            st.execute("CREATE TABLE dst_upsert (id BIGINT PRIMARY KEY, name VARCHAR(100),"
                    + " payload VARBINARY(16), flag TINYINT)");
            st.execute("INSERT INTO dst_upsert VALUES (1, 'old1', NULL, 0)");
            st.execute("INSERT INTO dst_upsert VALUES (2, 'old2', NULL, 0)");
        }
        long before = comLoad();

        EtlRunResult result = run(src, "dst_upsert", EtlWriteMode.UPSERT, "id",
                "upsert-target");

        assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
        assertThat(targetRows("dst_upsert")).containsExactly(
                "1|a\\tb\\nc\\d|0aff|1",
                "2|null|null|0",
                "3|three|01|1");
        assertThat(comLoad()).isGreaterThan(before);
    }

    @Test
    void localInfileOffFallsBackToBatchedInsert() throws Exception {
        String src = sourceUrl();
        seedSource(src);
        try (Connection root = DriverManager.getConnection(MYSQL.getJdbcUrl(),
                "root", MYSQL.getPassword()); Statement st = root.createStatement()) {
            st.execute("DROP TABLE IF EXISTS dst_off");
            st.execute("CREATE TABLE dst_off (id BIGINT PRIMARY KEY, name VARCHAR(100),"
                    + " payload VARBINARY(16), flag TINYINT)");
        }
        try (Connection root = DriverManager.getConnection(MYSQL.getJdbcUrl(),
                "root", MYSQL.getPassword()); Statement st = root.createStatement()) {
            st.execute("SET GLOBAL local_infile = 0");
        }
        long before = comLoad();
        try {
            EtlRunResult result = run(src, "dst_off", EtlWriteMode.APPEND, null, "off-target");
            assertThat(result.success()).as(String.valueOf(result.errorMessage())).isTrue();
            assertThat(targetRows("dst_off")).hasSize(3);
            assertThat(comLoad()).isEqualTo(before);
        } finally {
            try (Connection root = DriverManager.getConnection(MYSQL.getJdbcUrl(),
                    "root", MYSQL.getPassword()); Statement st = root.createStatement()) {
                st.execute("SET GLOBAL local_infile = 1");
            }
        }
    }

    private EtlRunResult run(String sourceUrl, String targetTable, EtlWriteMode mode,
                             String upsertKeys, String targetName) throws Exception {
        EtlRunner runner = new EtlRunner(
                new SqlDialectFactory(List.of(new MySqlDialect()), new GenericSqlDialect()),
                new MemoryCheckpoints());

        DatabaseConfig source = new DatabaseConfig();
        source.setId(1L);
        source.setName("h2-src");
        source.setType(DatabaseType.H2);
        source.setCustomUrl(sourceUrl);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(2L);
        target.setName(targetName);
        target.setType(DatabaseType.MYSQL);
        target.setHost(MYSQL.getHost());
        target.setPort(MYSQL.getMappedPort(3306));
        target.setDatabaseName("etl");
        target.setUsername("jync");
        target.setPassword("jync");
        EtlConnectionProvider connections = config -> config.getId() == 1L
                ? DriverManager.getConnection(sourceUrl, "sa", "")
                : DriverManager.getConnection(targetUrl(), "jync", "jync");
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setSourceSql("SELECT id, name, payload, flag FROM src ORDER BY id");
        task.setTargetTable(targetTable);
        task.setWriteMode(mode);
        task.setUpsertKeyColumns(upsertKeys);
        return runner.run(task, source, target, connections);
    }

    private static void seedSource(String url) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, "sa", "");
             Statement st = c.createStatement()) {
            st.execute("CREATE TABLE src (id BIGINT PRIMARY KEY, name VARCHAR(100),"
                    + " payload VARBINARY(16), flag TINYINT)");
        }
        try (Connection c = DriverManager.getConnection(url, "sa", "");
             PreparedStatement ps = c.prepareStatement(
                     "INSERT INTO src VALUES (?, ?, ?, ?)")) {
            ps.setLong(1, 1);
            ps.setString(2, "a\tb\nc\\d");
            ps.setBytes(3, new byte[]{0x0a, (byte) 0xff});
            ps.setInt(4, 1);
            ps.addBatch();
            ps.setLong(1, 2);
            ps.setString(2, null);
            ps.setBytes(3, null);
            ps.setInt(4, 0);
            ps.addBatch();
            ps.setLong(1, 3);
            ps.setString(2, "three");
            ps.setBytes(3, new byte[]{0x01});
            ps.setInt(4, 1);
            ps.addBatch();
            ps.executeBatch();
        }
    }

    private static List<String> targetRows(String table) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Connection c = DriverManager.getConnection(targetUrl(), "jync", "jync");
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name, HEX(payload), flag FROM "
                     + table + " ORDER BY id")) {
            while (rs.next()) {
                rows.add(rs.getString(1) + "|" + (rs.getString(2) == null ? "null"
                        : rs.getString(2).replace("\t", "\\t").replace("\n", "\\n"))
                        + "|" + (rs.getString(3) == null ? "null"
                                : rs.getString(3).toLowerCase(java.util.Locale.ROOT))
                        + "|" + rs.getString(4));
            }
        }
        return rows;
    }

    private static long comLoad() throws SQLException {
        try (Connection c = DriverManager.getConnection(MYSQL.getJdbcUrl(),
                "root", MYSQL.getPassword());
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SHOW GLOBAL STATUS LIKE 'Com_load'")) {
            return rs.next() ? rs.getLong(2) : 0L;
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
