package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.etl.EtlConnectionProvider;
import com.qqmu.jync.service.etl.EtlPathStats;
import com.qqmu.jync.service.etl.EtlRunResult;
import com.qqmu.jync.service.etl.EtlRunner;
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.PgCopyBinaryRenderer;
import com.qqmu.jync.service.sync.PgCopyBridge;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Env-gated Huawei GaussDB COPY coverage, using the external {@code gaussdbjdbc.jar}.
 * A-compatibility databases use BINARY COPY (their CSV input collapses empty strings to
 * NULL); PG-compatibility databases preserve both forms. The vendor driver is loaded from
 * {@code JYNC_GAUSSDB_IT_JAR} through the normal per-connection custom-jar path, which also
 * exercises PgCopyBridge's child-classloader resolution.
 *
 * Env: JYNC_GAUSSDB_IT_URL (A-compat db), JYNC_GAUSSDB_IT_PG_URL (PG-compat db),
 * USER/PASSWORD/SCHEMA/JAR.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:gaussdbcopyit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0", "sync.same-instance-server-baseline=false"
})
class GaussDbCopyIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private CryptoUtil crypto;
    @Autowired private DataSourceManager dataSourceManager;
    @Autowired private EtlRunner etlRunner;

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
    void aCompatibilityUsesBinaryCopyForFullLoadAndIncremental() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String src = "gdb_copy_src", dst = "gdb_copy_dst";
        DatabaseConfig raw = rawConfig("gauss-raw-a", url, schema, user, pass, jar);
        try (Connection c = dataSourceManager.getConnection(raw)) {
            assertThat(PgCopyBridge.available(c, DatabaseType.GAUSSDB)).isFalse();
            assertThat(PgCopyBridge.availableForBinaryCopy(c, DatabaseType.GAUSSDB)).isTrue();
        }
        setup(raw, schema, src, dst);
        Project p = savedProject(url, jar, schema, user, pass, src, dst);
        try {
            SyncResult first = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            assertThat(scalar(raw, "SELECT COUNT(*) FROM " + q(schema, dst)))
                    .isEqualTo("3");
            assertThat(FullLoadPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);

            insertRows(raw, schema, src, 3, 7, "new");
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(raw, "SELECT COUNT(*) FROM " + q(schema, dst)))
                    .isEqualTo("8");
            assertThat(scalar(raw, "SELECT name FROM " + q(schema, dst)
                    + " WHERE id = 5")).isEqualTo("new5");
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);
        } finally {
            cleanup(raw, schema, src, dst);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_PG_URL", matches = ".+")
    void pgCompatibilityUsesCopyForFullLoadAndIncremental() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_PG_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String src = "gdb_pg_src", dst = "gdb_pg_dst";
        DatabaseConfig raw = rawConfig("gauss-raw-pg", url, schema, user, pass, jar);
        try (Connection c = dataSourceManager.getConnection(raw)) {
            assertThat(PgCopyBridge.available(c, DatabaseType.GAUSSDB)).isTrue();
            assertThat(PgCopyBridge.availableForBinaryCopy(c, DatabaseType.GAUSSDB)).isTrue();
        }
        setup(raw, schema, src, dst);
        Project p = savedProject(url, jar, schema, user, pass, src, dst);
        try {
            SyncResult first = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            assertThat(scalar(raw, "SELECT COUNT(*) FROM " + q(schema, dst)))
                    .isEqualTo("3");
            assertThat(scalar(raw, "SELECT note FROM " + q(schema, dst)
                    + " WHERE id = 2")).isEqualTo("");
            assertThat(FullLoadPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);

            insertRows(raw, schema, src, 3, 7, "new");
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(raw, "SELECT COUNT(*) FROM " + q(schema, dst)))
                    .isEqualTo("8");
            assertThat(scalar(raw, "SELECT name FROM " + q(schema, dst)
                    + " WHERE id = 5")).isEqualTo("new5");
            assertThat(scalar(raw, "SELECT note FROM " + q(schema, dst)
                    + " WHERE id = 5")).isEqualTo("");
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);
        } finally {
            cleanup(raw, schema, src, dst);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
    void binaryRendererWritesRowsThroughExternalGaussDbDriver() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        DatabaseConfig raw = rawConfig("gauss-raw-bin", url, schema, user, pass, jar);
        String table = "gdb_bin_render";
        try (Connection c = dataSourceManager.getConnection(raw)) {
            try (Statement st = c.createStatement()) {
                dropQuietly(st, schema, table);
                st.execute("CREATE TABLE " + q(schema, table) + " (id BIGINT PRIMARY KEY,"
                        + " name TEXT, note TEXT, amount NUMERIC(12,2), ts TIMESTAMP,"
                        + " flag BOOLEAN, raw BYTEA)");
            }
            c.setAutoCommit(false);
            String copySql = PgCopyBridge.copyInSqlWithFormat(
                    "COPY " + q(schema, table)
                            + " (id, name, note, amount, ts, flag, raw) FROM STDIN CSV",
                    true);
            List<Integer> types = List.of(Types.BIGINT, Types.VARCHAR, Types.VARCHAR,
                    Types.NUMERIC, Types.TIMESTAMP, Types.BOOLEAN, Types.VARBINARY);
            try (PgCopyBridge.CopyStream copy = PgCopyBridge.openCsv(c, copySql)) {
                copy.write(PgCopyBinaryRenderer.HEADER, 0,
                        PgCopyBinaryRenderer.HEADER.length);
                byte[] row1 = PgCopyBinaryRenderer.renderRow(new Object[]{1L, "a", null,
                        new BigDecimal("123.45"), Timestamp.valueOf("2026-01-02 03:04:05"),
                        true, new byte[]{0, 1, (byte) 0xff}}, types);
                byte[] row2 = PgCopyBinaryRenderer.renderRow(new Object[]{2L, "b", "",
                        new BigDecimal("-0.50"), Timestamp.valueOf("2026-02-03 04:05:06"),
                        false, new byte[0]}, types);
                copy.write(row1, 0, row1.length);
                copy.write(row2, 0, row2.length);
                copy.write(PgCopyBinaryRenderer.TRAILER, 0,
                        PgCopyBinaryRenderer.TRAILER.length);
                copy.end();
            }
            c.commit();
            c.setAutoCommit(true);
            try (Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT id, name, note, amount, ts, flag, raw"
                         + " FROM " + q(schema, table) + " ORDER BY id")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(1L);
                assertThat(rs.getString(3)).isNull();
                assertThat(rs.getBigDecimal(4)).isEqualByComparingTo("123.45");
                assertThat(rs.getTimestamp(5)).isEqualTo(Timestamp.valueOf("2026-01-02 03:04:05"));
                assertThat(rs.getBoolean(6)).isTrue();
                assertThat(rs.getBytes(7)).containsExactly(0, 1, (byte) 0xff);
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(2L);
                assertThat(rs.getString(3)).isEqualTo("");
                assertThat(rs.getBigDecimal(4)).isEqualByComparingTo("-0.50");
                assertThat(rs.getBoolean(6)).isFalse();
                assertThat(rs.getBytes(7)).isEmpty();
                assertThat(rs.next()).isFalse();
            } finally {
                try (Statement st = c.createStatement()) {
                    dropQuietly(st, schema, table);
                }
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
    void h2SourceFullLoadUsesBinaryCopyIntoGaussDbA() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String src = "GDB_H2_SRC", dst = "gdb_h2_dst";
        String h2Url = "jdbc:h2:mem:gdbh2src" + System.nanoTime()
                + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
             Statement st = h2.createStatement()) {
            st.execute("CREATE TABLE " + src + " (ID BIGINT PRIMARY KEY,"
                    + " NAME VARCHAR(100), NOTE VARCHAR(100), AMOUNT NUMERIC(12,2),"
                    + " TS TIMESTAMP)");
            st.execute("INSERT INTO " + src + " VALUES (1, 'a', NULL, 123.45,"
                    + " TIMESTAMP '2026-01-02 03:04:05')");
            st.execute("INSERT INTO " + src + " VALUES (2, 'b', '', -0.50,"
                    + " TIMESTAMP '2026-02-03 04:05:06')");
        }
        DatabaseConfig raw = rawConfig("gauss-raw-h2", url, schema, user, pass, jar);
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement()) {
            dropQuietly(st, schema, dst);
            st.execute("CREATE TABLE " + q(schema, dst) + " (\"ID\" BIGINT PRIMARY KEY,"
                    + " \"NAME\" TEXT, \"NOTE\" TEXT, \"AMOUNT\" NUMERIC(12,2),"
                    + " \"TS\" TIMESTAMP)");
        }
        DatabaseConfig source = new DatabaseConfig();
        source.setName("gdb-h2-src");
        source.setType(DatabaseType.H2);
        source.setRole(ConnectionRole.SOURCE);
        source.setCustomUrl(h2Url);
        source.setSchemaName("PUBLIC");
        source.setUsername("sa");
        source.setPassword(crypto.encrypt(""));
        source = configs.save(source);
        DatabaseConfig target = savedConfig("gdb-h2-dst", url, schema, user, pass,
                ConnectionRole.TARGET, jar);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "ID"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("gdb-h2-binary-copy");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            assertThat(scalar(raw, "SELECT COUNT(*) FROM " + q(schema, dst))).isEqualTo("2");
            assertThat(scalar(raw, "SELECT \"NOTE\" FROM " + q(schema, dst)
                    + " WHERE \"ID\" = 2")).isEqualTo("");
            assertThat(scalar(raw, "SELECT \"AMOUNT\" FROM " + q(schema, dst)
                    + " WHERE \"ID\" = 1")).isEqualTo("123.45");
        } finally {
            try (Connection c = dataSourceManager.getConnection(raw);
                 Statement st = c.createStatement()) {
                dropQuietly(st, schema, dst);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
    void h2EtlAppendUsesBinaryCopyIntoGaussDbA() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String dst = "gdb_h2_etl_dst";
        String h2Url = "jdbc:h2:mem:gdbh2etl" + System.nanoTime()
                + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
             Statement st = h2.createStatement()) {
            st.execute("CREATE TABLE GDB_ETL_SRC (ID BIGINT PRIMARY KEY,"
                    + " NAME VARCHAR(100), NOTE VARCHAR(100), AMOUNT NUMERIC(12,2))");
            st.execute("INSERT INTO GDB_ETL_SRC VALUES (1, 'a', NULL, 123.45)");
            st.execute("INSERT INTO GDB_ETL_SRC VALUES (2, 'b', '', -0.50)");
        }
        DatabaseConfig raw = rawConfig("gauss-raw-etl", url, schema, user, pass, jar);
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement()) {
            dropQuietly(st, schema, dst);
            st.execute("CREATE TABLE " + q(schema, dst) + " (\"ID\" BIGINT PRIMARY KEY,"
                    + " \"NAME\" TEXT, \"NOTE\" TEXT, \"AMOUNT\" NUMERIC(12,2))");
        }
        DatabaseConfig source = new DatabaseConfig();
        source.setType(DatabaseType.H2);
        source.setName("etl-h2-src");
        source.setCustomUrl(h2Url);
        source.setUsername("sa");
        source.setPassword("");
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.GAUSSDB);
        target.setName("etl-gdb-dst");
        target.setCustomUrl(url);
        target.setSchemaName(schema);
        target.setUsername(user);
        target.setPassword(pass);
        target.setCustomJarPath(jar);
        EtlTask task = new EtlTask();
        task.setId(1901L);
        task.setSourceSql("SELECT ID, NAME, NOTE, AMOUNT FROM GDB_ETL_SRC ORDER BY ID");
        task.setTargetTable(dst);
        task.setWriteMode(EtlWriteMode.APPEND);
        EtlConnectionProvider provider = config -> config.getType() == DatabaseType.H2
                ? DriverManager.getConnection(h2Url, "sa", "")
                : dataSourceManager.getConnection(raw);
        EtlPathStats.clear();
        try {
            EtlRunResult result = etlRunner.run(task, source, target, provider);
            assertThat(result.success()).as("%s", result.errorMessage()).isTrue();
            assertThat(result.rowsWritten()).isEqualTo(2);
            assertThat(scalar(raw, "SELECT \"NOTE\" FROM " + q(schema, dst)
                    + " WHERE \"ID\" = 2")).isEqualTo("");
            assertThat(scalar(raw, "SELECT \"AMOUNT\" FROM " + q(schema, dst)
                    + " WHERE \"ID\" = 1")).isEqualTo("123.45");
            assertThat(EtlPathStats.snapshot(1901L).path()).isEqualTo(EtlPathStats.Path.PG_COPY);
        } finally {
            EtlPathStats.clear();
            try (Connection c = dataSourceManager.getConnection(raw);
                 Statement st = c.createStatement()) {
                dropQuietly(st, schema, dst);
            }
        }
    }

    private DatabaseConfig rawConfig(String name, String url, String schema, String user,
                                     String pass, String jar) {
        return savedConfig(name, url, schema, user, pass, ConnectionRole.SOURCE, jar);
    }

    private void setup(DatabaseConfig raw, String schema, String src, String dst)
            throws Exception {
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement()) {
            dropQuietly(st, schema, src);
            dropQuietly(st, schema, dst);
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, note TEXT,"
                    + " updated_seq BIGINT NOT NULL)";
            st.execute("CREATE TABLE " + q(schema, src) + ddl);
            st.execute("CREATE TABLE " + q(schema, dst) + ddl);
            st.execute("CREATE INDEX gdb_copy_upd ON " + q(schema, src) + " (updated_seq)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, src)
                    + " VALUES (?,?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setString(3, i == 2 ? "" : null);
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, dst)
                    + " VALUES (?,?,?,?)")) {
                ps.setLong(1, 99);
                ps.setString(2, "keep");
                ps.setNull(3, Types.VARCHAR);
                ps.setLong(4, 99);
                ps.executeUpdate();
            }
        }
    }

    private void insertRows(DatabaseConfig raw, String schema, String table, int from, int to,
                            String prefix) throws Exception {
        try (Connection c = dataSourceManager.getConnection(raw);
             PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, table)
                     + " VALUES (?,?,?,?)")) {
            for (int i = from; i <= to; i++) {
                ps.setLong(1, i);
                ps.setString(2, prefix + i);
                ps.setString(3, i == 5 ? "" : "x".repeat(256));
                ps.setLong(4, i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void cleanup(DatabaseConfig raw, String schema, String src, String dst) {
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement()) {
            try { dropQuietly(st, schema, src); } catch (Exception ignored) { }
            try { dropQuietly(st, schema, dst); } catch (Exception ignored) { }
        } catch (Exception ignored) {
            // best effort
        }
    }

    private Project savedProject(String url, String jar, String schema, String user,
                                 String pass, String src, String dst) {
        DatabaseConfig source = savedConfig("gdb-src", url, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = savedConfig("gdb-dst", url, schema, user, pass,
                ConnectionRole.TARGET, jar);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("gdb-copy-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        return projects.save(project);
    }

    private DatabaseConfig savedConfig(String name, String url, String schema, String user,
                                       String pass, ConnectionRole role, String jar) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.GAUSSDB);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(crypto.encrypt(pass));
        config.setCustomJarPath(jar);
        return configs.save(config);
    }

    private String scalar(DatabaseConfig raw, String sql) throws Exception {
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static void dropQuietly(Statement st, String schema, String table) {
        try {
            st.execute("DROP TABLE " + q(schema, table));
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String q(String schema, String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
