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
import java.util.ArrayList;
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

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
    void aCompatibilityBinaryCopyCoversUuidJsonArraysTimeAndLob() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        verifyExtendedTypeCopy(url, jar, env("JYNC_GAUSSDB_IT_SCHEMA", "public"), user, pass,
                "gdb-types-a");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_PG_URL", matches = ".+")
    void pgCompatibilityBinaryCopyCoversUuidJsonArraysTimeAndLob() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_PG_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        verifyExtendedTypeCopy(url, jar, env("JYNC_GAUSSDB_IT_SCHEMA", "public"), user, pass,
                "gdb-types-pg");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
    void binaryRendererWritesUuidJsonAndTimeTypesToGaussDb() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        DatabaseConfig raw = rawConfig("gauss-raw-ext-bin", url, schema, user, pass, jar);
        String table = "gdb_ext_bin_render";
        try (Connection c = dataSourceManager.getConnection(raw)) {
            try (Statement st = c.createStatement()) {
                dropQuietly(st, schema, table);
                st.execute("CREATE TABLE " + q(schema, table) + " (id BIGINT PRIMARY KEY,"
                        + " u UUID, j JSON, jb JSONB, tm TIME, ttz TIMETZ,"
                        + " tstz TIMESTAMPTZ, ia INTEGER[], ta TEXT[])");
            }
            c.setAutoCommit(false);
            String copySql = PgCopyBridge.copyInSqlWithFormat(
                    "COPY " + q(schema, table)
                            + " (id, u, j, jb, tm, ttz, tstz, ia, ta) FROM STDIN CSV", true);
            List<Integer> types = List.of(Types.BIGINT, Types.OTHER, Types.OTHER, Types.OTHER,
                    Types.TIME, Types.TIME_WITH_TIMEZONE, Types.TIMESTAMP_WITH_TIMEZONE,
                    Types.ARRAY, Types.ARRAY);
            List<String> typeNames = java.util.Arrays.asList(null, "uuid", "json", "jsonb",
                    null, null, null, "_int4", "_text");
            byte[] row = PgCopyBinaryRenderer.renderRow(new Object[]{1L,
                    "123e4567-e89b-12d3-a456-426614174000", "{\"a\":1}", "{\"b\":[1,2]}",
                    "03:04:05.123456", "03:04:05+08:00",
                    Timestamp.from(java.time.Instant.parse("2026-01-02T03:04:05Z")),
                    "{1,NULL,3}", "{x,\"y,z\",NULL}"},
                    types, typeNames);
            try (PgCopyBridge.CopyStream copy = PgCopyBridge.openCsv(c, copySql)) {
                copy.write(PgCopyBinaryRenderer.HEADER, 0,
                        PgCopyBinaryRenderer.HEADER.length);
                copy.write(row, 0, row.length);
                copy.write(PgCopyBinaryRenderer.TRAILER, 0,
                        PgCopyBinaryRenderer.TRAILER.length);
                copy.end();
            }
            c.commit();
            c.setAutoCommit(true);
            try (Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT u = '"
                         + "123e4567-e89b-12d3-a456-426614174000'::uuid,"
                         + " j::text = '{\"a\":1}'::json::text,"
                         + " jb = '{\"b\":[1,2]}'::jsonb,"
                         + " tm = time '03:04:05.123456',"
                         + " ttz = timetz '03:04:05+08',"
                         + " tstz = timestamptz '2026-01-02 03:04:05+00',"
                         + " ia[1] = 1 AND ia[2] IS NULL AND ia[3] = 3,"
                         + " ta[1] = 'x' AND ta[2] = 'y,z' AND ta[3] IS NULL FROM "
                         + q(schema, table) + " WHERE id = 1")) {
                assertThat(rs.next()).isTrue();
                for (int i = 1; i <= 8; i++) {
                    assertThat(rs.getBoolean(i)).as("column check " + i).isTrue();
                }
            } finally {
                try (Statement st = c.createStatement()) {
                    dropQuietly(st, schema, table);
                }
            }
        }
    }

    private void verifyExtendedTypeCopy(String url, String jar, String schema, String user,
                                        String pass, String tag) throws Exception {
        String src = "gdb_ext_src", dst = "gdb_ext_dst";
        String srcUuid = "gdb_uuid_src", dstUuid = "gdb_uuid_dst";
        DatabaseConfig raw = rawConfig(tag + "-raw", url, schema, user, pass, jar);
        String ddl = " (id INT PRIMARY KEY, u UUID, j JSON, jb JSONB, ia INTEGER[], ta TEXT[],"
                + " d DATE, tm TIME, ttz TIMETZ, ts TIMESTAMP, tstz TIMESTAMPTZ, bin BYTEA,"
                + " n NUMERIC(12,3), b BOOLEAN, txt TEXT, vc VARCHAR(100),"
                + " updated_seq BIGINT NOT NULL)";
        String uuidDdl = " (id UUID PRIMARY KEY, name TEXT, updated_seq BIGINT NOT NULL)";
        String uuid1 = "123e4567-e89b-12d3-a456-426614174000";
        String uuid2 = "123e4567-e89b-12d3-a456-426614174001";
        String uuid3 = "123e4567-e89b-12d3-a456-426614174002";
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement()) {
            dropQuietly(st, schema, src);
            dropQuietly(st, schema, dst);
            dropQuietly(st, schema, srcUuid);
            dropQuietly(st, schema, dstUuid);
            st.execute("CREATE TABLE " + q(schema, src) + ddl);
            st.execute("CREATE TABLE " + q(schema, dst) + ddl);
            st.execute("CREATE TABLE " + q(schema, srcUuid) + uuidDdl);
            st.execute("CREATE TABLE " + q(schema, dstUuid) + uuidDdl);
            st.execute("CREATE INDEX gdb_ext_upd ON " + q(schema, src) + " (updated_seq)");
            st.execute("CREATE INDEX gdb_uuid_upd ON " + q(schema, srcUuid)
                    + " (updated_seq)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, src)
                    + " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
                int[] ids = {1, 2};
                for (int i : ids) {
                    ps.setInt(1, i);
                    if (i == 1) {
                        ps.setString(2, uuid1);
                        ps.setString(3, "{\"a\":1}");
                        ps.setString(4, "{\"b\":[1,2]}");
                        ps.setString(5, "{1,2,3}");
                        ps.setString(6, "{x,y}");
                        ps.setDate(7, java.sql.Date.valueOf("2026-01-02"));
                        ps.setTime(8, java.sql.Time.valueOf("03:04:05"));
                        ps.setString(9, "03:04:05+08:00");
                        ps.setTimestamp(10, Timestamp.valueOf("2026-01-02 03:04:05.123456"));
                        ps.setString(11, "2026-01-02 03:04:05.123456+08");
                        ps.setBytes(12, new byte[]{0, 1, (byte) 0xff});
                        ps.setBigDecimal(13, new BigDecimal("-123.456"));
                        ps.setBoolean(14, true);
                        ps.setString(15, "large-" + "x".repeat(4096));
                        ps.setString(16, "vc1");
                    } else {
                        ps.setNull(2, Types.OTHER);
                        ps.setNull(3, Types.OTHER);
                        ps.setNull(4, Types.OTHER);
                        ps.setNull(5, Types.ARRAY);
                        ps.setNull(6, Types.ARRAY);
                        ps.setNull(7, Types.DATE);
                        ps.setNull(8, Types.TIME);
                        ps.setNull(9, Types.TIME_WITH_TIMEZONE);
                        ps.setNull(10, Types.TIMESTAMP);
                        ps.setNull(11, Types.TIMESTAMP_WITH_TIMEZONE);
                        ps.setBytes(12, new byte[0]);
                        ps.setNull(13, Types.NUMERIC);
                        ps.setNull(14, Types.BOOLEAN);
                        ps.setNull(15, Types.VARCHAR);
                        ps.setNull(16, Types.VARCHAR);
                    }
                    ps.setLong(17, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + q(schema, srcUuid)
                    + " VALUES (?,?,?)")) {
                ps.setString(1, uuid1);
                ps.setString(2, "u1");
                ps.setLong(3, 1);
                ps.addBatch();
                ps.setString(1, uuid2);
                ps.setString(2, "u2");
                ps.setLong(3, 2);
                ps.addBatch();
                ps.executeBatch();
            }
        }
        DatabaseConfig source = savedConfig(tag + "-src", url, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = savedConfig(tag + "-dst", url, schema, user, pass,
                ConnectionRole.TARGET, jar);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src, srcUuid));
        config.setTableNameMapping(Map.of(src, dst, srcUuid, dstUuid));
        config.setCursorColumns(Map.of(src, "updated_seq", srcUuid, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName(tag);
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult first = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            assertThat(FullLoadPathStats.snapshot(project.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);
            assertThat(FullLoadPathStats.snapshot(project.getId())
                    .get(srcUuid.toUpperCase()).path())
                    .isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);
            assertCanonicalEqual(raw, schema, src, dst);
            assertThat(scalar(raw, "SELECT COUNT(*) FROM " + q(schema, dstUuid)))
                    .isEqualTo("2");

            try (Connection c = dataSourceManager.getConnection(raw);
                 PreparedStatement ps = c.prepareStatement("UPDATE " + q(schema, src)
                         + " SET txt = ?, ia = ?, updated_seq = ? WHERE id = 1")) {
                ps.setString(1, "updated-" + "y".repeat(8192));
                ps.setString(2, "{7,8}");
                ps.setLong(3, 10);
                ps.executeUpdate();
                ps.close();
                try (PreparedStatement ins = c.prepareStatement("INSERT INTO " + q(schema, src)
                        + " VALUES (3,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,11)")) {
                    ins.setString(1, uuid3);
                    ins.setString(2, "{\"c\":3}");
                    ins.setString(3, "{\"d\":4}");
                    ins.setString(4, "{4,5}");
                    ins.setString(5, "{z}");
                    ins.setDate(6, java.sql.Date.valueOf("2026-02-03"));
                    ins.setTime(7, java.sql.Time.valueOf("04:05:06"));
                    ins.setString(8, "04:05:06+08:00");
                    ins.setTimestamp(9, Timestamp.valueOf("2026-02-03 04:05:06"));
                    ins.setString(10, "2026-02-03 04:05:06+08");
                    ins.setBytes(11, new byte[]{9});
                    ins.setBigDecimal(12, new BigDecimal("1.500"));
                    ins.setBoolean(13, false);
                    ins.setString(14, "new");
                    ins.setString(15, "vc3");
                    ins.executeUpdate();
                }
                try (PreparedStatement up = c.prepareStatement("UPDATE " + q(schema, srcUuid)
                        + " SET name = ?, updated_seq = ? WHERE id = ?")) {
                    up.setString(1, "u2-rev");
                    up.setLong(2, 10);
                    up.setString(3, uuid2);
                    up.executeUpdate();
                }
                try (PreparedStatement ins = c.prepareStatement("INSERT INTO "
                        + q(schema, srcUuid) + " VALUES (?,?,11)")) {
                    ins.setString(1, uuid3);
                    ins.setString(2, "u3");
                    ins.executeUpdate();
                }
            }
            SyncResult second = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertCanonicalEqual(raw, schema, src, dst);
            assertThat(scalar(raw, "SELECT name FROM " + q(schema, dstUuid)
                    + " WHERE id = '" + uuid2 + "'")).isEqualTo("u2-rev");
            assertThat(scalar(raw, "SELECT COUNT(*) FROM " + q(schema, dstUuid)))
                    .isEqualTo("3");
            assertThat(IncrementalPathStats.snapshot(project.getId())
                    .get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);
            assertThat(IncrementalPathStats.snapshot(project.getId())
                    .get(srcUuid.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);
        } finally {
            try (Connection c = dataSourceManager.getConnection(raw);
                 Statement st = c.createStatement()) {
                dropQuietly(st, schema, src);
                dropQuietly(st, schema, dst);
                dropQuietly(st, schema, srcUuid);
                dropQuietly(st, schema, dstUuid);
            }
        }
    }

    private void assertCanonicalEqual(DatabaseConfig raw, String schema, String src, String dst)
            throws Exception {
        String columns = "id, u::text, j::text, jb::text, ia::text, ta::text, d::text, tm::text,"
                + " ttz::text, ts::text, tstz::text, encode(bin,'hex'), n::text, b::text,"
                + " coalesce(txt,'<NULL>'), coalesce(vc,'<NULL>')";
        List<String> sourceRows = canonicalRows(raw, schema, src, columns);
        List<String> targetRows = canonicalRows(raw, schema, dst, columns);
        assertThat(targetRows).containsExactlyElementsOf(sourceRows);
        assertThat(sourceRows).hasSizeGreaterThanOrEqualTo(2);
    }

    private List<String> canonicalRows(DatabaseConfig raw, String schema, String table,
                                       String columns) throws Exception {
        List<String> rows = new ArrayList<>();
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT " + columns + " FROM "
                     + q(schema, table) + " ORDER BY id")) {
            int count = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder row = new StringBuilder();
                for (int i = 1; i <= count; i++) {
                    if (i > 1) {
                        row.append('|');
                    }
                    row.append(rs.getString(i));
                }
                rows.add(row.toString());
            }
        }
        return rows;
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
    void h2SourceAndEtlUseExtendedBinaryCopyIntoGaussDb() throws Exception {
        String url = System.getenv("JYNC_GAUSSDB_IT_URL");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String h2Url = "jdbc:h2:mem:gdbh2ext" + System.nanoTime()
                + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
             Statement st = h2.createStatement()) {
            st.execute("CREATE TABLE GDB_H2_EXT_SRC (ID BIGINT PRIMARY KEY, U UUID,"
                    + " TM TIME(6), TTZ TIME(6) WITH TIME ZONE,"
                    + " TSTZ TIMESTAMP(6) WITH TIME ZONE, NOTE VARCHAR(100))");
            st.execute("INSERT INTO GDB_H2_EXT_SRC VALUES (1,"
                    + " '123e4567-e89b-12d3-a456-426614174000', TIME '03:04:05.123456',"
                    + " TIME WITH TIME ZONE '03:04:05+08:00',"
                    + " TIMESTAMP WITH TIME ZONE '2026-01-02 03:04:05+00:00', 'x')");
            st.execute("INSERT INTO GDB_H2_EXT_SRC VALUES (2, NULL, NULL, NULL, NULL, NULL)");
        }
        String dst = "gdb_h2_ext_dst";
        String etlDst = "gdb_h2_ext_etl";
        DatabaseConfig raw = rawConfig("gauss-raw-h2ext", url, schema, user, pass, jar);
        String ddl = " (\"ID\" BIGINT PRIMARY KEY, \"U\" UUID, \"TM\" TIME,"
                + " \"TTZ\" TIMETZ, \"TSTZ\" TIMESTAMPTZ, \"NOTE\" TEXT)";
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement()) {
            dropQuietly(st, schema, dst);
            dropQuietly(st, schema, etlDst);
            st.execute("CREATE TABLE " + q(schema, dst) + ddl);
            st.execute("CREATE TABLE " + q(schema, etlDst) + ddl);
        }
        DatabaseConfig source = new DatabaseConfig();
        source.setName("gdb-h2-ext-src");
        source.setType(DatabaseType.H2);
        source.setRole(ConnectionRole.SOURCE);
        source.setCustomUrl(h2Url);
        source.setSchemaName("PUBLIC");
        source.setUsername("sa");
        source.setPassword(crypto.encrypt(""));
        source = configs.save(source);
        DatabaseConfig target = savedConfig("gdb-h2-ext-dst", url, schema, user, pass,
                ConnectionRole.TARGET, jar);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of("GDB_H2_EXT_SRC"));
        config.setTableNameMapping(Map.of("GDB_H2_EXT_SRC", dst));
        config.setCursorColumns(Map.of("GDB_H2_EXT_SRC", "ID"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("gdb-h2-ext-copy");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            assertExtendedTarget(raw, schema, dst);
        } finally {
            try (Connection c = dataSourceManager.getConnection(raw);
                 Statement st = c.createStatement()) {
                dropQuietly(st, schema, dst);
            }
        }
        DatabaseConfig etlSource = new DatabaseConfig();
        etlSource.setType(DatabaseType.H2);
        etlSource.setName("etl-h2-ext-src");
        etlSource.setCustomUrl(h2Url);
        etlSource.setUsername("sa");
        etlSource.setPassword("");
        DatabaseConfig etlTarget = new DatabaseConfig();
        etlTarget.setType(DatabaseType.GAUSSDB);
        etlTarget.setName("etl-gdb-ext-dst");
        etlTarget.setCustomUrl(url);
        etlTarget.setSchemaName(schema);
        etlTarget.setUsername(user);
        etlTarget.setPassword(pass);
        etlTarget.setCustomJarPath(jar);
        EtlTask task = new EtlTask();
        task.setId(1910L);
        task.setSourceSql("SELECT ID, U, TM, TTZ, TSTZ, NOTE FROM GDB_H2_EXT_SRC ORDER BY ID");
        task.setTargetTable(etlDst);
        task.setWriteMode(EtlWriteMode.APPEND);
        EtlConnectionProvider provider = cfg -> cfg.getType() == DatabaseType.H2
                ? DriverManager.getConnection(h2Url, "sa", "")
                : dataSourceManager.getConnection(raw);
        EtlPathStats.clear();
        try {
            EtlRunResult etl = etlRunner.run(task, etlSource, etlTarget, provider);
            assertThat(etl.success()).as("%s", etl.errorMessage()).isTrue();
            assertThat(etl.rowsWritten()).isEqualTo(2);
            assertExtendedTarget(raw, schema, etlDst);
            assertThat(EtlPathStats.snapshot(1910L).path()).isEqualTo(EtlPathStats.Path.PG_COPY);
        } finally {
            EtlPathStats.clear();
            try (Connection c = dataSourceManager.getConnection(raw);
                 Statement st = c.createStatement()) {
                dropQuietly(st, schema, etlDst);
            }
        }
    }

    private void assertExtendedTarget(DatabaseConfig raw, String schema, String table)
            throws Exception {
        try (Connection c = dataSourceManager.getConnection(raw);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT \"ID\", \"U\"::text, \"TM\"::text,"
                     + " \"TTZ\"::text, \"TSTZ\" = timestamptz '2026-01-02 03:04:05+00',"
                     + " \"NOTE\" FROM " + q(schema, table) + " ORDER BY \"ID\"")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(1L);
            assertThat(rs.getString(2)).isEqualTo("123e4567-e89b-12d3-a456-426614174000");
            assertThat(rs.getString(3)).isEqualTo("03:04:05.123456");
            assertThat(rs.getString(4)).contains("03:04:05").contains("08");
            assertThat(rs.getBoolean(5)).isTrue();
            assertThat(rs.getString(6)).isEqualTo("x");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(2L);
            assertThat(rs.getString(2)).isNull();
            assertThat(rs.getString(3)).isNull();
            assertThat(rs.getString(4)).isNull();
            assertThat(rs.getString(6)).isNull();
            assertThat(rs.next()).isFalse();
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
