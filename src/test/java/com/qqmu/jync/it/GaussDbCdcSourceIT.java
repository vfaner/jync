package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.cdc.CdcProbeResult;
import com.qqmu.jync.service.connection.DriverLoader;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Env-gated Huawei GaussDB logical-CDC acceptance: readiness probe, baseline, pgoutput
 * polling INSERT/UPDATE/DELETE and slot advancement. Source and target live in separate
 * databases of the same GaussDB instance so apply-back writes never feed the slot again.
 *
 * Env: JYNC_GAUSSDB_IT_URL (source db), JYNC_GAUSSDB_IT_PG_URL (target db),
 * JYNC_GAUSSDB_IT_USER/PASSWORD/JAR, optional SCHEMA (default public).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:gaussdbcdcit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.cdc.lock-ttl-ms=3000", "sync.cdc.supervise-interval-ms=1000",
        "sync.lock-ttl-ms=3000", "sync.reconcile-interval-ms=1000",
        "sync.shutdown-wait-ms=5000",
        "sync.cdc.pg.slot-prefix=jync_gdb_it_",
        "sync.cdc.pg.publication-prefix=jync_gdb_pub_"
})
@EnabledIfEnvironmentVariable(named = "JYNC_GAUSSDB_IT_URL", matches = ".+")
class GaussDbCdcSourceIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncTaskStore taskStore;
    @Autowired private CryptoUtil crypto;
    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positions;
    @Autowired private CdcOperationsService operations;
    @Autowired private DriverLoader driverLoader;

    @Test
    void probeBaselineAndStreamedChanges() throws Exception {
        String srcUrl = System.getenv("JYNC_GAUSSDB_IT_URL");
        String dstUrl = env("JYNC_GAUSSDB_IT_PG_URL", "");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!dstUrl.isBlank(), "JYNC_GAUSSDB_IT_PG_URL is required");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String table = "gdb_cdc_orders";
        DatabaseConfig source = saved("gdb-cdc-src", srcUrl, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = saved("gdb-cdc-tgt", dstUrl, schema, user, pass,
                ConnectionRole.TARGET, jar);
        cleanObjects(srcUrl, user, pass, jar, schema, table);
        dropTable(dstUrl, user, pass, jar, schema, table);
        try (Connection sc = open(srcUrl, user, pass, jar);
             Connection tc = open(dstUrl, user, pass, jar);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, amount NUMERIC(10,2))";
            sst.execute("CREATE TABLE \"" + schema + "\".\"" + table + "\"" + ddl);
            tst.execute("CREATE TABLE \"" + schema + "\".\"" + table + "\"" + ddl);
            for (int i = 1; i <= 5; i++) {
                sst.execute("INSERT INTO \"" + schema + "\".\"" + table + "\" VALUES ("
                        + i + ", 'seed-" + i + "', " + i + ".5)");
            }
        }
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.PG_LOGICAL_CDC);
        config.getTables().add(table);
        Project project = new Project();
        project.setName("gauss-cdc-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(true);
        project = projects.save(project);
        taskStore.ensureTask(project);
        final long projectId = project.getId();
        try {
            CdcProbeResult probe = operations.probeProject(projectId);
            assertThat(probe.passed()).as("%s", probe.getChecks()).isTrue();
            manager.ensureStarted(project);
            waitFor("baseline done", 120_000, () -> positions.find(projectId)
                    .map(CdcPosition::isBaselineDone).orElse(false));
            waitFor("seed rows", 60_000, () -> {
                try {
                    return count(dstUrl, user, pass, jar, "SELECT COUNT(*) FROM \"" + schema
                            + "\".\"" + table + "\"") == 5;
                } catch (Exception e) {
                    return false;
                }
            });
            try (Connection sc = open(srcUrl, user, pass, jar);
                 Statement st = sc.createStatement()) {
                st.execute("INSERT INTO \"" + schema + "\".\"" + table
                        + "\" VALUES (6, 'streamed', 6.50)");
                st.execute("UPDATE \"" + schema + "\".\"" + table
                        + "\" SET name = 'changed' WHERE id = 2");
                st.execute("DELETE FROM \"" + schema + "\".\"" + table + "\" WHERE id = 3");
            }
            waitFor("streamed changes", 90_000, () -> {
                try {
                    return count(dstUrl, user, pass, jar, "SELECT COUNT(*) FROM \""
                            + schema + "\".\"" + table + "\"") == 5
                            && "streamed".equals(str(dstUrl, user, pass, jar,
                                    "SELECT name FROM \"" + schema + "\".\"" + table
                                            + "\" WHERE id = 6"))
                            && "changed".equals(str(dstUrl, user, pass, jar,
                                    "SELECT name FROM \"" + schema + "\".\"" + table
                                            + "\" WHERE id = 2"))
                            && count(dstUrl, user, pass, jar, "SELECT COUNT(*) FROM \""
                                    + schema + "\".\"" + table + "\" WHERE id = 3") == 0;
                } catch (Exception e) {
                    return false;
                }
            });
            String lsn = positions.find(projectId).map(CdcPosition::getLsn).orElse("");
            assertThat(lsn).matches("(?i)0/[0-9a-f]+");
            manager.ensureStopped(projectId);
        } finally {
            try {
                manager.ensureStopped(projectId);
                Project fresh = projects.findById(projectId).orElse(null);
                if (fresh != null && Boolean.TRUE.equals(fresh.getEnabled())) {
                    fresh.setEnabled(false);
                    projects.save(fresh);
                }
            } catch (RuntimeException ignored) {
                // best effort
            }
            cleanObjects(srcUrl, user, pass, jar, schema, table);
            try {
                dropTable(dstUrl, user, pass, jar, schema, table);
            } catch (Exception ignored) {
                // best effort
            }
        }
    }

    @Test
    void restartResumesAndExtendedTypesReplay() throws Exception {
        String srcUrl = System.getenv("JYNC_GAUSSDB_IT_URL");
        String dstUrl = env("JYNC_GAUSSDB_IT_PG_URL", "");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!dstUrl.isBlank(), "JYNC_GAUSSDB_IT_PG_URL is required");
        assumeTrue(!jar.isBlank(), "JYNC_GAUSSDB_IT_JAR is required");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "JYNC_GAUSSDB_IT_PASSWORD is required");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String table = "gdb_cdc_types";
        DatabaseConfig source = saved("gdb-cdc-types-src", srcUrl, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = saved("gdb-cdc-types-tgt", dstUrl, schema, user, pass,
                ConnectionRole.TARGET, jar);
        cleanObjects(srcUrl, user, pass, jar, schema, table);
        dropTable(dstUrl, user, pass, jar, schema, table);
        String ddl = " (id BIGINT PRIMARY KEY, u UUID, j JSON, jb JSONB, ia INTEGER[],"
                + " bin BYTEA, tm TIME, tstz TIMESTAMPTZ, name TEXT)";
        String uuid = "123e4567-e89b-12d3-a456-426614174000";
        String uuid2 = "123e4567-e89b-12d3-a456-426614174001";
        try (Connection sc = open(srcUrl, user, pass, jar);
             Connection tc = open(dstUrl, user, pass, jar);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            sst.execute("CREATE TABLE \"" + schema + "\".\"" + table + "\"" + ddl);
            tst.execute("CREATE TABLE \"" + schema + "\".\"" + table + "\"" + ddl);
            sst.execute("INSERT INTO \"" + schema + "\".\"" + table
                    + "\" VALUES (1, '" + uuid + "', '{\"a\":1}', '{\"b\":[1,2]}',"
                    + " '{1,2,3}', '\\x6162', '03:04:05',"
                    + " '2026-01-02 03:04:05+00', 'seed')");
        }
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.PG_LOGICAL_CDC);
        config.getTables().add(table);
        Project project = new Project();
        project.setName("gauss-cdc-types-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(true);
        project = projects.save(project);
        taskStore.ensureTask(project);
        final long projectId = project.getId();
        try {
            manager.ensureStarted(project);
            waitFor("types baseline done", 120_000, () -> positions.find(projectId)
                    .map(CdcPosition::isBaselineDone).orElse(false));
            waitFor("seed type row", 60_000, () -> {
                try {
                    return count(dstUrl, user, pass, jar, "SELECT COUNT(*) FROM \"" + schema
                            + "\".\"" + table + "\"") == 1;
                } catch (Exception e) {
                    return false;
                }
            });
            String lsnBefore = positions.find(projectId).map(CdcPosition::getLsn).orElse("");
            manager.ensureStopped(projectId);

            try (Connection sc = open(srcUrl, user, pass, jar);
                 Statement st = sc.createStatement()) {
                st.execute("INSERT INTO \"" + schema + "\".\"" + table + "\" VALUES (2, '"
                        + uuid2 + "', '{\"c\":3}', '{\"d\":[4,5]}', '{4,5}',"
                        + " '\\x6364', '05:06:07', '2026-02-03 04:05:06+00', 'second')");
                st.execute("UPDATE \"" + schema + "\".\"" + table
                        + "\" SET name = 'changed' WHERE id = 1");
            }
            try (Connection tc = open(dstUrl, user, pass, jar);
                 Statement st = tc.createStatement()) {
                st.execute("DELETE FROM \"" + schema + "\".\"" + table + "\" WHERE id = 1");
            }
            manager.ensureStarted(projects.findById(projectId).orElseThrow());
            waitFor("resumed typed changes", 90_000, () -> {
                try {
                    return count(dstUrl, user, pass, jar, "SELECT COUNT(*) FROM \""
                            + schema + "\".\"" + table + "\"") == 2
                            && "changed".equals(str(dstUrl, user, pass, jar,
                                    "SELECT name FROM \"" + schema + "\".\"" + table
                                            + "\" WHERE id = 1"))
                            && "second".equals(str(dstUrl, user, pass, jar,
                                    "SELECT name FROM \"" + schema + "\".\"" + table
                                            + "\" WHERE id = 2"))
                            && "true".equalsIgnoreCase(str(dstUrl, user, pass, jar,
                                    "SELECT (u = '" + uuid + "'::uuid)::text FROM \""
                                            + schema + "\".\"" + table
                                            + "\" WHERE id = 1"))
                            && "true".equalsIgnoreCase(str(dstUrl, user, pass, jar,
                                    "SELECT (ia = '{1,2,3}'::integer[])::text FROM \""
                                            + schema + "\".\"" + table
                                            + "\" WHERE id = 1"))
                            && "true".equalsIgnoreCase(str(dstUrl, user, pass, jar,
                                    "SELECT (encode(bin,'hex') = '6162')::text FROM \""
                                            + schema + "\".\"" + table
                                            + "\" WHERE id = 1"));
                } catch (Exception e) {
                    return false;
                }
            });
            String lsnAfter = positions.find(projectId).map(CdcPosition::getLsn).orElse("");
            assertThat(lsnAfter).matches("(?i)0/[0-9a-f]+");
            assertThat(lsnBefore).isNotBlank();
            manager.ensureStopped(projectId);
        } finally {
            try {
                manager.ensureStopped(projectId);
                Project fresh = projects.findById(projectId).orElse(null);
                if (fresh != null && Boolean.TRUE.equals(fresh.getEnabled())) {
                    fresh.setEnabled(false);
                    projects.save(fresh);
                }
            } catch (RuntimeException ignored) {
                // best effort
            }
            cleanObjects(srcUrl, user, pass, jar, schema, table);
            try {
                dropTable(dstUrl, user, pass, jar, schema, table);
            } catch (Exception ignored) {
                // best effort
            }
        }
    }

    @Test
    void publicationRefreshPublishesAnAddedTable() throws Exception {
        String srcUrl = System.getenv("JYNC_GAUSSDB_IT_URL");
        String dstUrl = env("JYNC_GAUSSDB_IT_PG_URL", "");
        String jar = env("JYNC_GAUSSDB_IT_JAR", "");
        assumeTrue(!dstUrl.isBlank() && !jar.isBlank(), "env missing");
        String user = env("JYNC_GAUSSDB_IT_USER", "jync_app");
        String pass = env("JYNC_GAUSSDB_IT_PASSWORD", "");
        assumeTrue(!pass.isBlank(), "env missing");
        String schema = env("JYNC_GAUSSDB_IT_SCHEMA", "public");
        String t1 = "gdb_pub_t1";
        String t2 = "gdb_pub_t2";
        DatabaseConfig source = saved("gdb-pub-src", srcUrl, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = saved("gdb-pub-tgt", dstUrl, schema, user, pass,
                ConnectionRole.TARGET, jar);
        cleanObjects(srcUrl, user, pass, jar, schema, t1);
        cleanObjects(srcUrl, user, pass, jar, schema, t2);
        dropTable(dstUrl, user, pass, jar, schema, t1);
        dropTable(dstUrl, user, pass, jar, schema, t2);
        String ddl = " (id BIGINT PRIMARY KEY, name TEXT)";
        try (Connection sc = open(srcUrl, user, pass, jar);
             Connection tc = open(dstUrl, user, pass, jar);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            sst.execute("CREATE TABLE \"" + schema + "\".\"" + t1 + "\"" + ddl);
            sst.execute("CREATE TABLE \"" + schema + "\".\"" + t2 + "\"" + ddl);
            tst.execute("CREATE TABLE \"" + schema + "\".\"" + t1 + "\"" + ddl);
            tst.execute("CREATE TABLE \"" + schema + "\".\"" + t2 + "\"" + ddl);
            sst.execute("INSERT INTO \"" + schema + "\".\"" + t1
                    + "\" VALUES (1, 'seed-one')");
            sst.execute("INSERT INTO \"" + schema + "\".\"" + t2
                    + "\" VALUES (1, 'seed-two')");
        }
        SyncConfig initial = new SyncConfig();
        initial.setCaptureStrategy(CaptureStrategy.PG_LOGICAL_CDC);
        initial.getTables().add(t1);
        Project project = new Project();
        project.setName("gauss-cdc-pub-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(initial));
        project.setEnabled(true);
        project = projects.save(project);
        final long projectId = project.getId();
        // Pre-create the real publication with only t1, then expand the project selection;
        // the consumer must ALTER it to include t2 before the slot starts decoding.
        try (Connection sc = open(srcUrl, user, pass, jar); Statement st = sc.createStatement()) {
            st.execute("CREATE PUBLICATION \"jync_gdb_pub_" + projectId + "\" FOR TABLE \""
                    + schema + "\".\"" + t1 + "\"");
        }
        SyncConfig expanded = new SyncConfig();
        expanded.setCaptureStrategy(CaptureStrategy.PG_LOGICAL_CDC);
        expanded.getTables().add(t1);
        expanded.getTables().add(t2);
        project.setSyncConfig(factory.serializeConfig(expanded));
        project = projects.save(project);
        taskStore.ensureTask(project);
        final Project runningProject = project;
        try {
            manager.ensureStarted(runningProject);
            waitFor("publication baseline", 120_000, () -> positions.find(projectId)
                    .map(CdcPosition::isBaselineDone).orElse(false));
            waitFor("both seed rows", 60_000, () -> {
                try {
                    return count(dstUrl, user, pass, jar, "SELECT COUNT(*) FROM \"" + schema
                            + "\".\"" + t1 + "\"") == 1
                            && count(dstUrl, user, pass, jar, "SELECT COUNT(*) FROM \""
                                    + schema + "\".\"" + t2 + "\"") == 1;
                } catch (Exception e) {
                    return false;
                }
            });
            try (Connection sc = open(srcUrl, user, pass, jar); Statement st = sc.createStatement()) {
                st.execute("INSERT INTO \"" + schema + "\".\"" + t2
                        + "\" VALUES (2, 'added-table')");
            }
            waitFor("added table change", 90_000, () -> {
                try {
                    return "added-table".equals(str(dstUrl, user, pass, jar,
                            "SELECT name FROM \"" + schema + "\".\"" + t2
                                    + "\" WHERE id = 2"));
                } catch (Exception e) {
                    return false;
                }
            });
            manager.ensureStopped(projectId);
        } finally {
            try {
                manager.ensureStopped(projectId);
                Project fresh = projects.findById(projectId).orElse(null);
                if (fresh != null && Boolean.TRUE.equals(fresh.getEnabled())) {
                    fresh.setEnabled(false);
                    projects.save(fresh);
                }
            } catch (RuntimeException ignored) {
                // best effort
            }
            cleanObjects(srcUrl, user, pass, jar, schema, t1);
            cleanObjects(srcUrl, user, pass, jar, schema, t2);
            try {
                dropTable(dstUrl, user, pass, jar, schema, t1);
                dropTable(dstUrl, user, pass, jar, schema, t2);
            } catch (Exception ignored) {
                // best effort
            }
        }
    }

    private void cleanObjects(String url, String user, String pass, String jar, String schema,
                              String table) throws Exception {
        try (Connection c = open(url, user, pass, jar); Statement st = c.createStatement()) {
            try {
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + table + "\"");
            } catch (Exception ignored) {
                // best effort
            }
            List<String> slots = new ArrayList<>();
            try (ResultSet rs = st.executeQuery(
                    "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'jync_gdb_it_%'")) {
                while (rs.next()) {
                    slots.add(rs.getString(1));
                }
            }
            for (String slot : slots) {
                try {
                    st.execute("SELECT pg_drop_replication_slot('" + slot.replace("'", "''") + "')");
                } catch (Exception ignored) {
                    // already gone or active
                }
            }
            List<String> pubs = new ArrayList<>();
            try (ResultSet rs = st.executeQuery(
                    "SELECT pubname FROM pg_publication WHERE pubname LIKE 'jync_gdb_pub_%'")) {
                while (rs.next()) {
                    pubs.add(rs.getString(1));
                }
            }
            for (String pub : pubs) {
                try {
                    st.execute("DROP PUBLICATION IF EXISTS \"" + pub.replace("\"", "\"\"") + "\"");
                } catch (Exception ignored) {
                    // best effort
                }
            }
        }
    }

    private void dropTable(String url, String user, String pass, String jar, String schema,
                           String table) throws Exception {
        try (Connection c = open(url, user, pass, jar); Statement st = c.createStatement()) {
            try {
                st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + table + "\"");
            } catch (Exception ignored) {
                // best effort
            }
        }
    }

    private DatabaseConfig saved(String name, String url, String schema, String user,
                                 String pass, ConnectionRole role, String jar) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name);
        c.setType(DatabaseType.GAUSSDB);
        c.setRole(role);
        c.setCustomUrl(url);
        c.setSchemaName(schema);
        c.setUsername(user);
        c.setPassword(crypto.encrypt(pass));
        c.setCustomJarPath(jar);
        return configs.save(c);
    }

    private Connection open(String url, String user, String pass, String jar) throws Exception {
        ClassLoader loader = driverLoader.ensureDriverLoaded(
                DatabaseType.GAUSSDB.getDriverClassName(), jar);
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(loader);
        try {
            return DriverManager.getConnection(url, user, pass);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private long count(String url, String user, String pass, String jar, String sql)
            throws Exception {
        try (Connection c = open(url, user, pass, jar); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private String str(String url, String user, String pass, String jar, String sql)
            throws Exception {
        try (Connection c = open(url, user, pass, jar); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static void waitFor(String what, long timeoutMs, BooleanSupplier condition)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(200L);
        }
    }
}
