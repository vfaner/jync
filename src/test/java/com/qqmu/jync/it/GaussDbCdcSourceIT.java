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
