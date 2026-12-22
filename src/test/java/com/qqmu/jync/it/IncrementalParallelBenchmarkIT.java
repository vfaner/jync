package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Regression benchmark for parallel incremental windows on real PostgreSQL:
 * sequential vs 2/4 workers for COPY passthrough and DIRECT_BATCH. Results are printed
 * only; no machine-speed assertions. Run explicitly with
 * {@code JYNC_BENCH_PG_URL=... JYNC_BENCH_PG_PASSWORD=... mvn -Dtest=IncrementalParallelBenchmarkIT test}.
 *
 * Env: JYNC_BENCH_PG_URL, JYNC_BENCH_PG_USER (default jync_app), JYNC_BENCH_PG_PASSWORD,
 * JYNC_BENCH_PG_SCHEMA (default public), JYNC_BENCH_ROWS (default 20000),
 * JYNC_BENCH_PAYLOAD (default 256).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:incparbench;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "app.tls.enabled=false", "app.tls.directory=target/benchmark-tls",
        "jync.node-id=benchmark-node",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-bulk-min-rows=0",
        "sync.incremental-pg-copy-min-rows=1", "sync.incremental-parallel-min-rows=0",
        "sync.full-load-parallelism=4", "sync.batch-size=1000",
        "sync.same-instance-server-baseline=false"
})
@EnabledIfEnvironmentVariable(named = "JYNC_BENCH_PG_URL", matches = ".+")
class IncrementalParallelBenchmarkIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private SyncProperties properties;
    @Autowired private CryptoUtil crypto;

    private record Scenario(String tag, boolean copyPassthrough, int workers) {
    }

    private record BenchResult(long ms, String path) {
    }

    @Test
    void sequentialVsParallelIncrementalCopyAndDirectBatch() throws Exception {
        String url = System.getenv("JYNC_BENCH_PG_URL");
        String user = env("JYNC_BENCH_PG_USER", "jync_app");
        String pass = System.getenv("JYNC_BENCH_PG_PASSWORD");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_BENCH_PG_PASSWORD is required");
        String schema = env("JYNC_BENCH_PG_SCHEMA", "public");
        int rows = Integer.parseInt(env("JYNC_BENCH_ROWS", "20000"));
        int payload = Integer.parseInt(env("JYNC_BENCH_PAYLOAD", "256"));
        Scenario[] scenarios = {
                new Scenario("copy_single", true, 0),
                new Scenario("copy_par2", true, 2),
                new Scenario("copy_par4", true, 4),
                new Scenario("batch_single", false, 0),
                new Scenario("batch_par2", false, 2),
                new Scenario("batch_par4", false, 4)
        };
        for (Scenario scenario : scenarios) {
            String src = "jync_bench_" + scenario.tag + "_src";
            String dst = "jync_bench_" + scenario.tag + "_dst";
            cleanTables(url, user, pass, schema, src, dst);
            try {
                BenchResult bench = runScenario(url, user, pass, schema, src, dst, scenario,
                        rows, payload);
                System.out.println("[BENCH incremental] mode=" + (scenario.copyPassthrough()
                        ? "COPY" : "DIRECT_BATCH")
                        + " scenario=" + scenario.tag
                        + " workers=" + Math.max(1, scenario.workers())
                        + " rows=" + rows
                        + " ms=" + bench.ms()
                        + " rowsPerSec=" + Math.round(rows * 1000.0 / Math.max(1, bench.ms()))
                        + " path=" + bench.path());
            } finally {
                cleanTables(url, user, pass, schema, src, dst);
            }
        }
    }

    private BenchResult runScenario(String url, String user, String pass, String schema,
                                    String src, String dst, Scenario scenario, int rows,
                                    int payload) throws Exception {
        try (Connection sc = DriverManager.getConnection(url, user, pass);
             Connection tc = DriverManager.getConnection(url, user, pass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            String ddl = " (id BIGINT PRIMARY KEY, name TEXT, payload TEXT,"
                    + " updated_seq BIGINT NOT NULL)";
            sst.execute("CREATE TABLE \"" + schema + "\".\"" + src + "\"" + ddl);
            tst.execute("CREATE TABLE \"" + schema + "\".\"" + dst + "\"" + ddl);
            sst.execute("CREATE INDEX jync_bench_" + scenario.tag
                    + "_upd ON \"" + schema + "\".\"" + src + "\" (updated_seq)");
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO \""
                    + schema + "\".\"" + src + "\" VALUES (?,?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setString(3, "x".repeat(payload));
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            sst.execute("ANALYZE \"" + schema + "\".\"" + src + "\"");
        }
        Project project = savedProject(url, schema, user, pass, src, dst, scenario.tag);
        try {
            properties.setIncrementalPgCopyMinRows(scenario.copyPassthrough() ? 1 : 0);
            properties.setIncrementalBulkMinRows(0);
            properties.setIncrementalParallelMinRows(scenario.workers() > 0 ? 1 : 0);
            properties.setFullLoadParallelism(Math.max(1, scenario.workers()));
            properties.setBatchSize(1000);
            assertThat(engine.runCycle(factory.build(project, "it-lock", null)).isSuccess())
                    .as("initial full load for " + scenario.tag).isTrue();
            try (Connection sc = DriverManager.getConnection(url, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO \""
                         + schema + "\".\"" + src + "\" VALUES (?,?,?,?)")) {
                String pay = "y".repeat(payload);
                for (int i = 1; i <= rows; i++) {
                    ps.setLong(1, 1000L + i);
                    ps.setString(2, "new" + i);
                    ps.setString(3, pay);
                    ps.setLong(4, 1000L + i);
                    ps.addBatch();
                    if (i % 1000 == 0) {
                        ps.executeBatch();
                    }
                }
                ps.executeBatch();
            }
            IncrementalPathStats.clear();
            long start = System.nanoTime();
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            long ms = (System.nanoTime() - start) / 1_000_000L;
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            String path = IncrementalPathStats.snapshot(project.getId())
                    .get(src.toUpperCase()).path().name();
            String expected = scenario.copyPassthrough()
                    ? (scenario.workers() > 0 ? "PARALLEL_COPY" : "COPY_PASSTHROUGH")
                    : (scenario.workers() > 0 ? "PARALLEL_BATCH" : "DIRECT_BATCH");
            assertThat(path).as("path for " + scenario.tag).isEqualTo(expected);
            try (Connection tc = DriverManager.getConnection(url, user, pass);
                 Statement tst = tc.createStatement();
                 ResultSet rs = tst.executeQuery("SELECT COUNT(*), COUNT(DISTINCT id) FROM \""
                         + schema + "\".\"" + dst + "\"")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(2L + rows);
                assertThat(rs.getLong(2)).isEqualTo(2L + rows);
            }
            return new BenchResult(ms, path);
        } finally {
            IncrementalPathStats.clear();
        }
    }

    private Project savedProject(String url, String schema, String user, String pass,
                                 String src, String dst, String tag) {
        DatabaseConfig source = savedConfig("bench-" + tag + "-src", url, schema, user, pass,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("bench-" + tag + "-dst", url, schema, user, pass,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project p = new Project();
        p.setName("bench-" + tag + "-" + System.nanoTime());
        p.setSourceDbId(source.getId());
        p.setTargetDbId(target.getId());
        p.setSyncConfig(factory.serializeConfig(config));
        p.setEnabled(false);
        return projects.save(p);
    }

    private DatabaseConfig savedConfig(String name, String url, String schema, String user,
                                       String pass, ConnectionRole role) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name + "-" + System.nanoTime());
        c.setType(DatabaseType.POSTGRESQL);
        c.setRole(role);
        c.setCustomUrl(url);
        c.setSchemaName(schema);
        c.setUsername(user);
        c.setPassword(crypto.encrypt(pass));
        return configs.save(c);
    }

    private static void cleanTables(String url, String user, String pass, String schema,
                                    String src, String dst) {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement()) {
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + dst + "\"");
            st.execute("DROP TABLE IF EXISTS \"" + schema + "\".\"" + src + "\"");
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
