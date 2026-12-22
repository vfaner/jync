package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;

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
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Regression benchmark for cross-product BINARY COPY with extended scalar/array types.
 * Uses the same JYNC_PGBIN_IT_* env variables as the compatibility matrix, so a validated
 * source/target pair can be measured without changing the test.
 *
 * Env: JYNC_PGBIN_IT_SRC_URL / DST_URL and the matching TYPE/USER/PASSWORD/SCHEMA/JAR,
 * JYNC_PGBIN_BENCH_ROWS (default 10000).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pgbinbench;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "app.tls.enabled=false", "app.tls.directory=target/benchmark-tls",
        "jync.node-id=benchmark-node",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0", "sync.incremental-parallel-min-rows=0",
        "sync.same-instance-server-baseline=false"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PGBIN_IT_SRC_URL", matches = ".+")
class PgBinaryCopyExtendedBenchmarkIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private DataSourceManager dataSourceManager;
    @Autowired private CryptoUtil crypto;

    @Test
    void extendedTypeBinaryCopyFullLoadThroughput() throws Exception {
        String srcUrl = System.getenv("JYNC_PGBIN_IT_SRC_URL");
        String dstUrl = System.getenv("JYNC_PGBIN_IT_DST_URL");
        assumeTrue(dstUrl != null && !dstUrl.isBlank(), "JYNC_PGBIN_IT_DST_URL is required");
        String srcUser = env("JYNC_PGBIN_IT_SRC_USER", "jync_app");
        String srcPass = env("JYNC_PGBIN_IT_SRC_PASSWORD", "");
        String dstUser = env("JYNC_PGBIN_IT_DST_USER", srcUser);
        String dstPass = env("JYNC_PGBIN_IT_DST_PASSWORD", srcPass);
        assumeTrue(!srcPass.isBlank() && !dstPass.isBlank(), "passwords are required");
        String srcSchema = env("JYNC_PGBIN_IT_SRC_SCHEMA", "public");
        String dstSchema = env("JYNC_PGBIN_IT_DST_SCHEMA", "public");
        DatabaseType srcType = DatabaseType.fromName(env("JYNC_PGBIN_IT_SRC_TYPE", "POSTGRESQL"));
        DatabaseType dstType = DatabaseType.fromName(env("JYNC_PGBIN_IT_DST_TYPE", "POSTGRESQL"));
        String srcJar = env("JYNC_PGBIN_IT_SRC_JAR", "");
        String dstJar = env("JYNC_PGBIN_IT_DST_JAR", "");
        int rows = Integer.parseInt(env("JYNC_PGBIN_BENCH_ROWS", "10000"));
        String src = "jync_bin_bench_src";
        String dst = "jync_bin_bench_dst";
        String ddl = " (id INT PRIMARY KEY, u UUID, j JSON, jb JSONB, t TIME, tz TIMETZ,"
                + " ts TIMESTAMP, tstz TIMESTAMPTZ, ia INT[], ta TEXT[], va VARCHAR(100)[],"
                + " ba BOOLEAN[], ua UUID[], na NUMERIC(12,3)[], da DATE[],"
                + " fa DOUBLE PRECISION[], tma TIME[], tsa TIMESTAMP[],"
                + " tstza TIMESTAMPTZ[], updated_seq BIGINT NOT NULL)";
        DatabaseConfig source = savedConfig("pgbin-bench-src", srcType, srcUrl, srcSchema,
                srcUser, srcPass, srcJar, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("pgbin-bench-dst", dstType, dstUrl, dstSchema,
                dstUser, dstPass, dstJar, ConnectionRole.TARGET);
        FullLoadPathStats.clear();
        try (Connection sc = dataSourceManager.getConnection(source);
             Connection tc = dataSourceManager.getConnection(target);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, srcSchema, src);
            dropQuietly(tst, dstSchema, dst);
            sst.execute("CREATE TABLE " + q(srcSchema, src) + ddl);
            tst.execute("CREATE TABLE " + q(dstSchema, dst) + ddl);
            sst.execute("CREATE INDEX jync_bin_bench_upd ON " + q(srcSchema, src)
                    + " (updated_seq)");
            sc.setAutoCommit(false);
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO " + q(srcSchema, src)
                    + " (id, u, j, jb, t, tz, ts, tstz, ia, ta, va, ba, ua, na, da, fa,"
                    + " tma, tsa, tstza, updated_seq) VALUES"
                    + " (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
                for (int i = 1; i <= rows; i++) {
                    ps.setInt(1, i);
                    ps.setString(2, String.format("00000000-0000-0000-0000-%012d", i));
                    ps.setString(3, "{\"k\":" + i + "}");
                    ps.setString(4, "{\"n\":[1,2," + i + "]}");
                    ps.setString(5, "03:04:05.123456");
                    ps.setString(6, "03:04:05.123456+08:00");
                    ps.setString(7, "2026-01-02 03:04:05.123456");
                    ps.setString(8, "2026-01-02 03:04:05.123456+00");
                    ps.setString(9, "{1,NULL," + i + "}");
                    ps.setString(10, "{a,\"b,c\",NULL}");
                    ps.setString(11, "{v" + i + "}");
                    ps.setString(12, "{t,f}");
                    ps.setString(13, "{\"00000000-0000-0000-0000-000000000000\"}");
                    ps.setString(14, "{1.250,-3.500}");
                    ps.setString(15, "{2026-01-02}");
                    ps.setString(16, "{1.5,-2.25}");
                    ps.setString(17, "{01:02:03.123456}");
                    ps.setString(18, "{\"2026-01-02 03:04:05.123456\"}");
                    ps.setString(19, "{\"2026-01-02 03:04:05+00\"}");
                    ps.setLong(20, i);
                    ps.addBatch();
                    if (i % 1000 == 0) {
                        ps.executeBatch();
                    }
                }
                ps.executeBatch();
            }
            sc.commit();
            sc.setAutoCommit(true);
        }
        SyncConfig config = new SyncConfig();
        config.setTables(java.util.Set.of(src));
        config.setTableNameMapping(java.util.Map.of(src, dst));
        config.setCursorColumns(java.util.Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("pg-bin-bench-" + System.nanoTime());
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            long start = System.nanoTime();
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            long ms = (System.nanoTime() - start) / 1_000_000L;
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            long count;
            try (Connection tc = dataSourceManager.getConnection(target);
                 Statement tst = tc.createStatement();
                 ResultSet rs = tst.executeQuery("SELECT COUNT(*) FROM " + q(dstSchema, dst))) {
                assertThat(rs.next()).isTrue();
                count = rs.getLong(1);
            }
            assertThat(count).isEqualTo(rows);
            String path = FullLoadPathStats.snapshot(project.getId())
                    .get(src.toUpperCase()).path().name();
            System.out.println("[BENCH binary-copy] src=" + srcType + " dst=" + dstType
                    + " rows=" + rows + " ms=" + ms
                    + " rowsPerSec=" + Math.round(rows * 1000.0 / Math.max(1, ms))
                    + " path=" + path);
        } finally {
            FullLoadPathStats.clear();
            try (Connection sc = dataSourceManager.getConnection(source);
                 Connection tc = dataSourceManager.getConnection(target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, srcSchema, src);
                dropQuietly(tst, dstSchema, dst);
            }
        }
    }

    private DatabaseConfig savedConfig(String name, DatabaseType type, String url,
                                       String schema, String user, String pass, String jar,
                                       ConnectionRole role) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name + "-" + System.nanoTime());
        c.setType(type);
        c.setRole(role);
        c.setCustomUrl(url);
        c.setSchemaName(schema);
        c.setUsername(user);
        c.setPassword(crypto.encrypt(pass));
        if (jar != null && !jar.isBlank()) {
            c.setCustomJarPath(jar);
        }
        return configs.save(c);
    }

    private static String q(String schema, String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static void dropQuietly(Statement st, String schema, String table) {
        try {
            st.execute("DROP TABLE IF EXISTS " + q(schema, table));
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
