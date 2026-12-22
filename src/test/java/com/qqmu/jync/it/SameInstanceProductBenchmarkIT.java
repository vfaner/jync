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
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Env-gated performance regression for same-instance full load and parallel incremental
 * windows on non-PostgreSQL products. Each product test is opt-in through its existing
 * JYNC_*_IT_* variables; results are printed only and never asserted against wall-clock
 * thresholds.
 *
 * Env: product JYNC_*_IT_URL/USER/PASSWORD/SCHEMA, JYNC_BENCH_PRODUCT_ROWS (default 5000).
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:sameinstanceproductbench;MODE=MySQL;"
                + "DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100000",
        "sync.batch-size=1000", "sync.bulk-merge-min-rows=0",
        "sync.incremental-pg-copy-min-rows=0", "sync.incremental-bulk-min-rows=0",
        "sync.incremental-parallel-min-rows=0", "sync.full-load-parallelism=2"
})
class SameInstanceProductBenchmarkIT {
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

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL8_IT_URL", matches = ".+")
    void mysql8SameInstanceAndParallelIncremental() throws Exception {
        String url = System.getenv("JYNC_MYSQL8_IT_URL");
        bench("mysql8", DatabaseType.MYSQL, url, url,
                env("JYNC_MYSQL_IT_SCHEMA", "test"), env("JYNC_MYSQL_IT_SCHEMA", "test"),
                env("JYNC_MYSQL_IT_USER", "root"), System.getenv("JYNC_MYSQL_IT_PASSWORD"),
                env("JYNC_MYSQL_IT_USER", "root"), System.getenv("JYNC_MYSQL_IT_PASSWORD"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL57_IT_URL", matches = ".+")
    void mysql57SameInstanceAndParallelIncremental() throws Exception {
        String url = System.getenv("JYNC_MYSQL57_IT_URL");
        bench("mysql57", DatabaseType.MYSQL, url, url,
                env("JYNC_MYSQL_IT_SCHEMA", "test"), env("JYNC_MYSQL_IT_SCHEMA", "test"),
                env("JYNC_MYSQL_IT_USER", "root"), System.getenv("JYNC_MYSQL_IT_PASSWORD"),
                env("JYNC_MYSQL_IT_USER", "root"), System.getenv("JYNC_MYSQL_IT_PASSWORD"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MARIADB_IT_URL", matches = ".+")
    void mariadbSameInstanceAndParallelIncremental() throws Exception {
        String url = System.getenv("JYNC_MARIADB_IT_URL");
        bench("mariadb", DatabaseType.MARIADB, url, url,
                env("JYNC_MARIADB_IT_SCHEMA", "test"), env("JYNC_MARIADB_IT_SCHEMA", "test"),
                env("JYNC_MARIADB_IT_USER", "root"),
                System.getenv("JYNC_MARIADB_IT_PASSWORD"),
                env("JYNC_MARIADB_IT_USER", "root"),
                System.getenv("JYNC_MARIADB_IT_PASSWORD"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_ORACLE_IT_URL", matches = ".+")
    void oracleSameInstanceAndParallelIncremental() throws Exception {
        String url = System.getenv("JYNC_ORACLE_IT_URL");
        String user = env("JYNC_ORACLE_IT_USER", "SYSTEM");
        String schema = env("JYNC_ORACLE_IT_SCHEMA", user.toUpperCase());
        bench("oracle", DatabaseType.ORACLE, url, url, schema, schema, user,
                System.getenv("JYNC_ORACLE_IT_PASSWORD"), user,
                System.getenv("JYNC_ORACLE_IT_PASSWORD"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_DM_IT_URL", matches = ".+")
    void dmSameInstanceAndParallelIncremental() throws Exception {
        String url = System.getenv("JYNC_DM_IT_URL");
        String user = env("JYNC_DM_IT_USER", "SYSDBA");
        String schema = env("JYNC_DM_IT_SCHEMA", user);
        bench("dm", DatabaseType.DM, url, url, schema, schema, user,
                System.getenv("JYNC_DM_IT_PASSWORD"), user,
                System.getenv("JYNC_DM_IT_PASSWORD"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_YASHAN_IT_URL", matches = ".+")
    void yashanSameInstanceAndParallelIncremental() throws Exception {
        String url = System.getenv("JYNC_YASHAN_IT_URL");
        String user = System.getenv("JYNC_YASHAN_IT_USER");
        String pass = System.getenv("JYNC_YASHAN_IT_PASSWORD");
        String srcSchema = System.getenv("JYNC_YASHAN_IT_SCHEMA");
        String dstSchema = env("JYNC_YASHAN_IT_TARGET_SCHEMA", srcSchema);
        bench("yashan", DatabaseType.YASHANDB, url, url, srcSchema, dstSchema, user, pass,
                user, pass);
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_SQLSERVER_IT_URL", matches = ".+")
    void sqlServerSameInstanceAndParallelIncremental() throws Exception {
        String url = System.getenv("JYNC_SQLSERVER_IT_URL");
        String user = env("JYNC_SQLSERVER_IT_USER", "sa");
        String schema = env("JYNC_SQLSERVER_IT_SCHEMA", "dbo");
        bench("sqlserver", DatabaseType.SQLSERVER, url, url, schema, schema, user,
                System.getenv("JYNC_SQLSERVER_IT_PASSWORD"), user,
                System.getenv("JYNC_SQLSERVER_IT_PASSWORD"));
    }

    private void bench(String tag, DatabaseType type, String srcUrl, String dstUrl,
                       String srcSchema, String dstSchema, String srcUser, String srcPass,
                       String dstUser, String dstPass) throws Exception {
        assumeTrue(srcUser != null && srcPass != null && dstUser != null && dstPass != null,
                "source/target credentials are required for " + tag);
        int rows = Math.max(10, Integer.parseInt(env("JYNC_BENCH_PRODUCT_ROWS", "5000")));
        int window = Math.max(10, rows / 2);
        boolean mysql = type.getFamily() == DatabaseType.DialectFamily.MYSQL;
        String src = mysql ? "jync_bench_si_src" : "JYNC_BENCH_SI_SRC";
        String dst = mysql ? "jync_bench_si_dst" : "JYNC_BENCH_SI_DST";
        String ddl = switch (type) {
            case ORACLE, DM, YASHANDB -> " (ID NUMBER(10) PRIMARY KEY,"
                    + " NAME VARCHAR2(50), UPDATED_SEQ NUMBER(10) NOT NULL)";
            case SQLSERVER -> " (ID BIGINT PRIMARY KEY, NAME NVARCHAR(50),"
                    + " UPDATED_SEQ BIGINT NOT NULL)";
            default -> " (ID BIGINT PRIMARY KEY, NAME VARCHAR(50),"
                    + " UPDATED_SEQ BIGINT NOT NULL)";
        };
        try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
             Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, type, srcSchema, src);
            dropQuietly(tst, type, dstSchema, dst);
            sst.execute("CREATE TABLE " + q(type, srcSchema, src) + ddl);
            tst.execute("CREATE TABLE " + q(type, dstSchema, dst) + ddl);
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                    + q(type, srcSchema, src) + " (ID, NAME, UPDATED_SEQ) VALUES (?, ?, ?)")) {
                for (int i = 1; i <= rows; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, tag + "-" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                    if (i % 1000 == 0) {
                        ps.executeBatch();
                    }
                }
                ps.executeBatch();
            }
            sst.execute("CREATE INDEX jync_bsi_idx ON " + q(type, srcSchema, src)
                    + " (UPDATED_SEQ)");
        }
        Project project = savedProject(tag, type, srcUrl, dstUrl, srcSchema, dstSchema,
                srcUser, srcPass, dstUser, dstPass, src, dst);
        try {
            properties.setSameInstanceServerBaseline(true);
            properties.setIncrementalParallelMinRows(0);
            properties.setFullLoadParallelism(2);
            FullLoadPathStats.clear();
            long start = System.nanoTime();
            SyncResult full = engine.runCycle(factory.build(project, "it-lock", null));
            long fullMs = (System.nanoTime() - start) / 1_000_000L;
            assertThat(full.isSuccess()).as("%s", full.getErrors()).isTrue();
            FullLoadPathStats.Decision fullDecision = FullLoadPathStats.snapshot(project.getId())
                    .get(src.toUpperCase());
            assertThat(fullDecision).as("full-load path decision for %s", tag).isNotNull();
            String fullPath = fullDecision.path().name();
            System.out.println("[BENCH product] type=" + tag + " scenario=full_empty rows="
                    + rows + " ms=" + fullMs
                    + " rowsPerSec=" + Math.round(rows * 1000.0 / Math.max(1, fullMs))
                    + " path=" + fullPath);

            properties.setSameInstanceServerBaseline(false);
            long nextId = rows + 1L;
            long nextCursor = rows + 1L;
            for (int par = 0; par < 2; par++) {
                try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
                     PreparedStatement ps = sc.prepareStatement("INSERT INTO "
                             + q(type, srcSchema, src) + " (ID, NAME, UPDATED_SEQ)"
                             + " VALUES (?, ?, ?)")) {
                    for (int i = 0; i < window; i++) {
                        ps.setLong(1, nextId++);
                        ps.setString(2, tag + "-inc-" + i);
                        ps.setLong(3, nextCursor++);
                        ps.addBatch();
                        if ((i + 1) % 1000 == 0) {
                            ps.executeBatch();
                        }
                    }
                    ps.executeBatch();
                }
                properties.setIncrementalParallelMinRows(par);
                properties.setFullLoadParallelism(par == 0 ? 1 : 2);
                IncrementalPathStats.clear();
                start = System.nanoTime();
                SyncResult inc = engine.runCycle(factory.build(project, "it-lock", null));
                long ms = (System.nanoTime() - start) / 1_000_000L;
                assertThat(inc.isSuccess()).as("%s", inc.getErrors()).isTrue();
                String scenario = par == 0 ? "inc_single" : "inc_par2";
                IncrementalPathStats.Decision decision = IncrementalPathStats
                        .snapshot(project.getId()).get(src.toUpperCase());
                assertThat(decision).as("incremental path decision for %s/%s", tag, scenario)
                        .isNotNull();
                String path = decision.path().name();
                assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT COUNT(*) FROM "
                        + q(type, dstSchema, dst))).isEqualTo(
                        String.valueOf(rows + (long) (par + 1) * window));
                System.out.println("[BENCH product] type=" + tag + " scenario=" + scenario
                        + " rows=" + window + " ms=" + ms
                        + " rowsPerSec=" + Math.round(window * 1000.0 / Math.max(1, ms))
                        + " path=" + path);
            }
        } finally {
            FullLoadPathStats.clear();
            IncrementalPathStats.clear();
            properties.setSameInstanceServerBaseline(true);
            properties.setIncrementalParallelMinRows(0);
            try (Connection sc = DriverManager.getConnection(srcUrl, srcUser, srcPass);
                 Connection tc = DriverManager.getConnection(dstUrl, dstUser, dstPass);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, type, srcSchema, src);
                dropQuietly(tst, type, dstSchema, dst);
            }
        }
    }

    private Project savedProject(String name, DatabaseType type, String srcUrl, String dstUrl,
                                 String srcSchema, String dstSchema, String srcUser,
                                 String srcPass, String dstUser, String dstPass,
                                 String srcTable, String dstTable) {
        DatabaseConfig source = savedConfig(name + "-src", type, srcUrl, srcSchema, srcUser,
                srcPass, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig(name + "-dst", type, dstUrl, dstSchema, dstUser,
                dstPass, ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(srcTable));
        config.setTableNameMapping(Map.of(srcTable, dstTable));
        config.setCursorColumns(Map.of(srcTable, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName(name + "-" + System.nanoTime());
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        return projects.save(project);
    }

    private DatabaseConfig savedConfig(String name, DatabaseType type, String url, String schema,
                                       String user, String pass, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name + "-" + System.nanoTime());
        config.setType(type);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(crypto.encrypt(pass));
        return configs.save(config);
    }

    private static void dropQuietly(Statement st, DatabaseType type, String schema,
                                    String table) {
        try {
            st.execute("DROP TABLE " + q(type, schema, table));
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String q(DatabaseType type, String schema, String table) {
        if (type == DatabaseType.SQLSERVER) {
            return "[" + schema + "].[" + table + "]";
        }
        if (type.getFamily() == DatabaseType.DialectFamily.MYSQL) {
            return "`" + table + "`";
        }
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static String scalar(String url, String user, String pass, String sql)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
