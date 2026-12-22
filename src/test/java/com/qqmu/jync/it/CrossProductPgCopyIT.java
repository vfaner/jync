package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Locale;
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
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DriverLoader;
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/** Env-gated cross-product PostgreSQL-family COPY acceptance test. */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:crosspgcopyit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0", "sync.same-instance-server-baseline=false"
})
class CrossProductPgCopyIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private CryptoUtil crypto;
    @Autowired private DriverLoader driverLoader;

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_CROSS_SRC_URL", matches = ".+")
    @EnabledIfEnvironmentVariable(named = "JYNC_CROSS_DST_URL", matches = ".+")
    void crossProductFullLoadAndIncrementalCopy() throws Exception {
        String srcUrl = System.getenv("JYNC_CROSS_SRC_URL");
        String dstUrl = System.getenv("JYNC_CROSS_DST_URL");
        DatabaseType srcType = DatabaseType.valueOf(env("JYNC_CROSS_SRC_TYPE", "POSTGRESQL")
                .toUpperCase(Locale.ROOT));
        DatabaseType dstType = DatabaseType.valueOf(env("JYNC_CROSS_DST_TYPE", "POSTGRESQL")
                .toUpperCase(Locale.ROOT));
        String srcUser = env("JYNC_CROSS_SRC_USER", "jync_app");
        String srcPass = env("JYNC_CROSS_SRC_PASSWORD", "");
        String dstUser = env("JYNC_CROSS_DST_USER", "jync_app");
        String dstPass = env("JYNC_CROSS_DST_PASSWORD", "");
        assumeTrue(!srcPass.isBlank() && !dstPass.isBlank(),
                "cross-product credentials are required");
        String srcSchema = env("JYNC_CROSS_SRC_SCHEMA", "public");
        String dstSchema = env("JYNC_CROSS_DST_SCHEMA", "public");
        String src = "cross_pg_src", dst = "cross_pg_dst";
        String srcJar = env("JYNC_CROSS_SRC_JAR", "");
        String dstJar = env("JYNC_CROSS_DST_JAR", "");
        String ddl = " (id BIGINT PRIMARY KEY, name TEXT, updated_seq BIGINT NOT NULL)";
        try (Connection sc = open(srcUrl, srcType, srcUser, srcPass, srcJar);
             Connection tc = open(dstUrl, dstType, dstUser, dstPass, dstJar);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, srcSchema, src);
            dropQuietly(tst, dstSchema, dst);
            sst.execute("CREATE TABLE " + q(srcSchema, src) + ddl);
            tst.execute("CREATE TABLE " + q(dstSchema, dst) + ddl);
            sst.execute("CREATE INDEX cross_pg_upd ON " + q(srcSchema, src) + " (updated_seq)");
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO " + q(srcSchema, src)
                    + " VALUES (?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = tc.prepareStatement("INSERT INTO " + q(dstSchema, dst)
                    + " VALUES (?,?,?)")) {
                ps.setLong(1, 99);
                ps.setString(2, "keep");
                ps.setLong(3, 99);
                ps.executeUpdate();
            }
        }
        Project p = savedProject(srcType, dstType, srcUrl, dstUrl, srcSchema, dstSchema,
                srcUser, srcPass, dstUser, dstPass, src, dst);
        try {
            SyncResult first = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT COUNT(*) FROM "
                    + q(dstSchema, dst))).isEqualTo("3");
            assertThat(FullLoadPathStats.snapshot(p.getId()).get(src.toUpperCase(Locale.ROOT))
                    .path()).isEqualTo(FullLoadPathStats.Path.COPY_PASSTHROUGH);

            try (Connection sc = open(srcUrl, srcType, srcUser, srcPass, srcJar);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO " + q(srcSchema, src)
                         + " VALUES (?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "new" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT COUNT(*) FROM "
                    + q(dstSchema, dst))).isEqualTo("8");
            assertThat(scalar(dstUrl, dstUser, dstPass, "SELECT name FROM "
                    + q(dstSchema, dst) + " WHERE id = 5")).isEqualTo("new5");
            assertThat(IncrementalPathStats.snapshot(p.getId())
                    .get(src.toUpperCase(Locale.ROOT)).path())
                    .isEqualTo(IncrementalPathStats.Path.COPY_PASSTHROUGH);
        } finally {
            try (Connection sc = open(srcUrl, srcType, srcUser, srcPass, srcJar);
                 Connection tc = open(dstUrl, dstType, dstUser, dstPass, dstJar);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, srcSchema, src);
                dropQuietly(tst, dstSchema, dst);
            }
        }
    }

    private Connection open(String url, DatabaseType type, String user, String pass,
                            String jar) throws Exception {
        if (jar != null && !jar.isBlank()) {
            ClassLoader loader = driverLoader.ensureDriverLoaded(type.getDriverClassName(), jar);
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            thread.setContextClassLoader(loader);
            try {
                return DriverManager.getConnection(url, user, pass);
            } finally {
                thread.setContextClassLoader(previous);
            }
        }
        return DriverManager.getConnection(url, user, pass);
    }

    private Project savedProject(DatabaseType srcType, DatabaseType dstType, String srcUrl,
                                 String dstUrl, String srcSchema, String dstSchema,
                                 String srcUser, String srcPass, String dstUser, String dstPass,
                                 String srcTable, String dstTable) {
        DatabaseConfig source = savedConfig("cross-src", srcType, srcUrl, srcSchema, srcUser,
                srcPass, ConnectionRole.SOURCE, env("JYNC_CROSS_SRC_JAR", ""));
        DatabaseConfig target = savedConfig("cross-dst", dstType, dstUrl, dstSchema, dstUser,
                dstPass, ConnectionRole.TARGET, env("JYNC_CROSS_DST_JAR", ""));
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(srcTable));
        config.setTableNameMapping(Map.of(srcTable, dstTable));
        config.setCursorColumns(Map.of(srcTable, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("cross-pg-copy-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        return projects.save(project);
    }

    private DatabaseConfig savedConfig(String name, DatabaseType type, String url,
                                       String schema, String user, String pass,
                                       ConnectionRole role, String jar) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(type);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(crypto.encrypt(pass));
        if (jar != null && !jar.isBlank()) {
            config.setCustomJarPath(jar);
        }
        return configs.save(config);
    }

    private static String scalar(String url, String user, String pass, String sql)
            throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static String q(String schema, String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static void dropQuietly(Statement st, String schema, String table) {
        try {
            st.execute("DROP TABLE " + q(schema, table));
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
