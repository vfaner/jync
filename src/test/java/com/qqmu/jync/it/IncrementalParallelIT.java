package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import java.util.UUID;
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
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/** Env-gated opt-in parallel incremental window test (MySQL-family source/target). */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:incparallelit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-bulk-min-rows=0",
        "sync.incremental-pg-copy-min-rows=0", "sync.incremental-parallel-min-rows=1",
        "sync.full-load-parallelism=2",
        "sync.same-instance-server-baseline=false"
})
class IncrementalParallelIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private CryptoUtil crypto;

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL_INC_SRC_URL", matches = ".+")
    void mysqlParallelIncrementalWindow() throws Exception {
        String srcUrl = System.getenv("JYNC_MYSQL_INC_SRC_URL");
        String dstUrl = env("JYNC_MYSQL_INC_DST_URL", srcUrl);
        String user = env("JYNC_MYSQL_INC_USER", "root");
        String pass = env("JYNC_MYSQL_INC_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_MYSQL_INC_PASSWORD is required");
        String src = "jync_par_src", dst = "jync_par_dst";
        try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
             Connection tc = DriverManager.getConnection(dstUrl, user, pass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, src);
            dropQuietly(tst, dst);
            sst.execute("CREATE TABLE `" + src + "` (id BIGINT PRIMARY KEY,"
                    + " name VARCHAR(50), updated_seq BIGINT NOT NULL)");
            tst.execute("CREATE TABLE `" + dst + "` (id BIGINT PRIMARY KEY,"
                    + " name VARCHAR(50), updated_seq BIGINT NOT NULL)");
            sst.execute("CREATE INDEX jync_par_upd ON `" + src + "` (updated_seq)");
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO `" + src
                    + "` VALUES (?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        Project p = savedProject(srcUrl, dstUrl, user, pass, src, dst);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO `" + src
                         + "` VALUES (?,?,?)")) {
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
            assertThat(scalar(dstUrl, user, pass, "SELECT COUNT(*) FROM `" + dst + "`"))
                    .isEqualTo("7");
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM `" + dst
                    + "` WHERE id = 5")).isEqualTo("new5");
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.PARALLEL_BATCH);
        } finally {
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, src);
                dropQuietly(tst, dst);
            }
        }
    }


    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL_INC_SRC_URL", matches = ".+")
    void mysqlParallelIncrementalTextUuidPrimaryKey() throws Exception {
        String srcUrl = System.getenv("JYNC_MYSQL_INC_SRC_URL");
        String dstUrl = env("JYNC_MYSQL_INC_DST_URL", srcUrl);
        String user = env("JYNC_MYSQL_INC_USER", "root");
        String pass = env("JYNC_MYSQL_INC_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_MYSQL_INC_PASSWORD is required");
        String src = "jync_par_uuid_src", dst = "jync_par_uuid_dst";
        String[] ids = new String[7];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = UUID.randomUUID().toString();
        }
        try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
             Connection tc = DriverManager.getConnection(dstUrl, user, pass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, src);
            dropQuietly(tst, dst);
            sst.execute("CREATE TABLE `" + src + "` (id VARCHAR(36) PRIMARY KEY,"
                    + " name VARCHAR(50), updated_seq BIGINT NOT NULL)");
            tst.execute("CREATE TABLE `" + dst + "` (id VARCHAR(36) PRIMARY KEY,"
                    + " name VARCHAR(50), updated_seq BIGINT NOT NULL)");
            sst.execute("CREATE INDEX jync_par_uuid_upd ON `" + src + "` (updated_seq)");
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO `" + src
                    + "` VALUES (?,?,?)")) {
                for (int i = 0; i < 2; i++) {
                    ps.setString(1, ids[i]);
                    ps.setString(2, "old" + i);
                    ps.setLong(3, i + 1);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        Project p = savedProject(srcUrl, dstUrl, user, pass, src, dst);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO `" + src
                         + "` VALUES (?,?,?)")) {
                for (int i = 2; i < 7; i++) {
                    ps.setString(1, ids[i]);
                    ps.setString(2, "new" + i);
                    ps.setLong(3, i + 1);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(dstUrl, user, pass, "SELECT COUNT(*) FROM `" + dst + "`"))
                    .isEqualTo("7");
            assertThat(scalar(dstUrl, user, pass, "SELECT name FROM `" + dst
                    + "` WHERE id = '" + ids[5] + "'")).isEqualTo("new5");
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.PARALLEL_BATCH);
        } finally {
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, src);
                dropQuietly(tst, dst);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_MYSQL_INC_SRC_URL", matches = ".+")
    void mysqlParallelIncrementalCompositePrimaryKey() throws Exception {
        String srcUrl = System.getenv("JYNC_MYSQL_INC_SRC_URL");
        String dstUrl = env("JYNC_MYSQL_INC_DST_URL", srcUrl);
        String user = env("JYNC_MYSQL_INC_USER", "root");
        String pass = env("JYNC_MYSQL_INC_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_MYSQL_INC_PASSWORD is required");
        String src = "jync_par_cpk_src", dst = "jync_par_cpk_dst";
        try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
             Connection tc = DriverManager.getConnection(dstUrl, user, pass);
             Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
            dropQuietly(sst, src);
            dropQuietly(tst, dst);
            String ddl = " (a BIGINT NOT NULL, b VARCHAR(20) NOT NULL, payload VARCHAR(50),"
                    + " updated_seq BIGINT NOT NULL, PRIMARY KEY (a, b))";
            sst.execute("CREATE TABLE `" + src + "`" + ddl);
            tst.execute("CREATE TABLE `" + dst + "`" + ddl);
            sst.execute("CREATE INDEX jync_par_cpk_upd ON `" + src + "` (updated_seq)");
            try (PreparedStatement ps = sc.prepareStatement("INSERT INTO `" + src
                    + "` VALUES (?,?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "k" + i);
                    ps.setString(3, "old" + i);
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        Project p = savedProject(srcUrl, dstUrl, user, pass, src, dst);
        try {
            assertThat(engine.runCycle(factory.build(p, "it-lock", null)).isSuccess()).isTrue();
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 PreparedStatement ps = sc.prepareStatement("INSERT INTO `" + src
                         + "` VALUES (?,?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i / 2);
                    ps.setString(2, "k" + i);
                    ps.setString(3, "new" + i);
                    ps.setLong(4, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult second = engine.runCycle(factory.build(p, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(dstUrl, user, pass, "SELECT COUNT(*) FROM `" + dst + "`"))
                    .isEqualTo("7");
            assertThat(scalar(dstUrl, user, pass, "SELECT payload FROM `" + dst
                    + "` WHERE a = 2 AND b = 'k5'")).isEqualTo("new5");
            assertThat(IncrementalPathStats.snapshot(p.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(IncrementalPathStats.Path.PARALLEL_BATCH);
        } finally {
            try (Connection sc = DriverManager.getConnection(srcUrl, user, pass);
                 Connection tc = DriverManager.getConnection(dstUrl, user, pass);
                 Statement sst = sc.createStatement(); Statement tst = tc.createStatement()) {
                dropQuietly(sst, src);
                dropQuietly(tst, dst);
            }
        }
    }

    private Project savedProject(String srcUrl, String dstUrl, String user, String pass,
                                 String src, String dst) {
        DatabaseConfig source = savedConfig("par-src", srcUrl, user, pass, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("par-dst", dstUrl, user, pass, ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("parallel-inc-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        return projects.save(project);
    }

    private DatabaseConfig savedConfig(String name, String url, String user, String pass,
                                       ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.MYSQL);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName("test");
        config.setUsername(user);
        config.setPassword(crypto.encrypt(pass));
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

    private static void dropQuietly(Statement st, String table) {
        try {
            st.execute("DROP TABLE IF EXISTS `" + table + "`");
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
