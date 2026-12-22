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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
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
import com.qqmu.jync.service.cdc.LogCapture;
import com.qqmu.jync.service.connection.DriverLoader;
import com.qqmu.jync.service.sync.DataSyncService;
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Same-instance incremental server-side DML acceptance harness. Point it at any supported
 * database with JYNC_INC_SAME_URL, JYNC_INC_SAME_TYPE (default POSTGRESQL), USER/PASSWORD/SCHEMA.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:incsameit;MODE=MySQL;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-bulk-min-rows=0",
        "sync.incremental-pg-copy-min-rows=0", "sync.incremental-parallel-min-rows=0"
})
class IncrementalSameInstanceDmlIT {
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
    @EnabledIfEnvironmentVariable(named = "JYNC_INC_SAME_URL", matches = ".+")
    void sameInstanceIncrementalUsesServerSideDml() throws Exception {
        String url = System.getenv("JYNC_INC_SAME_URL");
        DatabaseType type = DatabaseType.valueOf(env("JYNC_INC_SAME_TYPE", "POSTGRESQL")
                .toUpperCase(java.util.Locale.ROOT));
        String user = env("JYNC_INC_SAME_USER", "jync_app");
        String pass = env("JYNC_INC_SAME_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_INC_SAME_PASSWORD is required");
        String jar = env("JYNC_INC_SAME_JAR", "");
        String schema = env("JYNC_INC_SAME_SCHEMA", type == DatabaseType.ORACLE ? "JYNC_APP"
                : type == DatabaseType.SQLSERVER ? "dbo" : type == DatabaseType.DM ? "SYSDBA"
                : "public");
        boolean upper = type == DatabaseType.ORACLE || type == DatabaseType.DM
                || type == DatabaseType.YASHANDB;
        String src = upper ? "JYNC_IS_SRC" : "jync_is_src";
        String dst = upper ? "JYNC_IS_DST" : "jync_is_dst";
        String ddl = switch (type) {
            case MYSQL -> " (ID BIGINT PRIMARY KEY, NAME VARCHAR(50), UPDATED_SEQ BIGINT NOT NULL)";
            case SQLSERVER -> " (ID BIGINT PRIMARY KEY, NAME NVARCHAR(50), UPDATED_SEQ BIGINT NOT NULL)";
            case POSTGRESQL, KINGBASE, HIGHGO, OPENGAUSS, VASTBASE, GAUSSDB,
                    RASESQL, SEABOXSQL ->
                    " (ID BIGINT PRIMARY KEY, NAME TEXT, UPDATED_SEQ BIGINT NOT NULL)";
            default -> " (ID NUMBER(19) PRIMARY KEY, NAME VARCHAR2(50), UPDATED_SEQ NUMBER(19) NOT NULL)";
        };
        try (Connection c = open(url, type, user, pass, jar);
             Statement st = c.createStatement()) {
            dropQuietly(st, type, schema, src);
            dropQuietly(st, type, schema, dst);
            st.execute("CREATE TABLE " + q(type, schema, src) + ddl);
            st.execute("CREATE TABLE " + q(type, schema, dst) + ddl);
            st.execute("CREATE INDEX jync_is_src_ix ON " + q(type, schema, src)
                    + " (UPDATED_SEQ)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO "
                    + q(type, schema, src) + " VALUES (?,?,?)")) {
                for (int i = 1; i <= 2; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        DatabaseConfig source = savedConfig("is-src", type, url, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = savedConfig("is-dst", type, url, schema, user, pass,
                ConnectionRole.TARGET, jar);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("inc-same-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            SyncResult first = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            try (Connection c = open(url, type, user, pass, jar);
                 PreparedStatement ps = c.prepareStatement("INSERT INTO "
                         + q(type, schema, src) + " VALUES (?,?,?)")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "new" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult second = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(url, type, user, pass, jar, "SELECT COUNT(*) FROM "
                    + q(type, schema, dst))).isEqualTo("7");
            assertThat(scalar(url, type, user, pass, jar, "SELECT NAME FROM "
                    + q(type, schema, dst) + " WHERE ID = 5")).isEqualTo("new5");
            try (Connection c = open(url, type, user, pass, jar);
                 PreparedStatement ps = c.prepareStatement("UPDATE "
                         + q(type, schema, src) + " SET NAME = ?, UPDATED_SEQ = ? WHERE ID = ?")) {
                for (int i = 3; i <= 7; i++) {
                    ps.setString(1, "rev" + i);
                    ps.setLong(2, i + 5);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            SyncResult third = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(third.isSuccess()).as("%s", third.getErrors()).isTrue();
            assertThat(third.totalRows()).isEqualTo(5);
            assertThat(scalar(url, type, user, pass, jar, "SELECT NAME FROM "
                    + q(type, schema, dst) + " WHERE ID = 5")).isEqualTo("rev5");
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("Incremental window of " + src
                            + " uses same-instance server-side DML directly"));
            assertThat(IncrementalPathStats.snapshot(project.getId()).get(src.toUpperCase())
                    .path()).isEqualTo(IncrementalPathStats.Path.SAME_INSTANCE_SERVER);
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection c = open(url, type, user, pass, jar);
                 Statement st = c.createStatement()) {
                dropQuietly(st, type, schema, src);
                dropQuietly(st, type, schema, dst);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_INC_SAME_URL", matches = ".+")
    void sameInstanceNonEmptyTargetFullLoadUsesDirectUpsert() throws Exception {
        String url = System.getenv("JYNC_INC_SAME_URL");
        DatabaseType type = DatabaseType.valueOf(env("JYNC_INC_SAME_TYPE", "POSTGRESQL")
                .toUpperCase(java.util.Locale.ROOT));
        String user = env("JYNC_INC_SAME_USER", "jync_app");
        String pass = env("JYNC_INC_SAME_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_INC_SAME_PASSWORD is required");
        String jar = env("JYNC_INC_SAME_JAR", "");
        String schema = env("JYNC_INC_SAME_SCHEMA", type == DatabaseType.ORACLE ? "JYNC_APP"
                : type == DatabaseType.SQLSERVER ? "dbo" : type == DatabaseType.DM ? "SYSDBA"
                : "public");
        boolean upper = type == DatabaseType.ORACLE || type == DatabaseType.DM
                || type == DatabaseType.YASHANDB;
        String src = upper ? "JYNC_NS_SRC" : "jync_ns_src";
        String dst = upper ? "JYNC_NS_DST" : "jync_ns_dst";
        String ddl = switch (type) {
            case MYSQL -> " (ID BIGINT PRIMARY KEY, NAME VARCHAR(50), UPDATED_SEQ BIGINT NOT NULL)";
            case SQLSERVER -> " (ID BIGINT PRIMARY KEY, NAME NVARCHAR(50), UPDATED_SEQ BIGINT NOT NULL)";
            case POSTGRESQL, KINGBASE, HIGHGO, OPENGAUSS, VASTBASE, GAUSSDB,
                    RASESQL, SEABOXSQL ->
                    " (ID BIGINT PRIMARY KEY, NAME TEXT, UPDATED_SEQ BIGINT NOT NULL)";
            default -> " (ID NUMBER(19) PRIMARY KEY, NAME VARCHAR2(50), UPDATED_SEQ NUMBER(19) NOT NULL)";
        };
        try (Connection c = open(url, type, user, pass, jar);
             Statement st = c.createStatement()) {
            dropQuietly(st, type, schema, src);
            dropQuietly(st, type, schema, dst);
            st.execute("CREATE TABLE " + q(type, schema, src) + ddl);
            st.execute("CREATE TABLE " + q(type, schema, dst) + ddl);
            st.execute("CREATE INDEX jync_ns_src_ix ON " + q(type, schema, src)
                    + " (UPDATED_SEQ)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO "
                    + q(type, schema, src) + " VALUES (?,?,?)")) {
                for (int i = 1; i <= 5; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "old" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO "
                    + q(type, schema, dst) + " VALUES (?,?,?)")) {
                ps.setLong(1, 3);
                ps.setString(2, "stale3");
                ps.setLong(3, 3);
                ps.addBatch();
                ps.setLong(1, 99);
                ps.setString(2, "keep");
                ps.setLong(3, 99);
                ps.addBatch();
                ps.executeBatch();
            }
        }
        DatabaseConfig source = savedConfig("ns-src", type, url, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = savedConfig("ns-dst", type, url, schema, user, pass,
                ConnectionRole.TARGET, jar);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("inc-same-nonempty-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            SyncResult first = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            assertThat(scalar(url, type, user, pass, jar, "SELECT COUNT(*) FROM "
                    + q(type, schema, dst))).isEqualTo("6");
            assertThat(scalar(url, type, user, pass, jar, "SELECT NAME FROM "
                    + q(type, schema, dst) + " WHERE ID = 3")).isEqualTo("old3");
            assertThat(LogCapture.messagesAt(Level.INFO, logs))
                    .anyMatch(m -> m.contains("uses same-instance server-side INSERT ... SELECT"));
            assertThat(FullLoadPathStats.snapshot(project.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);

            try (Connection c = open(url, type, user, pass, jar);
                 PreparedStatement ps = c.prepareStatement("UPDATE " + q(type, schema, src)
                         + " SET NAME = ?, UPDATED_SEQ = ? WHERE ID = ?")) {
                ps.setString(1, "rev4");
                ps.setLong(2, 10);
                ps.setLong(3, 4);
                ps.executeUpdate();
            }
            SyncResult second = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            assertThat(scalar(url, type, user, pass, jar, "SELECT NAME FROM "
                    + q(type, schema, dst) + " WHERE ID = 4")).isEqualTo("rev4");
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            try (Connection c = open(url, type, user, pass, jar);
                 Statement st = c.createStatement()) {
                dropQuietly(st, type, schema, src);
                dropQuietly(st, type, schema, dst);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "JYNC_INC_SAME_URL", matches = ".+")
    void sameInstanceKeyOnlyNonEmptyTargetFallsBackFromDirectUpsert() throws Exception {
        String url = System.getenv("JYNC_INC_SAME_URL");
        DatabaseType type = DatabaseType.valueOf(env("JYNC_INC_SAME_TYPE", "POSTGRESQL")
                .toUpperCase(java.util.Locale.ROOT));
        String user = env("JYNC_INC_SAME_USER", "jync_app");
        String pass = env("JYNC_INC_SAME_PASSWORD", "");
        assumeTrue(pass != null && !pass.isBlank(), "JYNC_INC_SAME_PASSWORD is required");
        String jar = env("JYNC_INC_SAME_JAR", "");
        String schema = env("JYNC_INC_SAME_SCHEMA", type == DatabaseType.ORACLE ? "JYNC_APP"
                : type == DatabaseType.SQLSERVER ? "dbo" : type == DatabaseType.DM ? "SYSDBA"
                : "public");
        boolean upper = type == DatabaseType.ORACLE || type == DatabaseType.DM
                || type == DatabaseType.YASHANDB;
        String src = upper ? "JYNC_KO_SRC" : "jync_ko_src";
        String dst = upper ? "JYNC_KO_DST" : "jync_ko_dst";
        String ddl = type.getFamily() == DatabaseType.DialectFamily.ORACLE
                ? " (ID NUMBER(19) PRIMARY KEY, UPDATED_SEQ NUMBER(19) NOT NULL)"
                : " (ID BIGINT PRIMARY KEY, UPDATED_SEQ BIGINT NOT NULL)";
        try (Connection c = open(url, type, user, pass, jar);
             Statement st = c.createStatement()) {
            dropQuietly(st, type, schema, src);
            dropQuietly(st, type, schema, dst);
            st.execute("CREATE TABLE " + q(type, schema, src) + ddl);
            st.execute("CREATE TABLE " + q(type, schema, dst) + ddl);
            st.execute("CREATE INDEX jync_ko_src_ix ON " + q(type, schema, src)
                    + " (UPDATED_SEQ)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO "
                    + q(type, schema, src) + " VALUES (?,?)")) {
                for (int i = 1; i <= 5; i++) {
                    ps.setLong(1, i);
                    ps.setLong(2, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO "
                    + q(type, schema, dst) + " VALUES (?,?)")) {
                ps.setLong(1, 3);
                ps.setLong(2, 3);
                ps.addBatch();
                ps.setLong(1, 99);
                ps.setLong(2, 99);
                ps.addBatch();
                ps.executeBatch();
            }
        }
        DatabaseConfig source = savedConfig("ko-src", type, url, schema, user, pass,
                ConnectionRole.SOURCE, jar);
        DatabaseConfig target = savedConfig("ko-dst", type, url, schema, user, pass,
                ConnectionRole.TARGET, jar);
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "UPDATED_SEQ"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("inc-same-keyonly-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            assertThat(scalar(url, type, user, pass, jar, "SELECT COUNT(*) FROM "
                    + q(type, schema, dst))).isEqualTo("6");
            assertThat(FullLoadPathStats.snapshot(project.getId()).get(src.toUpperCase()).path())
                    .isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
        } finally {
            try (Connection c = open(url, type, user, pass, jar);
                 Statement st = c.createStatement()) {
                dropQuietly(st, type, schema, src);
                dropQuietly(st, type, schema, dst);
            }
        }
    }

    private DatabaseConfig savedConfig(String name, DatabaseType type, String url, String schema,
                                       String user, String pass, ConnectionRole role,
                                       String jar) {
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

    private String scalar(String url, DatabaseType type, String user, String pass, String jar,
                          String sql) throws Exception {
        try (Connection c = open(url, type, user, pass, jar);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static void dropQuietly(Statement st, DatabaseType type, String schema,
                                    String table) {
        try {
            st.execute("DROP TABLE " + q(type, schema, table));
        } catch (Exception ignored) {
            // best-effort cleanup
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

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
