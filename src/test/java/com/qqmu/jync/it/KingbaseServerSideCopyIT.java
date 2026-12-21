package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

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
import com.qqmu.jync.service.sync.DataSyncService;
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

@SpringBootTest
@EnabledIfEnvironmentVariable(named = "JYNC_KINGBASE_IT_URL", matches = ".+")
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:kingbasesrvit;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false",
        "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0",
        "sync.chunk-size=100",
        "sync.same-instance-chunk-max-rows=2",
        "sync.full-load-parallelism=2"
})
class KingbaseServerSideCopyIT {

    private static final String TABLE = "KB_SRV_COPY";
    private static final String UUID_TABLE = "KB_UUID_COPY";
    private static final String UUID_STR_TABLE = "KB_UUID_STR_COPY";
    private static final String SOURCE_SCHEMA = "kb_srv_src";
    private static final String TARGET_SCHEMA = "kb_srv_dst";

    @Autowired private ProjectRepository projectRepository;
    @Autowired private DatabaseConfigRepository databaseConfigRepository;
    @Autowired private SyncContextFactory contextFactory;
    @Autowired private SyncEngine syncEngine;
    @Autowired private CryptoUtil cryptoUtil;

    @Test
    void sameInstanceNumericCompositeKeyChunksUseServerSideCopy() throws Exception {
        String url = System.getenv("JYNC_KINGBASE_IT_URL");
        String user = System.getenv("JYNC_KINGBASE_IT_USER");
        String password = System.getenv("JYNC_KINGBASE_IT_PASSWORD");
        String ddl = " (ID BIGINT NOT NULL, SEQ INT NOT NULL, NAME TEXT, AMOUNT NUMERIC(12,3),"
                + " CREATED_AT TIMESTAMP NOT NULL, PAYLOAD BYTEA, PRIMARY KEY (ID, SEQ))";
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
            st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            st.execute("CREATE SCHEMA " + SOURCE_SCHEMA);
            st.execute("CREATE SCHEMA " + TARGET_SCHEMA);
            st.execute("CREATE TABLE " + SOURCE_SCHEMA + "." + TABLE + ddl);
            st.execute("INSERT INTO " + SOURCE_SCHEMA + "." + TABLE + " VALUES"
                    + " (1, 1, 'plain', 1.250, '2026-01-01 00:00:01', 'abc'),"
                    + " (1, 2, 'a,b\"c', 2.000, '2026-01-01 00:00:02', NULL),"
                    + " (2, 1, '', 3.500, '2026-01-01 00:00:03', '\\x0001ff'),"
                    + " (2, 2, 'line1\nline2', 4.750, '2026-01-01 00:00:04', NULL),"
                    + " (3, 1, '中文', 5.000, '2026-01-01 00:00:05', 'x')");
        }
        Project project = savedProject(url, user, password);
        ListAppender<ILoggingEvent> logs = LogCapture.attach(DataSyncService.class);
        try {
            SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("errors: %s", result.getErrors()).isTrue();
            assertThat(count(url, user, password)).isEqualTo(5);
            assertThat(queryString(url, user, password,
                    "SELECT NAME FROM " + TARGET_SCHEMA + "." + TABLE
                            + " WHERE ID = 2 AND SEQ = 2")).isEqualTo("line1\nline2");
            assertThat(queryString(url, user, password,
                    "SELECT NAME FROM " + TARGET_SCHEMA + "." + TABLE
                            + " WHERE ID = 1 AND SEQ = 2")).isEqualTo("a,b\"c");
            assertThat(queryString(url, user, password,
                    "SELECT COUNT(*) FROM " + TARGET_SCHEMA + "." + TABLE
                            + " WHERE PAYLOAD IS NOT NULL")).isEqualTo("3");
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(project.getId()).get(TABLE);
            assertThat(decision).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
            assertThat(decision.reason()).isNull();
        } finally {
            LogCapture.detach(DataSyncService.class, logs);
            dropSchemas(url, user, password);
        }
        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .anyMatch(message -> message.contains("same-instance server-side INSERT ... SELECT"));
    }

    @Test
    void nonEmptyTargetStagesAndMergesThroughServerSideCopy() throws Exception {
        String url = System.getenv("JYNC_KINGBASE_IT_URL");
        String user = System.getenv("JYNC_KINGBASE_IT_USER");
        String password = System.getenv("JYNC_KINGBASE_IT_PASSWORD");
        String ddl = " (ID BIGINT NOT NULL, SEQ INT NOT NULL, NAME TEXT, AMOUNT NUMERIC(12,3),"
                + " CREATED_AT TIMESTAMP NOT NULL, PAYLOAD BYTEA, PRIMARY KEY (ID, SEQ))";
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
            st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            st.execute("CREATE SCHEMA " + SOURCE_SCHEMA);
            st.execute("CREATE SCHEMA " + TARGET_SCHEMA);
            st.execute("CREATE TABLE " + SOURCE_SCHEMA + "." + TABLE + ddl);
            st.execute("CREATE TABLE " + TARGET_SCHEMA + "." + TABLE + ddl);
            st.execute("INSERT INTO " + SOURCE_SCHEMA + "." + TABLE + " VALUES"
                    + " (1, 1, 'new-name', 2.000, '2026-01-01 00:00:01', NULL),"
                    + " (2, 1, 'inserted', 3.000, '2026-01-01 00:00:02', NULL)");
            st.execute("INSERT INTO " + TARGET_SCHEMA + "." + TABLE + " VALUES"
                    + " (1, 1, 'old-name', 0.000, '2025-01-01 00:00:00', NULL),"
                    + " (99, 1, 'keep-me', 9.000, '2025-01-01 00:00:00', NULL)");
        }
        Project project = savedProject(url, user, password);
        try {
            SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("errors: %s", result.getErrors()).isTrue();
            assertThat(count(url, user, password)).isEqualTo(3);
            assertThat(queryString(url, user, password,
                    "SELECT NAME FROM " + TARGET_SCHEMA + "." + TABLE
                            + " WHERE ID = 1 AND SEQ = 1")).isEqualTo("new-name");
            assertThat(queryString(url, user, password,
                    "SELECT NAME FROM " + TARGET_SCHEMA + "." + TABLE
                            + " WHERE ID = 99 AND SEQ = 1")).isEqualTo("keep-me");
            assertThat(queryString(url, user, password,
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '"
                            + TARGET_SCHEMA + "' AND table_name LIKE 'jy_stg_%'"))
                    .isEqualTo("0");
        } finally {
            dropSchemas(url, user, password);
        }
    }

    @Test
    void nativeRandomUuidPrimaryKeyUsesServerSideCopyAcrossPagesAndStagingMerge()
            throws Exception {
        String url = System.getenv("JYNC_KINGBASE_IT_URL");
        String user = System.getenv("JYNC_KINGBASE_IT_USER");
        String password = System.getenv("JYNC_KINGBASE_IT_PASSWORD");
        String ddl = " (ID UUID NOT NULL, NAME TEXT, CREATED_AT TIMESTAMP NOT NULL,"
                + " PRIMARY KEY (ID))";
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(UUID.randomUUID().toString());
        }
        String keepId = UUID.randomUUID().toString();
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
            st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            st.execute("CREATE SCHEMA " + SOURCE_SCHEMA);
            st.execute("CREATE SCHEMA " + TARGET_SCHEMA);
            st.execute("CREATE TABLE " + SOURCE_SCHEMA + "." + UUID_TABLE + ddl);
            st.execute("CREATE TABLE " + TARGET_SCHEMA + "." + UUID_TABLE + ddl);
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + SOURCE_SCHEMA
                    + "." + UUID_TABLE + " (ID, NAME, CREATED_AT)"
                    + " VALUES (CAST(? AS uuid), ?, ?)")) {
                for (int i = 0; i < ids.size(); i++) {
                    ps.setString(1, ids.get(i));
                    ps.setString(2, "uuid-" + i);
                    ps.setTimestamp(3, Timestamp.valueOf("2026-01-01 00:00:0" + (i + 1)));
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + TARGET_SCHEMA
                    + "." + UUID_TABLE + " (ID, NAME, CREATED_AT)"
                    + " VALUES (CAST(? AS uuid), ?, ?)")) {
                ps.setString(1, keepId);
                ps.setString(2, "keep-me");
                ps.setTimestamp(3, Timestamp.valueOf("2025-01-01 00:00:00"));
                ps.executeUpdate();
            }
        }
        Project project = savedProject(url, user, password, UUID_TABLE, "kingbase-uuid-it");
        try {
            SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("errors: %s", result.getErrors()).isTrue();
            assertThat(count(url, user, password, UUID_TABLE)).isEqualTo(6);
            for (int i = 0; i < ids.size(); i++) {
                assertThat(queryString(url, user, password,
                        "SELECT NAME FROM " + TARGET_SCHEMA + "." + UUID_TABLE
                                + " WHERE ID = CAST('" + ids.get(i) + "' AS uuid)"))
                        .isEqualTo("uuid-" + i);
            }
            assertThat(queryString(url, user, password,
                    "SELECT NAME FROM " + TARGET_SCHEMA + "." + UUID_TABLE
                            + " WHERE ID = CAST('" + keepId + "' AS uuid)"))
                    .isEqualTo("keep-me");
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(project.getId()).get(UUID_TABLE);
            assertThat(decision).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
            assertThat(decision.reason()).isNull();
        } finally {
            dropSchemas(url, user, password);
        }
    }

    @Test
    void stringUuidPrimaryKeyUsesServerSideCopyWhenCollationsMatch() throws Exception {
        String url = System.getenv("JYNC_KINGBASE_IT_URL");
        String user = System.getenv("JYNC_KINGBASE_IT_USER");
        String password = System.getenv("JYNC_KINGBASE_IT_PASSWORD");
        String ddl = " (ID VARCHAR(36) NOT NULL, NAME TEXT, CREATED_AT TIMESTAMP NOT NULL,"
                + " PRIMARY KEY (ID))";
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(UUID.randomUUID().toString());
        }
        String keepId = UUID.randomUUID().toString();
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
            st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
            st.execute("CREATE SCHEMA " + SOURCE_SCHEMA);
            st.execute("CREATE SCHEMA " + TARGET_SCHEMA);
            st.execute("CREATE TABLE " + SOURCE_SCHEMA + "." + UUID_STR_TABLE + ddl);
            st.execute("CREATE TABLE " + TARGET_SCHEMA + "." + UUID_STR_TABLE + ddl);
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + SOURCE_SCHEMA
                    + "." + UUID_STR_TABLE + " (ID, NAME, CREATED_AT) VALUES (?, ?, ?)")) {
                for (int i = 0; i < ids.size(); i++) {
                    ps.setString(1, ids.get(i));
                    ps.setString(2, "str-uuid-" + i);
                    ps.setTimestamp(3, Timestamp.valueOf("2026-01-01 00:00:0" + (i + 1)));
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + TARGET_SCHEMA
                    + "." + UUID_STR_TABLE + " (ID, NAME, CREATED_AT) VALUES (?, ?, ?)")) {
                ps.setString(1, keepId);
                ps.setString(2, "keep-me");
                ps.setTimestamp(3, Timestamp.valueOf("2025-01-01 00:00:00"));
                ps.executeUpdate();
            }
        }
        Project project = savedProject(url, user, password, UUID_STR_TABLE,
                "kingbase-uuid-str-it");
        try {
            SyncResult result = syncEngine.runCycle(contextFactory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("errors: %s", result.getErrors()).isTrue();
            assertThat(count(url, user, password, UUID_STR_TABLE)).isEqualTo(6);
            for (int i = 0; i < ids.size(); i++) {
                assertThat(queryString(url, user, password,
                        "SELECT NAME FROM " + TARGET_SCHEMA + "." + UUID_STR_TABLE
                                + " WHERE ID = '" + ids.get(i) + "'"))
                        .isEqualTo("str-uuid-" + i);
            }
            assertThat(queryString(url, user, password,
                    "SELECT NAME FROM " + TARGET_SCHEMA + "." + UUID_STR_TABLE
                            + " WHERE ID = '" + keepId + "'")).isEqualTo("keep-me");
            FullLoadPathStats.Decision decision = FullLoadPathStats
                    .snapshot(project.getId()).get(UUID_STR_TABLE);
            assertThat(decision).isNotNull();
            assertThat(decision.path()).isEqualTo(FullLoadPathStats.Path.SAME_INSTANCE_SERVER);
            assertThat(decision.reason()).isNull();
        } finally {
            dropSchemas(url, user, password);
        }
    }

    private Project savedProject(String url, String user, String password) {
        return savedProject(url, user, password, TABLE, "kingbase-server-side-it");
    }

    private Project savedProject(String url, String user, String password, String table,
                                 String name) {
        DatabaseConfig source = savedConfig("kb-srv-src", url, SOURCE_SCHEMA, user, password,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("kb-srv-dst", url, TARGET_SCHEMA, user, password,
                ConnectionRole.TARGET);
        SyncConfig config = new SyncConfig();
        config.setCursorColumns(Map.of(table, "CREATED_AT"));
        Project project = new Project();
        project.setName(name);
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(false);
        return projectRepository.save(project);
    }

    private DatabaseConfig savedConfig(String name, String url, String schema, String user,
            String password, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.KINGBASE);
        config.setRole(role);
        config.setCustomUrl(url);
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(cryptoUtil.encrypt(password));
        return databaseConfigRepository.save(config);
    }

    private long count(String url, String user, String password) throws Exception {
        return count(url, user, password, TABLE);
    }

    private long count(String url, String user, String password, String table) throws Exception {
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + TARGET_SCHEMA + "."
                     + table)) {
            return rs.next() ? rs.getLong(1) : -1L;
        }
    }

    private String queryString(String url, String user, String password, String sql)
            throws Exception {
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private void dropSchemas(String url, String user, String password) throws Exception {
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA IF EXISTS " + SOURCE_SCHEMA + " CASCADE");
            st.execute("DROP SCHEMA IF EXISTS " + TARGET_SCHEMA + " CASCADE");
        }
    }
}
