package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import com.github.dockerjava.api.command.CreateContainerCmd;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.TableContentAudit;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.ContentAuditRunner;

/**
 * Real MySQL 8.0 binlog source -> MySQL 5.7 JDBC target regression:
 * TRUNCATE replay, group commit (including an untracked empty transaction mark),
 * a 20k-row single transaction, old utf8mb4_0900 -> 5.7 charset/collation fallback,
 * content audit, and a killed idle scoped target connection.
 */
class Mysql8ToMysql57CdcIT extends CdcMySqlContainerHarnessIT {

    private static final String MYSQL57_IMAGE = "docker.1ms.run/library/mysql:5.7";
    private static final MySQLContainer<?> MYSQL57 = new MySQLContainer<>(
            DockerImageName.parse(MYSQL57_IMAGE).asCompatibleSubstituteFor("mysql"))
            .withCreateContainerCmdModifier(cmd -> ((CreateContainerCmd) cmd)
                    .withPlatform("linux/amd64"))
            .withStartupTimeout(Duration.ofSeconds(180))
            .withCommand("--default-time-zone=+00:00",
                    "--max-allowed-packet=64M",
                    "--character-set-server=utf8mb4",
                    "--collation-server=utf8mb4_general_ci",
                    "--sql-mode=ALLOW_INVALID_DATES");

    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;
    @Autowired private DataSourceManager dataSourceManager;
    @Autowired private SyncProperties properties;
    @Autowired private ContentAuditRunner contentAuditRunner;
    @Autowired private ChangeLogRepository changeLogs;

    @BeforeEach
    void startTarget57() throws SQLException {
        synchronized (MYSQL57) {
            if (!MYSQL57.isRunning()) {
                MYSQL57.start();
            }
        }
        try (Connection conn = DriverManager.getConnection(url(MYSQL57, "mysql"),
                "root", MYSQL57.getPassword());
             Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE IF NOT EXISTS tgt");
        }
    }

    @Override
    protected Connection targetJdbc() throws SQLException {
        return DriverManager.getConnection(url(MYSQL57, "tgt"), "root", MYSQL57.getPassword());
    }

    @Override
    protected DatabaseConfig targetConfig() {
        DatabaseConfig config = new DatabaseConfig();
        config.setName("cdc-it-tgt57");
        config.setType(DatabaseType.MYSQL);
        config.setRole(ConnectionRole.TARGET);
        config.setHost(MYSQL57.getHost());
        config.setPort(MYSQL57.getMappedPort(MySQLContainer.MYSQL_PORT));
        config.setDatabaseName("tgt");
        config.setSchemaName("tgt");
        config.setUsername("root");
        config.setPassword(cryptoUtil.encrypt(MYSQL57.getPassword()));
        return databaseConfigRepository.save(config);
    }

    private static String url(MySQLContainer<?> container, String schema) {
        return "jdbc:mysql://" + container.getHost() + ":"
                + container.getMappedPort(MySQLContainer.MYSQL_PORT) + "/" + schema
                + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC";
    }

    private static SyncConfig binlogConfig(String... tables) {
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        for (String table : tables) {
            config.getTables().add(table);
        }
        return config;
    }

    private void finish(Project project) {
        if (project == null) {
            return;
        }
        disableProject(project);
        manager.ensureStopped(project.getId());
        dataSourceManager.evict(project.getSourceDbId());
        dataSourceManager.evict(project.getTargetDbId());
    }

    private TaskStatus taskStatus(Long projectId) {
        return taskStore.find(projectId).map(SyncTask::getStatus).orElse(null);
    }

    private boolean baselineDone(Long projectId) {
        return positionStore.find(projectId)
                .map(position -> Boolean.TRUE.equals(position.isBaselineDone()))
                .orElse(false);
    }

    // ------------------------------------------------------------------ TRUNCATE

    @Test
    void truncateReplaysToMysql57AndTheFinalRowsMatch() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.trunc57_t");
            st.execute("CREATE TABLE src.trunc57_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO src.trunc57_t VALUES (1, 'seed1'), (2, 'seed2')");
        }
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
            st.execute("DROP TABLE IF EXISTS tgt.trunc57_t");
            st.execute("CREATE TABLE tgt.trunc57_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
        }
        Project project = newProject("cdc-57-truncate", binlogConfig("trunc57_t"));
        try {
            manager.ensureStarted(project);
            waitFor("baseline done", 90_000, () -> baselineDone(project.getId()));
            waitFor("seed rows arrive", 60_000, () -> countTarget("trunc57_t") == 2);

            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.trunc57_t VALUES (3, 'before-truncate')");
                st.execute("TRUNCATE TABLE src.trunc57_t");
                st.execute("INSERT INTO src.trunc57_t VALUES (4, 'after4'), (5, 'after5')");
            }
            waitFor("target after truncate has only rows 4 and 5", 60_000,
                    () -> countTarget("trunc57_t") == 2
                            && queryTarget("SELECT id FROM tgt.trunc57_t ORDER BY id")
                                    .stream().map(row -> ((Number) row.get("id")).longValue())
                                    .toList().equals(List.of(4L, 5L)));
            assertThat(taskStatus(project.getId())).isNotEqualTo(TaskStatus.ERROR);
        } finally {
            finish(project);
        }
    }

    // ------------------------------------------------------------- group commit

    @Test
    void groupCommitFlushesAtCapAndCarriesAnUntrackedEmptyTransactionMark()
            throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.gc57_t");
            st.execute("DROP TABLE IF EXISTS src.gc57_noise");
            st.execute("CREATE TABLE src.gc57_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("CREATE TABLE src.gc57_noise (id BIGINT PRIMARY KEY)");
            st.execute("INSERT INTO src.gc57_t VALUES (1, 'seed')");
        }
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
            st.execute("DROP TABLE IF EXISTS tgt.gc57_t");
            st.execute("CREATE TABLE tgt.gc57_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
        }
        boolean previousCommit = properties.getCdc().isMysqlGroupCommit();
        int previousTxns = properties.getCdc().getMysqlGroupCommitTransactions();
        long previousFlush = properties.getCdc().getMysqlGroupCommitFlushMs();
        properties.getCdc().setMysqlGroupCommit(true);
        properties.getCdc().setMysqlGroupCommitTransactions(2);
        properties.getCdc().setMysqlGroupCommitFlushMs(60_000);
        Project project = newProject("cdc-57-group-commit", binlogConfig("gc57_t"));
        try {
            manager.ensureStarted(project);
            waitFor("baseline done", 90_000, () -> baselineDone(project.getId()));
            waitFor("seed row arrives", 60_000, () -> countTarget("gc57_t") == 1);

            // Two tracked transactions flush at the transaction cap, before the 60s timer.
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.gc57_t VALUES (2, 'two')");
                st.execute("INSERT INTO src.gc57_t VALUES (3, 'three')");
            }
            waitFor("cap-flushed grouped rows arrive", 60_000,
                    () -> countTarget("gc57_t") == 3);

            // One tracked transaction followed by an untracked transaction leaves the group
            // open; stopping flushes it and the stored position must pass the untracked mark.
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.gc57_t VALUES (4, 'four')");
                st.execute("INSERT INTO src.gc57_noise VALUES (1)");
            }
            Thread.sleep(1_000L);
            String noiseFile;
            long noisePos;
            try (Connection src = sourceJdbc(); Statement st = src.createStatement();
                 ResultSet rs = st.executeQuery("SHOW MASTER STATUS")) {
                assertThat(rs.next()).isTrue();
                noiseFile = rs.getString("File");
                noisePos = rs.getLong("Position");
            }

            finish(project);
            waitFor("buffered grouped row arrives on stop", 30_000,
                    () -> countTarget("gc57_t") == 4);
            CdcPosition position = positionStore.find(project.getId()).orElseThrow();
            assertThat(position.getBinlogFile()).isEqualTo(noiseFile);
            assertThat(position.getBinlogPos())
                    .as("persisted position must pass the untracked transaction that followed"
                            + " the grouped rows")
                    .isGreaterThanOrEqualTo(noisePos);
            assertThat(taskStatus(project.getId())).isNotEqualTo(TaskStatus.ERROR);
        } finally {
            finish(project);
            properties.getCdc().setMysqlGroupCommit(previousCommit);
            properties.getCdc().setMysqlGroupCommitTransactions(previousTxns);
            properties.getCdc().setMysqlGroupCommitFlushMs(previousFlush);
        }
    }

    // ---------------------------------------------------------- large transaction

    @Test
    void aTwentyThousandRowSourceTransactionReachesMysql57() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.big57_t");
            st.execute("CREATE TABLE src.big57_t (id BIGINT PRIMARY KEY, v VARCHAR(64))");
        }
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
            st.execute("DROP TABLE IF EXISTS tgt.big57_t");
            st.execute("CREATE TABLE tgt.big57_t (id BIGINT PRIMARY KEY, v VARCHAR(64))");
        }
        Project project = newProject("cdc-57-big-tx", binlogConfig("big57_t"));
        try {
            manager.ensureStarted(project);
            waitFor("baseline done", 90_000, () -> baselineDone(project.getId()));

            try (Connection src = DriverManager.getConnection(
                    jdbcUrl(SRC_SCHEMA) + "&rewriteBatchedStatements=true",
                    "root", createContainer().getPassword())) {
                src.setAutoCommit(false);
                try (PreparedStatement ps = src.prepareStatement(
                        "INSERT INTO src.big57_t VALUES (?, ?)")) {
                    for (int i = 1; i <= 20_000; i++) {
                        ps.setLong(1, i);
                        ps.setString(2, "big-" + i);
                        ps.addBatch();
                        if (i % 1_000 == 0) {
                            ps.executeBatch();
                        }
                    }
                    ps.executeBatch();
                }
                src.commit();
            }
            waitFor("20k-row transaction applied", 180_000,
                    () -> countTarget("big57_t") == 20_000);
            List<java.util.Map<String, Object>> stats = queryTarget(
                    "SELECT COUNT(*) c, SUM(id) s, MAX(id) m FROM tgt.big57_t");
            assertThat(((Number) stats.get(0).get("c")).longValue()).isEqualTo(20_000L);
            assertThat(((Number) stats.get(0).get("s")).longValue())
                    .isEqualTo(20_000L * 20_001L / 2L);
            assertThat(((Number) stats.get(0).get("m")).longValue()).isEqualTo(20_000L);
            assertThat(taskStatus(project.getId())).isNotEqualTo(TaskStatus.ERROR);
        } finally {
            finish(project);
        }
    }

    // ---------------------------------------------------------- old collation fallback

    @Test
    void mysql8CollationFallbackPreservesBinaryUniqueColumnOnMysql57() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.coll57_t");
            st.execute("CREATE TABLE src.coll57_t ("
                    + " id BIGINT PRIMARY KEY,"
                    + " code VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,"
                    + " name VARCHAR(64)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci");
            st.execute("ALTER TABLE src.coll57_t ADD UNIQUE KEY uk_coll57_code (code)");
            st.execute("INSERT INTO src.coll57_t VALUES"
                    + " (1, 'abc', 'lower'), (2, 'ABC', 'upper')");
        }
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
            st.execute("DROP TABLE IF EXISTS tgt.coll57_t");
        }
        Project project = newProject("cdc-57-collation", binlogConfig("coll57_t"));
        try {
            manager.ensureStarted(project);
            waitFor("baseline done through 0900->5.7 fallback", 120_000,
                    () -> baselineDone(project.getId()));
            waitFor("both case-distinct rows arrive", 60_000,
                    () -> countTarget("coll57_t") == 2);

            String targetCollation;
            try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT COLLATION_NAME FROM information_schema.COLUMNS"
                                 + " WHERE TABLE_SCHEMA='tgt' AND TABLE_NAME='coll57_t'"
                                 + " AND COLUMN_NAME='code'")) {
                assertThat(rs.next()).isTrue();
                targetCollation = rs.getString(1);
            }
            assertThat(targetCollation).isNotNull();
            assertThat(targetCollation.toLowerCase(Locale.ROOT))
                    .isEqualTo("utf8mb4_bin");
            String tableCollation;
            try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT TABLE_COLLATION FROM information_schema.TABLES"
                                 + " WHERE TABLE_SCHEMA='tgt' AND TABLE_NAME='coll57_t'")) {
                assertThat(rs.next()).isTrue();
                tableCollation = rs.getString(1);
            }
            assertThat(tableCollation.toLowerCase(Locale.ROOT))
                    .startsWith("utf8mb4_")
                    .doesNotContain("0900");
            assertThat(queryTarget("SELECT code FROM tgt.coll57_t ORDER BY id")
                    .stream().map(row -> String.valueOf(row.get("code"))).toList())
                    .containsExactly("abc", "ABC");

            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.coll57_t VALUES (3, 'aBc', 'mixed')");
            }
            waitFor("streamed mixed-case code arrives", 60_000,
                    () -> countTarget("coll57_t") == 3
                            && queryTarget("SELECT code FROM tgt.coll57_t WHERE id=3")
                                    .stream().map(row -> String.valueOf(row.get("code")))
                                    .toList().equals(List.of("aBc")));
            assertThat(taskStatus(project.getId())).isNotEqualTo(TaskStatus.ERROR);
        } finally {
            finish(project);
        }
    }

    // --------------------------------------------------------------- content audit

    @Test
    void contentAuditMatchesAndDetectsRealDriftOnMysql57() throws Exception {
        String ddl = "CREATE TABLE %s ("
                + " id BIGINT PRIMARY KEY,"
                + " name VARCHAR(64),"
                + " amount DECIMAL(12,2),"
                + " created DATETIME(6),"
                + " updated_at TIMESTAMP NULL,"
                + " flag TINYINT(1)"
                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci";
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.aud57_t");
            st.execute(String.format(ddl, "src.aud57_t"));
            for (int i = 1; i <= 10; i++) {
                // Spread updated_at across seconds: the stored watermark is the max minus
                // the full-load safety margin, so equal newest timestamps would leave no
                // row inside the audited range.
                String updatedAt = String.format("2026-01-02 04:05:%02d", i);
                st.execute("INSERT INTO src.aud57_t VALUES ("
                        + i + ", 'name" + i + "', " + (10 + i) + ".50,"
                        + " '2026-01-02 03:04:05.123456',"
                        + " '" + updatedAt + "', 1)");
            }
        }
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
            st.execute("DROP TABLE IF EXISTS tgt.aud57_t");
            st.execute(String.format(ddl, "tgt.aud57_t"));
        }
        Project project = newProject("cdc-57-audit", binlogConfig("aud57_t"));
        try {
            manager.ensureStarted(project);
            waitFor("baseline done", 90_000, () -> baselineDone(project.getId()));
            waitFor("10 rows arrive", 60_000, () -> countTarget("aud57_t") == 10);
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("UPDATE src.aud57_t SET name='updated', amount=99.00,"
                        + " created='2026-02-03 04:05:06.654321' WHERE id=1");
            }
            waitFor("streamed update arrives", 60_000,
                    () -> queryTarget("SELECT name FROM tgt.aud57_t WHERE id=1")
                            .stream().map(row -> String.valueOf(row.get("name")))
                            .toList().contains("updated"));

            TableContentAudit clean = contentAuditRunner.auditProject(
                    project.getId(), "aud57_t");
            assertThat(clean.status()).as("audit detail: %s", clean.detail())
                    .isEqualTo(TableContentAudit.Status.OK);
            assertThat(clean.sampled()).isPositive();
            assertThat(clean.mismatched()).isZero();

            try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
                st.execute("UPDATE tgt.aud57_t SET name='tampered' WHERE id=1");
            }
            TableContentAudit drift = contentAuditRunner.auditProject(
                    project.getId(), "aud57_t");
            assertThat(drift.status()).as("audit detail: %s", drift.detail())
                    .isEqualTo(TableContentAudit.Status.MISMATCH);
            assertThat(drift.mismatched()).isEqualTo(1);
            assertThat(drift.mismatchColumns())
                    .anyMatch(column -> column.equalsIgnoreCase("name"));

            try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
                st.execute("UPDATE tgt.aud57_t SET name='updated' WHERE id=1");
            }
            TableContentAudit restored = contentAuditRunner.auditProject(
                    project.getId(), "aud57_t");
            assertThat(restored.status()).as("audit detail: %s", restored.detail())
                    .isEqualTo(TableContentAudit.Status.OK);
        } finally {
            finish(project);
        }
    }

    // --------------------------------------------------------- idle connection

    @Test
    void aKilledIdleScopedTargetConnectionIsReplacedWithoutFlushFailure() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.idle57_t");
            st.execute("CREATE TABLE src.idle57_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO src.idle57_t VALUES (1, 'seed')");
        }
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
            st.execute("DROP TABLE IF EXISTS tgt.idle57_t");
            st.execute("CREATE TABLE tgt.idle57_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
        }
        Project project = newProject("cdc-57-idle", binlogConfig("idle57_t"));
        try {
            manager.ensureStarted(project);
            waitFor("baseline done", 90_000, () -> baselineDone(project.getId()));
            waitFor("seed row arrives", 60_000, () -> countTarget("idle57_t") == 1);

            // First streaming row forces the run-scoped target connection to be opened.
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.idle57_t VALUES (2, 'before-kill')");
            }
            waitFor("stream proof row arrives", 60_000, () -> countTarget("idle57_t") == 2);

            int killed = 0;
            try (Connection admin = DriverManager.getConnection(url(MYSQL57, "mysql"),
                    "root", MYSQL57.getPassword());
                 Statement st = admin.createStatement()) {
                List<Long> ids = new ArrayList<>();
                try (ResultSet rs = st.executeQuery(
                        "SELECT ID FROM information_schema.PROCESSLIST WHERE DB = 'tgt'")) {
                    while (rs.next()) {
                        ids.add(rs.getLong(1));
                    }
                }
                for (long id : ids) {
                    try {
                        st.execute("KILL " + id);
                        killed++;
                    } catch (SQLException ignored) {
                        // Connection may have disappeared between listing and kill.
                    }
                }
            }
            assertThat(killed).as("Jsync had target connections to kill").isPositive();

            // Jsync's idle probe threshold is 10s; stay idle past it so the next transaction
            // must probe the dead scoped handle before using it.
            Thread.sleep(11_000L);
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.idle57_t VALUES (3, 'after-kill')");
            }
            waitFor("row after killed idle target connection arrives", 60_000,
                    () -> countTarget("idle57_t") == 3);

            List<String> failures = changeLogs
                    .findByProjectIdOrderByOccurredAtDesc(project.getId(),
                            PageRequest.of(0, 100))
                    .stream().map(ChangeLog::getDetails)
                    .filter(Objects::nonNull)
                    .filter(d -> d.contains("CDC transaction flush failed")
                            || d.contains("Communications link failure")
                            || d.contains("CommunicationsException"))
                    .toList();
            assertThat(failures).as("proactive liveness probe must avoid a failed flush")
                    .isEmpty();
            assertThat(taskStatus(project.getId())).isNotEqualTo(TaskStatus.ERROR);
        } finally {
            finish(project);
        }
    }
}
