package com.qqmu.jync.it;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashSet;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Real-Yashan YStream consumer validation of cross-transaction group commit: several
 * source transactions folded by primary key must converge on the target to the same final
 * state and advance the stored position.
 *
 * <p>Explicit run (with a Yashan instance whose SYS password is in
 * {@code JYNC_YASHAN_IT_PASSWORD}):
 * <pre>
 * JYNC_YASHAN_IT_URL=jdbc:yasdb://host:1688/yashandb \
 * JYNC_YASHAN_IT_USER=sys JYNC_YASHAN_IT_PASSWORD=... \
 * mvn -q test -Dtest=YStreamGroupCommitIT
 * </pre>
 */
@SpringBootTest
@EnabledIfEnvironmentVariable(named = "JYNC_YASHAN_IT_URL", matches = ".+")
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:ygroup;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "spring.datasource.generate-unique-name=false",
        "sync.ai.enabled=false",
        "app.update-check.enabled=false",
        "sync.cdc.supervise-interval-ms=1000",
        "sync.cdc.lock-ttl-ms=5000",
        "sync.lock-ttl-ms=5000",
        "sync.reconcile-interval-ms=1000",
        "sync.shutdown-wait-ms=5000"
})
class YStreamGroupCommitIT {

    static {
        // macOS mirrors the system proxy into socksProxyHost; the Yashan driver then
        // resolves even localhost through the proxy and fails. Empty = direct.
        System.setProperty("socksProxyHost", "");
    }

    private static final String SCHEMA = "JYNC_SRC";
    private static final String TARGET_SCHEMA = "JYNC_TGT";
    private static final String TABLE = "YS_GROUP";

    @Autowired private ProjectRepository projectRepository;
    @Autowired private DatabaseConfigRepository databaseConfigRepository;
    @Autowired private SyncContextFactory contextFactory;
    @Autowired private SyncTaskStore taskStore;
    @Autowired private CryptoUtil cryptoUtil;
    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;
    @Autowired private SyncProperties properties;

    @Test
    void groupedTransactionsConvergeToTheFinalState() throws Exception {
        String url = System.getenv("JYNC_YASHAN_IT_URL");
        String user = System.getenv("JYNC_YASHAN_IT_USER");
        String password = System.getenv("JYNC_YASHAN_IT_PASSWORD");
        assumeTrue(url != null && user != null && password != null,
                "Yashan connection env is required");
        properties.getCdc().getYstream().setGroupCommit(true);
        properties.getCdc().getYstream().setGroupCommitTransactions(4);
        properties.getCdc().getYstream().setGroupCommitMaxRows(0);

        Project project = null;
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            dropQuietly(st, TARGET_SCHEMA, TABLE);
            dropQuietly(st, SCHEMA, TABLE);
            st.execute("CREATE TABLE " + SCHEMA + "." + TABLE
                    + " (ID INT PRIMARY KEY, NAME VARCHAR(50))");
            st.execute("ALTER TABLE " + SCHEMA + "." + TABLE
                    + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS");
        }

        try {
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.YSTREAM_CDC);
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of(TABLE)));
        DatabaseConfig source = savedConfig("ys-group-src", url, SCHEMA, user, password,
                ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("ys-group-tgt", url, TARGET_SCHEMA, user, password,
                ConnectionRole.TARGET);
        project = new Project();
        project.setName("yashan-group-it");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(true);
        project = projectRepository.save(project);
        taskStore.ensureTask(project);

        Project started = project;
        manager.ensureStarted(started);
        waitFor("baseline done", 180_000, () -> positionStore.find(started.getId())
                .map(p -> p.isBaselineDone()).orElse(false));
        waitFor("empty baseline target", 60_000, () -> targetCount(url, user, password) == 0);

        try (Connection src = DriverManager.getConnection(url, user, password);
             Statement st = src.createStatement()) {
            st.execute("INSERT INTO " + SCHEMA + "." + TABLE + " VALUES (1, 'a')");
            st.execute("INSERT INTO " + SCHEMA + "." + TABLE + " VALUES (2, 'b')");
            st.execute("INSERT INTO " + SCHEMA + "." + TABLE + " VALUES (3, 'c')");
            st.execute("UPDATE " + SCHEMA + "." + TABLE + " SET NAME = 'a2' WHERE ID = 1");
            st.execute("DELETE FROM " + SCHEMA + "." + TABLE + " WHERE ID = 2");
            st.execute("INSERT INTO " + SCHEMA + "." + TABLE + " VALUES (4, 'd')");
        }

        waitFor("grouped changes applied", 180_000,
                () -> targetCount(url, user, password) == 3);
        waitFor("last-writer-wins across transactions", 60_000,
                () -> "a2".equals(targetName(url, user, password, 1)));
        waitFor("delete survived the fold", 60_000,
                () -> targetName(url, user, password, 2) == null);
        waitFor("later insert survived", 60_000,
                () -> "d".equals(targetName(url, user, password, 4)));
    } finally {
        if (project != null) {
            manager.ensureStopped(project.getId());
            project.setEnabled(false);
            projectRepository.save(project);
            try (Connection conn = DriverManager.getConnection(url, user, password);
                 Statement st = conn.createStatement()) {
                dropQuietly(st, TARGET_SCHEMA, TABLE);
                dropQuietly(st, SCHEMA, TABLE);
            }
        }
        properties.getCdc().getYstream().setGroupCommit(false);
    }
    }

    private DatabaseConfig savedConfig(String name, String url, String schema, String user,
                                       String password, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setType(DatabaseType.YASHANDB);
        config.setRole(role);
        config.setCustomUrl(url);
        // The YStream client boot takes host/port from these fields, not the JDBC URL;
        // without them it dials the default localhost:1688 and never reaches a mapped port.
        java.net.URI uri = java.net.URI.create(url.substring("jdbc:".length()));
        config.setHost(uri.getHost());
        config.setPort(uri.getPort());
        config.setSchemaName(schema);
        config.setUsername(user);
        config.setPassword(cryptoUtil.encrypt(password));
        return databaseConfigRepository.save(config);
    }

    private static long targetCount(String url, String user, String password) {
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + TARGET_SCHEMA + "."
                     + TABLE)) {
            return rs.next() ? rs.getLong(1) : 0;
        } catch (SQLException missing) {
            return -1;
        }
    }

    private static String targetName(String url, String user, String password, long id) {
        try (Connection conn = DriverManager.getConnection(url, user, password);
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT NAME FROM " + TARGET_SCHEMA + "." + TABLE + " WHERE ID = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        } catch (SQLException missing) {
            return null;
        }
    }

    private static void waitFor(String what, long timeoutMs,
                                java.util.function.BooleanSupplier condition) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS
                .toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new AssertionError("Timed out after " + timeoutMs + " ms waiting for: " + what);
    }

    private static void dropQuietly(Statement st, String schema, String table) {
        try {
            st.execute("DROP TABLE " + schema + "." + table);
        } catch (Exception ignored) {
            // First run.
        }
    }
}
