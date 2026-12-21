package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;

/**
 * Real-MySQL acceptance for automatic target-table repair:
 * <ul>
 *   <li>streaming: dropping the target table while the binlog stream is idle is detected by the
 *       periodic target probe, the table is recreated and reloaded from source, and replay
 *       continues from the same position;
 *   <li>baseline: a missing target table is created when the baseline full load starts.
 * </ul>
 */
class MysqlCdcTargetRepairIT extends CdcMySqlContainerHarnessIT {

    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;

    @Test
    void aDroppedTargetTableIsRecreatedAndReloadedWhileTheStreamIsIdle() throws Exception {
        String table = "drop_idle_t";
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src." + table);
            st.execute("DROP TABLE IF EXISTS tgt." + table);
            st.execute("CREATE TABLE src." + table + " (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("CREATE TABLE tgt." + table + " (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO src." + table + " VALUES (1,'a'),(2,'b')");
        }
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add(table);
        Project project = newProject("mysql-target-repair", config);
        manager.ensureStarted(project);
        try {
            waitFor("baseline done", 60_000, () -> positionStore.find(project.getId())
                    .map(p -> Boolean.TRUE.equals(p.isBaselineDone())).orElse(false));
            waitFor("initial rows", 60_000, () -> rows(table).size() == 2);

            try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
                st.execute("DROP TABLE tgt." + table);
            }
            // The idle probe runs every 30s; allow one probe + repair + reload.
            waitFor("target recreated and reloaded", 75_000, () -> rows(table).size() == 2);

            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src." + table + " VALUES (3,'c')");
            }
            waitFor("stream replay continues", 30_000, () -> rows(table).size() == 3);
        } finally {
            manager.ensureStopped(project.getId());
            disableProject(project);
        }
    }

    @Test
    void aTargetTableDroppedDuringTheBaselineIsRecreatedAndTheBaselineCompletes() throws Exception {
        String table = "base_drop_t";
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src." + table);
            st.execute("DROP TABLE IF EXISTS tgt." + table);
            st.execute("CREATE TABLE src." + table + " (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("CREATE TABLE tgt." + table + " (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO src." + table + " VALUES (1,'a'),(2,'b')");
        }
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add(table);
        Project project = newProject("mysql-target-drop-baseline", config);
        try (Connection lock = sourceJdbc(); Statement lockSt = lock.createStatement()) {
            // Keep the baseline inside its full-load phase long enough to delete the target.
            lockSt.execute("LOCK TABLES src." + table + " WRITE");
            manager.ensureStarted(project);
            waitFor("baseline full-load active", 20_000, () ->
                    com.qqmu.jync.service.sync.FullLoadActivity.active(project.getId())
                            .contains(table.toUpperCase(java.util.Locale.ROOT)));
            try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement()) {
                st.execute("DROP TABLE tgt." + table);
            }
            Thread.sleep(2_000L);
            lockSt.execute("UNLOCK TABLES");
            waitFor("baseline done after target repair", 90_000,
                    () -> positionStore.find(project.getId())
                            .map(p -> Boolean.TRUE.equals(p.isBaselineDone())).orElse(false));
            waitFor("reloaded rows", 30_000, () -> rows(table).size() == 2);
        } finally {
            manager.ensureStopped(project.getId());
            disableProject(project);
        }
    }

    @Test
    void aMissingTargetTableIsCreatedByTheCdcBaseline() throws Exception {
        String table = "base_missing_t";
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src." + table);
            st.execute("DROP TABLE IF EXISTS tgt." + table);
            st.execute("CREATE TABLE src." + table + " (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO src." + table + " VALUES (1,'a'),(2,'b')");
        }
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add(table);
        Project project = newProject("mysql-target-missing-baseline", config);
        manager.ensureStarted(project);
        try {
            waitFor("baseline done", 60_000, () -> positionStore.find(project.getId())
                    .map(p -> Boolean.TRUE.equals(p.isBaselineDone())).orElse(false));
            waitFor("baseline loaded rows", 60_000, () -> rows(table).size() == 2);
        } finally {
            manager.ensureStopped(project.getId());
            disableProject(project);
        }
    }

    private java.util.List<Long> rows(String table) {
        java.util.List<Long> ids = new java.util.ArrayList<>();
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
             ResultSet rs = st.executeQuery("SELECT id FROM tgt." + table + " ORDER BY id")) {
            while (rs.next()) {
                ids.add(rs.getLong(1));
            }
        } catch (SQLException e) {
            return ids;
        }
        return ids;
    }
}
