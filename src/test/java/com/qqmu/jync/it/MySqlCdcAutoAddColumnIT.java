package com.qqmu.jync.it;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;

/**
 * MySQL binlog 携带 DDL：开启「自动补齐新增可空列」后，源端只执行 ALTER ADD COLUMN
 * （没有任何行变更），目标表也应通过 DDL 流的自动执行补上该列。
 */
class MySqlCdcAutoAddColumnIT extends CdcMySqlContainerHarnessIT {

    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;

    private SyncConfig cdcConfigWithAutoAdd(String... tables) {
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.setCdcAutoAddColumns(true);
        for (String t : tables) {
            config.getTables().add(t);
        }
        return config;
    }

    @Test
    void anAlterWithoutAnyRowChangeStillReachestheTarget() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.ddl_t");
            st.execute("DROP TABLE IF EXISTS tgt.ddl_t");
            st.execute("CREATE TABLE src.ddl_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO src.ddl_t VALUES (1, 'seed')");
        }
        Project project = newProject("mysql-ddl-auto-add", cdcConfigWithAutoAdd("ddl_t"));
        manager.ensureStarted(project);
        try {
            waitFor("baseline done", 60_000, () -> positionStore.find(project.getId())
                    .map(position -> Boolean.TRUE.equals(position.isBaselineDone()))
                    .orElse(false));

            // DDL only: no row event follows, so only the DDL-stream auto-add can act.
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("ALTER TABLE src.ddl_t ADD COLUMN note VARCHAR(32) NULL");
            }
            waitFor("target gained the column from the DDL stream", 60_000,
                    () -> targetHasColumn("note"));

            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.ddl_t VALUES (2, 'row', 'carried')");
            }
            waitFor("new column values arrive", 30_000, () -> {
                try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT note FROM tgt.ddl_t WHERE id = 2")) {
                    return rs.next() && "carried".equals(rs.getString(1));
                } catch (Exception e) {
                    return false;
                }
            });
        } finally {
            manager.ensureStopped(project.getId());
            disableProject(project);
        }
    }

    private boolean targetHasColumn(String column) {
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM information_schema.columns"
                     + " WHERE table_schema = 'tgt' AND table_name = 'ddl_t'"
                     + " AND column_name = '" + column + "'")) {
            return rs.next() && rs.getLong(1) > 0;
        } catch (Exception e) {
            return false;
        }
    }
}
