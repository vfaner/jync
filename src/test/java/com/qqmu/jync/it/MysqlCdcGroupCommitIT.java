package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;

/**
 * MySQL binlog 分组提交的真库验收：目标事务跨多个源事务保持打开，按事务数上限或空闲
 * 定时器提交。组内出现“只碰未跟踪表”的空事务时既不提交当前组、也不推进它的位点——
 * 位点若越过尚未提交的数据，崩溃重放就会跳过那些行。这里写 3 个数据事务 + 1 个夹在
 * 中间的空事务，行必须全部到达目标。
 */
class MysqlCdcGroupCommitIT extends CdcMySqlContainerHarnessIT {

    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;
    @Autowired private SyncProperties properties;

    @Test
    void groupedTransactionsIncludingAnEmptyOneStillLand() throws Exception {
        try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.gc_t");
            st.execute("DROP TABLE IF EXISTS src.gc_noise");
            st.execute("DROP TABLE IF EXISTS tgt.gc_t");
            st.execute("CREATE TABLE src.gc_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("CREATE TABLE src.gc_noise (id BIGINT PRIMARY KEY)");
            st.execute("CREATE TABLE tgt.gc_t (id BIGINT PRIMARY KEY, v VARCHAR(32))");
            st.execute("INSERT INTO src.gc_t VALUES (1, 'seed')");
        }
        boolean previous = properties.getCdc().isMysqlGroupCommit();
        int previousSize = properties.getCdc().getMysqlGroupCommitTransactions();
        long previousFlushMs = properties.getCdc().getMysqlGroupCommitFlushMs();
        properties.getCdc().setMysqlGroupCommit(true);
        // The empty transaction no longer forces a commit, so the group fills on the 3rd
        // tracked transaction; the long timer keeps the flush attributable to the cap.
        properties.getCdc().setMysqlGroupCommitTransactions(3);
        properties.getCdc().setMysqlGroupCommitFlushMs(60_000);
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add("gc_t");
        Project project = newProject("mysql-group-commit", config);
        manager.ensureStarted(project);
        try {
            waitFor("baseline done", 60_000, () -> positionStore.find(project.getId())
                    .map(position -> Boolean.TRUE.equals(position.isBaselineDone()))
                    .orElse(false));

            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO src.gc_t VALUES (2, 'two')");
                // A source transaction that touches no tracked table: the handler reports
                // an empty transaction, which must neither commit the open group nor move
                // the position past it.
                st.execute("INSERT INTO src.gc_noise VALUES (1)");
                st.execute("INSERT INTO src.gc_t VALUES (3, 'three')");
                st.execute("INSERT INTO src.gc_t VALUES (4, 'four')");
            }
            waitFor("all grouped rows arrive", 60_000, () -> targetIds().contains(4L));
            assertThat(targetIds()).contains(1L, 2L, 3L, 4L);
        } finally {
            manager.ensureStopped(project.getId());
            disableProject(project);
            properties.getCdc().setMysqlGroupCommit(previous);
            properties.getCdc().setMysqlGroupCommitTransactions(previousSize);
            properties.getCdc().setMysqlGroupCommitFlushMs(previousFlushMs);
        }
    }

    private java.util.List<Long> targetIds() {
        java.util.List<Long> ids = new java.util.ArrayList<>();
        try (Connection tgt = targetJdbc(); Statement st = tgt.createStatement();
             ResultSet rs = st.executeQuery("SELECT id FROM tgt.gc_t ORDER BY id")) {
            while (rs.next()) {
                ids.add(rs.getLong(1));
            }
        } catch (Exception e) {
            return ids;
        }
        return ids;
    }
}
