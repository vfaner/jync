package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.List;
import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;

/**
 * 自动抬升的事务缓冲上限，真库验证（binlog）：
 *
 * <ul>
 *   <li>配置 5000 行上限，源端单事务 20000 行：5000 → 10000 → 20000 两次抬升后重放成功，
 *       目标端一行不少，变更日志留下两条抬升记录；
 *   <li>关闭自动抬升：同一笔事务直接停车（ERROR），不重连死循环。
 * </ul>
 *
 * <p>重放安全的前提是事务未被应用、位点未推进——binlog 路径在提交成功后才写位点，
 * 所以第二次连接读到的是同一笔事务。
 */
@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
@TestPropertySource(properties = {
        "sync.cdc.max-transaction-rows=5000",
        // Only the row dimension binds here, so the ladder is the configured 2x steps.
        "sync.cdc.max-transaction-bytes=0"
})
class MySqlCdcTransactionEscalationIT extends CdcMySqlContainerHarnessIT {

    private static final int TRANSACTION_ROWS = 20_000;

    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;
    @Autowired private ChangeLogRepository changeLogs;
    @Autowired private SyncProperties properties;

    @Test
    void anOversizedTransactionIsRaisedAndReplayedInsteadOfParking() throws Exception {
        prepareTables();
        Project project = newProject("mysql-big-tx-escalate", binlogConfig());
        manager.ensureStarted(project);
        try {
            waitFor("baseline done", 60_000, () -> positionStore.find(project.getId())
                    .map(position -> Boolean.TRUE.equals(position.isBaselineDone()))
                    .orElse(false));

            insertOneTransaction(TRANSACTION_ROWS);

            waitFor("all rows of the big transaction arrive", 120_000,
                    () -> countTarget("bigtx") == TRANSACTION_ROWS);

            List<String> notes = changeLogs
                    .findByProjectIdOrderByOccurredAtDesc(project.getId(),
                            PageRequest.of(0, 50))
                    .stream().map(ChangeLog::getDetails)
                    .filter(details -> details != null)
                    .filter(details -> details.contains("CDC transaction buffer raised"))
                    .toList();
            assertThat(notes)
                    .as("two escalation notes (1/2 and 2/2) explain the replays")
                    .hasSize(2)
                    .allSatisfy(note -> assertThat(note).contains("replaying"));
            assertThat(taskStatus(project.getId())).isNotEqualTo(TaskStatus.ERROR);
        } finally {
            manager.ensureStopped(project.getId());
            disableProject(project);
        }
    }

    @Test
    void withEscalationOffTheSameTransactionParksWithTheVerdict() throws Exception {
        properties.getCdc().setAutoEscalateTooLarge(false);
        try {
            prepareTables();
            Project project = newProject("mysql-big-tx-parked", binlogConfig());
            manager.ensureStarted(project);
            try {
                waitFor("baseline done", 60_000, () -> positionStore.find(project.getId())
                        .map(position -> Boolean.TRUE.equals(position.isBaselineDone()))
                        .orElse(false));

                insertOneTransaction(TRANSACTION_ROWS);

                waitFor("project parks on the oversized transaction", 90_000,
                        () -> taskStatus(project.getId()) == TaskStatus.ERROR);
                SyncTask parked = taskStore.find(project.getId()).orElseThrow();
                assertThat(String.valueOf(parked.getLastSyncResult()).toUpperCase(Locale.ROOT))
                        .contains("TRANSACTION_TOO_LARGE");
            } finally {
                manager.ensureStopped(project.getId());
                disableProject(project);
            }
        } finally {
            properties.getCdc().setAutoEscalateTooLarge(true);
        }
    }

    private void prepareTables() throws Exception {
        try (Connection src = sourceJdbc(); java.sql.Statement st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS src.bigtx");
            st.execute("DROP TABLE IF EXISTS tgt.bigtx");
            st.execute("CREATE TABLE src.bigtx (id BIGINT PRIMARY KEY, v VARCHAR(64))");
        }
    }

    private SyncConfig binlogConfig() {
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add("bigtx");
        return config;
    }

    /** One source transaction: 20000 INSERTs, one COMMIT — the shape that trips the cap. */
    private void insertOneTransaction(int rows) throws Exception {
        try (Connection src = sourceJdbc()) {
            src.setAutoCommit(false);
            try (PreparedStatement ps =
                         src.prepareStatement("INSERT INTO src.bigtx VALUES (?, ?)")) {
                for (int i = 1; i <= rows; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "row-" + i);
                    ps.addBatch();
                    if (i % 1_000 == 0) {
                        ps.executeBatch();
                    }
                }
                ps.executeBatch();
            }
            src.commit();
        }
    }

    private TaskStatus taskStatus(Long projectId) {
        return taskStore.find(projectId).map(SyncTask::getStatus).orElse(null);
    }
}
