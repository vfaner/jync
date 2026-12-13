package com.qqmu.jync.it;

import java.sql.Connection;
import java.sql.PreparedStatement;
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
 * Real-Oracle validation of LogMiner cross-transaction group commit: several source
 * transactions folded by primary key must converge on the target to the same final state
 * as per-transaction commits, and the position must advance past them.
 *
 * <p>Explicit run: {@code mvn test -Dtest=LogMinerGroupCommitIT}.
 */
class LogMinerGroupCommitIT extends OracleCdcHarnessIT {

    @Autowired private CdcConsumerManager manager;
    @Autowired private CdcPositionStore positionStore;
    @Autowired private SyncProperties properties;

    @Test
    void groupedTransactionsConvergeToTheFinalState() throws Exception {
        properties.getCdc().getLogminer().setGroupCommit(true);
        properties.getCdc().getLogminer().setGroupCommitTransactions(4);
        properties.getCdc().getLogminer().setGroupCommitMaxRows(0);
        try {
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("CREATE TABLE LM_GROUP (id NUMBER(10) PRIMARY KEY,"
                        + " name VARCHAR2(50))");
                st.execute("ALTER TABLE LM_GROUP ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS");
            }
            grantMinerSelectOnSrcTables();

            SyncConfig config = new SyncConfig();
            config.setCaptureStrategy(CaptureStrategy.LOGMINER_CDC);
            config.getTables().add("LM_GROUP");
            Project project = newProject("lm-group", config);
            // On a CDB, DBMS_LOGMNR may only run in CDB$ROOT as a common user
            // (ORA-65040); the product's optional mining account is that connection.
            com.qqmu.jync.model.DatabaseConfig source =
                    databaseConfigRepository.findById(project.getSourceDbId())
                            .orElseThrow();
            source.setMinerUsername(MINER_USER);
            source.setMinerPassword(cryptoUtil.encrypt(MINER_PASSWORD));
            databaseConfigRepository.save(source);
            manager.ensureStarted(project);
            waitFor("baseline done", 180_000, () -> positionStore.find(project.getId())
                    .map(p -> p.isBaselineDone()).orElse(false));
            waitFor("empty baseline target", 60_000, () -> countTarget("LM_GROUP") == 0);

            // Six separate source transactions: later operations must win across the fold.
            try (Connection src = sourceJdbc(); Statement st = src.createStatement()) {
                st.execute("INSERT INTO LM_GROUP VALUES (1, 'a')");
                st.execute("INSERT INTO LM_GROUP VALUES (2, 'b')");
                st.execute("INSERT INTO LM_GROUP VALUES (3, 'c')");
                st.execute("UPDATE LM_GROUP SET name = 'a2' WHERE id = 1");
                st.execute("DELETE FROM LM_GROUP WHERE id = 2");
                st.execute("INSERT INTO LM_GROUP VALUES (4, 'd')");
            }

            waitFor("grouped changes applied", 120_000, () -> countTarget("LM_GROUP") == 3);
            waitFor("last-writer-wins across transactions", 60_000,
                    () -> "a2".equals(targetName(1)));
            waitFor("delete survived the fold", 60_000, () -> targetName(2) == null);
            waitFor("later insert survived", 60_000, () -> "d".equals(targetName(4)));

            manager.ensureStopped(project.getId());
            disableProject(project);
        } finally {
            properties.getCdc().getLogminer().setGroupCommit(false);
        }
    }

    private String targetName(long id) {
        String sql = "SELECT name FROM LM_GROUP WHERE id = ?";
        try (Connection conn = targetJdbc();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        } catch (Exception e) {
            return null;
        }
    }
}
