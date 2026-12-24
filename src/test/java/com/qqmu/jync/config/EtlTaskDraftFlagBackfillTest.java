package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;

import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.EtlTaskRepository;

/**
 * Legacy rows added before {@code etl_task.draft_flag} existed are backfilled once at startup:
 * blank target/SQL rows become drafts, complete SQL and native Mongo tasks stay complete.
 */
@DataJpaTest
class EtlTaskDraftFlagBackfillTest {

    @Autowired private EtlTaskRepository tasks;
    @Autowired private JdbcTemplate jdbc;

    @Test
    void backfillsLegacyDraftAndCompleteRows() {
        EtlTask complete = task("complete", "SELECT 1", "dst_complete");
        EtlTask formatted = task("formatted", " \nSELECT 2", "dst_formatted");
        EtlTask sqlOnlyDraft = task("sql-draft", " ", "dst_sql_draft");
        EtlTask mongo = task("mongo", "", "dst_mongo");
        mongo.setSourceCollection("orders");
        tasks.saveAndFlush(complete);
        tasks.saveAndFlush(formatted);
        tasks.saveAndFlush(sqlOnlyDraft);
        tasks.saveAndFlush(mongo);
        // Simulate rows written before the persisted flag existed.
        jdbc.update("update etl_task set draft_flag = null");
        jdbc.update("update etl_task set source_sql = ' ' where id = ?", sqlOnlyDraft.getId());
        jdbc.update("update etl_task set source_sql = '' where id = ?", mongo.getId());

        new EtlTaskDraftFlagBackfill(jdbc).run(null);

        assertThat(draftFlag(complete.getId())).isFalse();
        assertThat(draftFlag(formatted.getId())).isFalse();
        assertThat(draftFlag(sqlOnlyDraft.getId())).isTrue();
        // A native Mongo task stores empty SQL by design; its collection makes it complete.
        assertThat(draftFlag(mongo.getId())).isFalse();
    }

    private EtlTask task(String name, String sql, String targetTable) {
        EtlTask task = new EtlTask();
        task.setName(name);
        task.setSourceDbId(1L);
        task.setTargetDbId(2L);
        task.setTargetKind(EtlTargetKind.JDBC);
        task.setSourceSql(sql);
        task.setTargetTable(targetTable);
        task.setWriteMode(EtlWriteMode.OVERWRITE);
        task.setEnabled(false);
        return task;
    }

    private Boolean draftFlag(Long id) {
        return jdbc.queryForObject("select draft_flag from etl_task where id = ?",
                Boolean.class, id);
    }
}
