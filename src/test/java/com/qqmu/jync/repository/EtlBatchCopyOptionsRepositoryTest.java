package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;

import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;

/**
 * The batch "copy standalone task" picker queries: only standalone tasks on the same
 * source/target pair, split by target kind so JDBC can include legacy null-kind rows.
 */
@DataJpaTest
class EtlBatchCopyOptionsRepositoryTest {

    @Autowired
    private EtlTaskRepository repository;

    @Autowired
    private JdbcTemplate jdbc;

    private EtlTask save(String name, Long sourceId, Long targetId, EtlTargetKind kind,
                         Long batchId, String owner) {
        EtlTask task = new EtlTask();
        task.setName(name);
        task.setSourceDbId(sourceId);
        task.setTargetDbId(targetId);
        task.setTargetKind(kind);
        task.setBatchId(batchId);
        task.setSourceSql("select 1");
        task.setTargetTable("t_" + name);
        task.setWriteMode(EtlWriteMode.OVERWRITE);
        task.setEnabled(false);
        task.setOwnerUsername(owner);
        return repository.save(task);
    }

    @Test
    void expandedMemberRowsDetectSqlOnlyDrafts() {
        save("complete", 1L, 2L, EtlTargetKind.JDBC, 5L, "alice");
        EtlTask draft = save("sql-draft", 1L, 2L, EtlTargetKind.JDBC, 5L, "alice");
        draft.setSourceSql(" ");
        draft.setTargetTable("dst");
        repository.saveAndFlush(draft);

        var rows = repository.searchMembers(5L, "",
                org.springframework.data.domain.PageRequest.of(0, 10));

        assertThat(rows).extracting(EtlTaskListRow::name)
                .containsExactly("complete", "sql-draft");
        assertThat(rows.get(0).isDraft()).isFalse();
        assertThat(rows.get(1).isDraft()).isTrue();
    }

    @Test
    void batchMemberRowsLoadLightweightFieldsAndDetectDrafts() {
        save("complete", 1L, 2L, EtlTargetKind.JDBC, 5L, "alice");
        EtlTask sqlDraft = save("sql-draft", 1L, 2L, EtlTargetKind.JDBC, 5L, "alice");
        sqlDraft.setSourceSql(" ");
        sqlDraft.setTargetTable("dst_sql_draft");
        repository.saveAndFlush(sqlDraft);
        EtlTask blankDraft = save("blank-draft", 1L, 2L, EtlTargetKind.JDBC, 5L, "alice");
        blankDraft.setSourceSql(" ");
        blankDraft.setTargetTable(" ");
        repository.saveAndFlush(blankDraft);

        var rows = repository.findBatchMemberRows(5L);

        assertThat(rows).extracting(EtlBatchMemberRow::name)
                .containsExactly("complete", "sql-draft", "blank-draft");
        assertThat(rows.get(0).isDraft()).isFalse();
        assertThat(rows.get(0).draftFlag()).isFalse();
        assertThat(rows.get(1).isDraft()).isTrue();
        assertThat(rows.get(2).isDraft()).isTrue();

        // Pretty-printed SQL commonly starts with whitespace; that must not mark a
        // complete member as a draft (the old first-character projection did).
        EtlTask formatted = save("pretty-sql", 1L, 2L, EtlTargetKind.JDBC, 5L, "alice");
        formatted.setSourceSql("\n  SELECT id FROM src");
        repository.saveAndFlush(formatted);
        var formattedRows = repository.findBatchMemberRows(5L);
        assertThat(formattedRows.stream()
                .filter(r -> r.name().equals("pretty-sql")).findFirst().orElseThrow()
                .isDraft()).isFalse();
    }

    @Test
    void listsOnlyMatchingStandaloneTasksByTargetKind() {
        EtlTask legacy = save("legacy", 1L, 2L, null, null, "alice");
        // @PrePersist fills a null target kind with JDBC for new rows; simulate a legacy row.
        jdbc.update("update etl_task set target_kind = null where id = ?", legacy.getId());
        save("jdbc", 1L, 2L, EtlTargetKind.JDBC, null, "alice");
        save("kafka", 1L, 2L, EtlTargetKind.KAFKA, null, "alice");
        save("member", 1L, 2L, EtlTargetKind.JDBC, 9L, "alice");
        save("other-connection", 1L, 3L, EtlTargetKind.JDBC, null, "alice");

        assertThat(repository.findStandaloneCopyOptionsWithoutKind(1L, 2L))
                .extracting(EtlTaskRepository.CopyOption::getName)
                .containsExactly("legacy");
        assertThat(repository.findStandaloneCopyOptionsByKind(1L, 2L, EtlTargetKind.JDBC))
                .extracting(EtlTaskRepository.CopyOption::getName)
                .containsExactly("jdbc");
        assertThat(repository.findStandaloneCopyOptionsByKind(1L, 2L, EtlTargetKind.KAFKA))
                .extracting(EtlTaskRepository.CopyOption::getName)
                .containsExactly("kafka");
    }
}
