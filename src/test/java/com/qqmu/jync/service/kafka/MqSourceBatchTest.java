package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.cdc.CdcTargetTransactionFactory;

class MqSourceBatchTest {

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        meta.getColumns().add(id);
        meta.getPrimaryKeys().add("ID");
        return CdcTableBinding.of("kafka", "orders", meta, "orders", null);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", id);
        row.put("NAME", name);
        return row;
    }

    @Test
    void classifiesDeterministicRowErrorsButNotConnectivityErrors() {
        assertThat(MqSourceBatch.isDeterministicRowError(
                new SQLException("value too long", "22001"))).isTrue();
        assertThat(MqSourceBatch.isDeterministicRowError(
                new RuntimeException(new SQLException("duplicate key", "23505")))).isTrue();
        assertThat(MqSourceBatch.isDeterministicRowError(
                new SQLException("connection refused", "08001"))).isFalse();
        assertThat(MqSourceBatch.isDeterministicRowError(
                new RuntimeException("boom"))).isFalse();
    }

    @Test
    void aDeterministicallyBadRowIsIsolatedAndSkippedAfterThreeAttempts() throws Exception {
        CdcTableBinding binding = binding();
        Project project = new Project();
        project.setId(7L);
        CdcTargetTransactionFactory targets = mock(CdcTargetTransactionFactory.class);
        when(targets.open(any(), any())).thenAnswer(invocation -> {
            CdcTargetTransaction target = mock(CdcTargetTransaction.class);
            doAnswer(call -> {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> rows = call.getArgument(1);
                if (rows.stream().anyMatch(r -> Long.valueOf(2L).equals(r.get("ID")))) {
                    throw new SQLException("value too long", "22001");
                }
                return null;
            }).when(target).applyUpserts(any(), any());
            return target;
        });
        List<MqSourceBatch.Group> groups = List.of(new MqSourceBatch.Group(
                binding, List.of(row(1L, "ok"), row(2L, "bad")), false));
        MqSourcePoisonState poison = new MqSourcePoisonState();

        assertThatThrownBy(() -> MqSourceBatch.applyIsolating(project, null, targets,
                groups, poison)).isInstanceOf(SQLException.class);
        assertThatThrownBy(() -> MqSourceBatch.applyIsolating(project, null, targets,
                groups, poison)).isInstanceOf(SQLException.class);

        long[] counts = MqSourceBatch.applyIsolating(project, null, targets, groups, poison);

        assertThat(counts[0]).isEqualTo(1L);
        assertThat(poison.isSkipped(MqSourceBatch.applyPoisonKey(false, binding,
                row(2L, "bad")))).isTrue();
    }
}
