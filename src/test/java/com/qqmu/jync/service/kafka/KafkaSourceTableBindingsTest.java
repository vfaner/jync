package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.cdc.CdcTableBinding;

class KafkaSourceTableBindingsTest {

    private final KafkaSourceTableBindings bindings = new KafkaSourceTableBindings(null, null);
    private final CdcTableBinding binding = binding();

    @Test
    void schemaConflictDetectionMatchesCaseInsensitiveTableGrouping() {
        bindings.checkSchema("a", "Orders");
        bindings.checkSchema("a", "orders");

        assertThatThrownBy(() -> bindings.checkSchema("b", "orders"))
                .isInstanceOfSatisfying(KafkaSourceFormatException.class,
                        e -> assertThat(e.messageKey())
                                .isEqualTo("error.project.kafkaSource.schemaConflict"));
    }

    @Test
    void exactCaseRowsUseTheFastNormalizePathAndPreserveOrder() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("name", null);

        Map<String, Object> normalized = bindings.normalize(binding, row);

        assertThat(normalized.keySet()).containsExactly("id", "name");
        assertThat(normalized.get("id")).isEqualTo(1L);
        assertThat(normalized).containsKey("name");
        assertThat(normalized.get("name")).isNull();
    }

    @Test
    void mixedCaseRowsStillNormalizeCaseInsensitively() {
        Map<String, Object> row = new HashMap<>();
        row.put("ID", 2L);
        row.put("NAME", "widget");

        assertThat(bindings.normalize(binding, row))
                .containsEntry("id", 2L)
                .containsEntry("name", "widget");
    }

    @Test
    void missingColumnsStillFailWithThePartialEventError() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);

        assertThatThrownBy(() -> bindings.normalize(binding, row))
                .isInstanceOfSatisfying(KafkaSourceFormatException.class,
                        e -> assertThat(e.messageKey())
                                .isEqualTo("error.project.kafkaSource.event.partial"));
    }

    @Test
    void deleteKeysUseTheSameExactAndCaseInsensitivePaths() {
        Map<String, Object> exact = new HashMap<>();
        exact.put("id", 7L);
        assertThat(bindings.normalizeKey(binding, exact)).containsExactlyEntriesOf(exact);

        Map<String, Object> mixed = new HashMap<>();
        mixed.put("ID", 8L);
        assertThat(bindings.normalizeKey(binding, mixed))
                .containsExactlyEntriesOf(Map.of("id", 8L));
    }

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", Types.BIGINT));
        columns.add(column("name", Types.VARCHAR));
        meta.setColumns(columns);
        meta.setPrimaryKeys(List.of("id"));
        return CdcTableBinding.of("shop", "orders", meta, "orders", null);
    }

    private static ColumnMeta column(String name, int jdbcType) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        return column;
    }
}
