package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class CompactRowTest {

    @Test
    void absentColumnsAreDistinctFromPresentNulls() {
        CompactRow.RowSchema schema = new CompactRow.RowSchema(List.of("A", "B", "C"));
        CompactRow row = schema.newRow();
        row.put("A", null);
        row.put("B", "value");

        assertThat(row.size()).isEqualTo(2);
        assertThat(row.containsKey("A")).isTrue();
        assertThat(row.get("A")).isNull();
        assertThat(row.containsKey("C")).isFalse();
        assertThat(row.get("C")).isNull();
        assertThat(row).containsEntry("B", "value");
    }

    @Test
    void entrySetValuesAndKeySetSupportMutationAndRemoval() {
        CompactRow.RowSchema schema = new CompactRow.RowSchema(List.of("A", "B", "C"));
        CompactRow row = schema.newRow();
        row.put("A", "a");
        row.put("B", "b");
        row.put("C", "c");

        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if ("A".equals(entry.getKey())) {
                entry.setValue("A2");
            }
        }
        row.values().removeIf(value -> "c".equals(value));
        row.entrySet().removeIf(entry -> "B".equals(entry.getKey()));

        assertThat(row).containsOnly(Map.entry("A", "A2"));
        assertThat(row.keySet()).containsExactly("A");
        assertThat(row.values()).containsExactly("A2");
        assertThat(row.size()).isEqualTo(1);
    }

    @Test
    void anOverflowEntryReadsTheLiveValueAfterTheMapChanges() {
        CompactRow row = new CompactRow.RowSchema(List.of("A")).newRow();
        row.put("EXTRA", "first");
        Map.Entry<String, Object> entry = row.entrySet().iterator().next();
        row.put("EXTRA", "second");

        assertThat(entry.getValue()).isEqualTo("second");
    }

    @Test
    void keysOutsideTheSchemaUseOverflowAndRoundTrip() {
        CompactRow row = new CompactRow.RowSchema(List.of("A")).newRow();
        row.put("A", 1);
        row.put("EXTRA", 2);

        assertThat(row.size()).isEqualTo(2);
        assertThat(row.get("EXTRA")).isEqualTo(2);
        assertThat(row).containsEntry("EXTRA", 2);
        assertThat(row.remove("EXTRA")).isEqualTo(2);
        assertThat(row.containsKey("EXTRA")).isFalse();
        assertThat(row.size()).isEqualTo(1);

        row.clear();
        assertThat(row.isEmpty()).isTrue();
    }

    @Test
    void valuePresenceAndKeySetPredicatesCoverSchemaAndOverflowColumns() {
        CompactRow row = new CompactRow.RowSchema(List.of("A", "B")).newRow();
        row.put("A", "a");
        row.put("EXTRA", null);

        assertThat(row.containsValue(null)).isTrue();
        assertThat(row.containsValue("a")).isTrue();
        assertThat(row.containsValue("missing")).isFalse();
        assertThat(row.hasOnlyKeysIn(java.util.Set.of("A", "EXTRA"))).isTrue();
        assertThat(row.hasOnlyKeysIn(java.util.Set.of("A"))).isFalse();
        assertThat(row.hasSameKeysAs(java.util.Set.of("A", "EXTRA"))).isTrue();
        assertThat(row.hasSameKeysAs(java.util.Set.of("A"))).isFalse();
        assertThat(row.hasSameKeysAs(java.util.Set.of("A", "B", "EXTRA"))).isFalse();

        row.remove("EXTRA");
        assertThat(row.containsValue(null)).isFalse();
        assertThat(row.hasSameKeysAs(java.util.Set.of("A"))).isTrue();
    }
}
