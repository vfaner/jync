package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;

class CdcPrimaryKeyTest {

    private static CdcTableBinding binding(boolean binaryKey) {
        TableMeta meta = new TableMeta();
        meta.setName("T");
        for (String name : new String[]{"A", "B", "C"}) {
            ColumnMeta column = new ColumnMeta();
            column.setName(name);
            column.setJdbcType(name.equals("A") && binaryKey ? Types.BINARY : Types.INTEGER);
            meta.getColumns().add(column);
        }
        // PK order deliberately differs from the column order.
        meta.getPrimaryKeys().add("B");
        meta.getPrimaryKeys().add("A");
        return CdcTableBinding.of("APP", "T", meta, "T", null);
    }

    @Test
    void compositeKeyFollowsPrimaryKeyOrderForRowAndKeyRowSchemas() {
        CdcTableBinding binding = binding(false);
        CompactRow after = binding.rowSchema().newRow();
        after.put("A", 1);
        after.put("B", 2);
        after.put("C", 3);
        CompactRow key = binding.keyRowSchema().newRow();
        key.put("A", 1);
        key.put("B", 2);

        assertThat(CdcPrimaryKey.of(after, binding)).containsExactly(2, 1);
        assertThat(CdcPrimaryKey.of(key, binding)).containsExactly(2, 1);
    }

    @Test
    void binaryPrimaryKeyComparesByContentAcrossRowAndKeyRow() {
        CdcTableBinding binding = binding(true);
        CompactRow before = binding.keyRowSchema().newRow();
        before.put("B", 9);
        before.put("A", new byte[]{1, 2});
        CompactRow after = binding.rowSchema().newRow();
        after.put("C", 5);
        after.put("B", 9);
        after.put("A", new byte[]{1, 2});

        assertThat(CdcPrimaryKey.of(after, binding)).isEqualTo(CdcPrimaryKey.of(before, binding));
        assertThat(CdcPrimaryKey.changed(before, after, binding)).isFalse();
    }
}
