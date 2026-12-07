package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;

/**
 * The polling auto-add path may only touch the safe subset: nullable, non-key, non-identity
 * columns. One mandatory column in the diff sends the whole table back to the operator.
 */
class StructureSyncFilterAddableTest {

    private static ColumnMeta column(String name, boolean nullable, boolean pk) {
        ColumnMeta meta = new ColumnMeta();
        meta.setName(name);
        meta.setNullable(nullable);
        meta.setPrimaryKey(pk);
        return meta;
    }

    @Test
    void nullableOnlyKeepsTheSafeSubset() {
        List<ColumnMeta> missing = List.of(column("region", true, false),
                column("note", true, false));

        assertThat(StructureSyncService.filterAddable(missing, true)).isEqualTo(missing);
    }

    @Test
    void aMandatoryColumnBlocksTheNullableOnlySubset() {
        List<ColumnMeta> missing = List.of(column("region", true, false),
                column("code", false, false));

        assertThat(StructureSyncService.filterAddable(missing, true)).isEmpty();
    }

    @Test
    void keyAndIdentityColumnsAreNeverAutoAdded() {
        ColumnMeta pk = column("id", true, true);
        pk.setPrimaryKey(true);
        ColumnMeta identity = column("seq", true, false);
        identity.setAutoIncrement(true);

        assertThat(StructureSyncService.filterAddable(List.of(pk), true)).isEmpty();
        assertThat(StructureSyncService.filterAddable(List.of(identity), true)).isEmpty();
    }

    @Test
    void structureSyncKeepsTheFullDiff() {
        List<ColumnMeta> missing = List.of(column("region", true, false),
                column("code", false, false));

        assertThat(StructureSyncService.filterAddable(missing, false)).isEqualTo(missing);
    }
}
