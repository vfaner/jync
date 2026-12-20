package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Types;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;

class CdcPositionLayoutGuardTest {

    private static CdcTableBinding binding(String... columns) {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        for (int i = 0; i < columns.length; i++) {
            ColumnMeta column = new ColumnMeta();
            column.setName(columns[i]);
            column.setJdbcType(Types.BIGINT);
            column.setPrimaryKey(i == 0);
            meta.getColumns().add(column);
            if (i == 0) {
                meta.getPrimaryKeys().add(columns[i]);
            }
        }
        return CdcTableBinding.of("app", "orders", meta, "orders", null);
    }

    @Test
    void aMatchingPersistedLayoutPassesAndADifferentLayoutParksAsDrift() {
        CdcTableBinding current = binding("id", "name");
        String persisted = CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", current.getLayoutSignature()));
        CdcPositionLayoutGuard guard = new CdcPositionLayoutGuard();
        guard.beginStream(persisted);

        guard.verify(current);

        CdcTableBinding changed = binding("id", "name", "note");
        assertThatThrownBy(() -> guard.verify(changed))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(CdcSchemaDrift.MARKER);
    }

    @Test
    void aDdlSeenOnThisConnectionSuppressesTheComparisonUntilTheNextStream() {
        CdcTableBinding current = binding("id", "name");
        String persisted = CdcPositionStore.encodeLayoutSignatures(
                Map.of("app.orders", current.getLayoutSignature()));
        CdcPositionLayoutGuard guard = new CdcPositionLayoutGuard();
        guard.beginStream(persisted);

        guard.markDdl();
        guard.verify(binding("id", "name", "note"));
        assertThat(guard.consumeDdlSeen()).isTrue();
        assertThat(guard.consumeDdlSeen()).isFalse();

        guard.markDdl();
        guard.beginStream(persisted);
        assertThat(guard.peekDdlSeen()).isFalse();
    }
}
