package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;

/** Cross-transaction folding and the transaction/row budgets of a group commit window. */
class CdcGroupWindowTest {

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(Types.VARCHAR);
        meta.getColumns().add(id);
        meta.getColumns().add(name);
        meta.getPrimaryKeys().add("id");
        return CdcTableBinding.of("APP", "orders", meta, "orders_dst", null);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        return row;
    }

    @Test
    void theWindowFoldsByLastOperationAcrossTransactions() {
        CdcTableBinding orders = binding();
        CdcTransactionBuffer first = new CdcTransactionBuffer();
        first.upsert(orders, row(1L, "first"));
        CdcTransactionBuffer second = new CdcTransactionBuffer();
        second.delete(orders, row(1L, "gone"));

        CdcGroupWindow window = new CdcGroupWindow(16, 0);
        window.add(first);
        window.add(second);
        CdcTransactionBuffer folded = window.take();

        assertThat(folded.deletes().get(orders)).extracting(r -> r.get("id"))
                .containsExactly(1L);
        assertThat(folded.upserts()).doesNotContainKey(orders);
        assertThat(window.isEmpty()).isTrue();
    }

    @Test
    void theTransactionBudgetTriggersTheFlush() {
        CdcTableBinding orders = binding();
        CdcGroupWindow window = new CdcGroupWindow(2, 0);

        CdcTransactionBuffer one = new CdcTransactionBuffer();
        one.upsert(orders, row(1L, "a"));
        window.add(one);
        assertThat(window.shouldFlush()).isFalse();

        CdcTransactionBuffer two = new CdcTransactionBuffer();
        two.upsert(orders, row(2L, "b"));
        window.add(two);
        assertThat(window.shouldFlush()).isTrue();
    }

    @Test
    void emptyTransactionsCountTowardsTheBudgetSoTheirPositionAdvances() {
        CdcGroupWindow window = new CdcGroupWindow(2, 0);
        window.add(new CdcTransactionBuffer());
        assertThat(window.shouldFlush()).isFalse();
        window.add(new CdcTransactionBuffer());
        assertThat(window.shouldFlush()).isTrue();
        assertThat(window.take().isEmpty()).isTrue();
    }

    @Test
    void theRowBudgetTriggersTheFlush() {
        CdcTableBinding orders = binding();
        CdcGroupWindow window = new CdcGroupWindow(100, 2);
        CdcTransactionBuffer one = new CdcTransactionBuffer();
        one.upsert(orders, row(1L, "a"));
        one.upsert(orders, row(2L, "b"));
        window.add(one);

        assertThat(window.shouldFlush()).isTrue();
    }
}
