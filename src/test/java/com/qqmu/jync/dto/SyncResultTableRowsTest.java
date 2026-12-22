package com.qqmu.jync.dto;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Per-table inserted row counts survive parallel worker merges and lookup by source name. */
class SyncResultTableRowsTest {

    @Test
    void mergesPerTableInsertedRowsFromParallelWorkers() {
        SyncResult orders = new SyncResult();
        orders.addRowsInserted("ORDERS", 4);
        SyncResult customers = new SyncResult();
        customers.addRowsInserted("customers", 3);
        customers.addRowsInserted("CUSTOMERS", 2);

        SyncResult combined = new SyncResult();
        combined.mergeFrom(orders);
        combined.mergeFrom(customers);

        assertThat(combined.rowsInsertedFor("ORDERS")).isEqualTo(4L);
        assertThat(combined.rowsInsertedFor("Customers")).isEqualTo(5L);
        assertThat(combined.rowsInsertedFor("missing")).isZero();
    }
}
