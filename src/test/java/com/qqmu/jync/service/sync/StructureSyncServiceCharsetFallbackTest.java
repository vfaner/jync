package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

/** 目标库不认识源表校对规则时，只走 utf8mb4 回退，不把整张表判失败。 */
class StructureSyncServiceCharsetFallbackTest {

    @Test
    void mysqlUnknownCollationAndCharsetCodesAreRecognised() {
        assertThat(StructureSyncService.isUnknownCharset(
                new SQLException("Unknown collation", "HY000", 1273))).isTrue();
        assertThat(StructureSyncService.isUnknownCharset(
                new SQLException("Unknown character set", "HY000", 1253))).isTrue();
    }

    @Test
    void theWrappedMessageIsMatchedToo() {
        assertThat(StructureSyncService.isUnknownCharset(
                new SQLException("DDL failed: CREATE TABLE ... -> Unknown collation: "
                        + "'utf8mb4_0900_ai_ci'", "HY000", 1273))).isTrue();
    }

    @Test
    void addColumnFallsBackOnlyOnAnUnknownCharsetError() throws Exception {
        Connection conn = Mockito.mock(Connection.class);
        Statement st = Mockito.mock(Statement.class);
        Mockito.when(conn.createStatement()).thenReturn(st);
        Mockito.when(st.execute(Mockito.anyString()))
                .thenThrow(new SQLException("Unknown collation: 'utf8mb4_0900_ai_ci'", "HY000",
                        1273))
                .thenReturn(false);
        DdlExecutor executor = new DdlExecutor(conn);
        String plain = "ALTER TABLE `t` ADD COLUMN `c` VARCHAR(10)";

        assertThat(executor.executeIdempotentCreateWithCharsetFallback(
                "ALTER TABLE `t` ADD COLUMN `c` VARCHAR(10) CHARACTER SET utf8mb4"
                        + " COLLATE utf8mb4_0900_ai_ci", () -> plain)).isTrue();

        InOrder order = Mockito.inOrder(st);
        order.verify(st).execute(Mockito.contains("CHARACTER SET"));
        order.verify(st).execute(plain);
    }

    @Test
    void anUnrelatedFailureIsNotSwallowed() {
        assertThat(StructureSyncService.isUnknownCharset(
                new SQLException("Duplicate column name 'x'", "42S21", 1060))).isFalse();
        assertThat(StructureSyncService.isUnknownCharset(
                new SQLException("permission denied", "42000", 1044))).isFalse();
    }
}
