package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;

import org.junit.jupiter.api.Test;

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
    void anUnrelatedFailureIsNotSwallowed() {
        assertThat(StructureSyncService.isUnknownCharset(
                new SQLException("Duplicate column name 'x'", "42S21", 1060))).isFalse();
        assertThat(StructureSyncService.isUnknownCharset(
                new SQLException("permission denied", "42000", 1044))).isFalse();
    }
}
