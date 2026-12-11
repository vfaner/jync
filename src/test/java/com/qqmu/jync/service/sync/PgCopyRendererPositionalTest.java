package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.Test;

/** ETL 变体：位置值 + 并行 JDBC 类型，规则与命名变体一致。 */
class PgCopyRendererPositionalTest {

    @Test
    void positionalValuesFollowTheSameCsvRules() {
        byte[] line = PgCopyRenderer.renderRow(
                new Object[]{7, "a,b\"c", new byte[]{(byte) 0xDE, 0x01}, null, Boolean.TRUE},
                List.of(Types.INTEGER, Types.VARCHAR, Types.VARBINARY, Types.VARCHAR,
                        Types.BOOLEAN));
        String text = new String(line, StandardCharsets.UTF_8);
        assertThat(text).isEqualTo("7,\"a,b\"\"c\",\\xde01,,true\n");
    }
}
