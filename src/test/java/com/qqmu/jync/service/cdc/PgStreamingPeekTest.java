package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** PG 14+ 的大事务流式解码选项只加在原生 PG 分支，openGauss 保持原语句。 */
class PgStreamingPeekTest {

    @Test
    void postgresStreamingAddsTheOptionAndOpenGaussKeepsThePlainPeek() {
        String streaming = PgLogicalDialect.POSTGRES.peekChangesSql(true);
        assertThat(streaming).contains("'streaming', 'on'");
        assertThat(PgLogicalDialect.POSTGRES.peekChangesSql(false))
                .doesNotContain("streaming");
        assertThat(PgLogicalDialect.OPENGAUSS.peekChangesSql(true))
                .isEqualTo(PgLogicalDialect.OPENGAUSS.peekChangesSql());
    }
}
