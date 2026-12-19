package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

/** pgoutput carries data fields in the source database encoding, not UTF-8. */
class PgEncodingCharsetTest {

    @Test
    void postgresEncodingNamesMapToJavaCharsets() {
        assertThat(PgLogicalCdcConsumer.pgCharset("UTF8")).isEqualTo(StandardCharsets.UTF_8);
        assertThat(PgLogicalCdcConsumer.pgCharset("SQL_ASCII"))
                .isEqualTo(StandardCharsets.ISO_8859_1);
        assertThat(PgLogicalCdcConsumer.pgCharset("EUC_CN"))
                .isEqualTo(Charset.forName("GB2312"));
        assertThat(PgLogicalCdcConsumer.pgCharset("LATIN1"))
                .isEqualTo(StandardCharsets.ISO_8859_1);
        assertThat(PgLogicalCdcConsumer.pgCharset("LATIN5"))
                .isEqualTo(Charset.forName("ISO-8859-9"));
        assertThat(PgLogicalCdcConsumer.pgCharset("GB18030"))
                .isEqualTo(Charset.forName("GB18030"));
        assertThat(PgLogicalCdcConsumer.pgCharset("WIN1251"))
                .isEqualTo(Charset.forName("windows-1251"));
        assertThat(PgLogicalCdcConsumer.pgCharset("WIN1250"))
                .isEqualTo(Charset.forName("windows-1250"));
        assertThat(PgLogicalCdcConsumer.pgCharset("KOI8U"))
                .isEqualTo(Charset.forName("KOI8-U"));
        assertThat(PgLogicalCdcConsumer.pgCharset("UHC"))
                .isEqualTo(Charset.forName("x-windows-949"));
        assertThat(PgLogicalCdcConsumer.pgCharset("WIN866"))
                .isEqualTo(Charset.forName("IBM866"));
    }
}
