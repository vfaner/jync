package com.qqmu.jync.service.bulk;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class CsvRowsTest {

    @Test
    void parsesQuotesCommasNewlinesAndBom() throws Exception {
        String csv = "﻿name,type,description\n"
                + "\"my,db\",MYSQL,\"line1\nline2\"\n"
                + "plain,POSTGRESQL,\"quote \"\" inside\"\n";
        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(
                csv.getBytes(StandardCharsets.UTF_8)));

        assertThat(rows.headers()).containsExactly("name", "type", "description");
        assertThat(rows.rows()).hasSize(2);
        assertThat(rows.rows().get(0).get("name")).isEqualTo("my,db");
        assertThat(rows.rows().get(0).get("description")).isEqualTo("line1\nline2");
        assertThat(rows.rows().get(1).get("description")).isEqualTo("quote \" inside");
        assertThat(rows.rows().get(1).line()).isEqualTo(3);
    }

    @Test
    void gbkCsvFromChineseExcelDecodesInsteadOfTurningIntoReplacementChars() throws Exception {
        // Excel's "Save as CSV (comma delimited)" on a Chinese Windows locale writes GBK,
        // not UTF-8; strict UTF-8 decoding fails on the first Chinese char, and silently
        // replacing it would corrupt every name and password in the file.
        String csv = "name,type,description\n中文库,MYSQL,说明文字\n";
        byte[] gbk = csv.getBytes(java.nio.charset.Charset.forName("GBK"));
        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(gbk));

        assertThat(rows.headers()).containsExactly("name", "type", "description");
        assertThat(rows.rows().get(0).get("name")).isEqualTo("中文库");
        assertThat(rows.rows().get(0).get("description")).isEqualTo("说明文字");
    }

    @Test
    void utf16BomCsvDecodesToo() throws Exception {
        String csv = "name,type\nn1,MYSQL\n";
        byte[] utf16 = csv.getBytes(StandardCharsets.UTF_16LE);
        byte[] withBom = new byte[utf16.length + 2];
        withBom[0] = (byte) 0xFF;
        withBom[1] = (byte) 0xFE;
        System.arraycopy(utf16, 0, withBom, 2, utf16.length);

        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(withBom));

        assertThat(rows.rows().get(0).get("name")).isEqualTo("n1");
    }

    @Test
    void theDataRowCapIsEnforcedWhileReading() {
        StringBuilder csv = new StringBuilder("name,type\n");
        for (int i = 0; i < 6; i++) {
            csv.append("p").append(i).append(",MYSQL\n");
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> CsvRows.parse(new ByteArrayInputStream(
                        csv.toString().getBytes(StandardCharsets.UTF_8)), 5))
                .isInstanceOf(java.io.IOException.class)
                .hasMessage("error.csv.tooManyRows");
    }

    @Test
    void headerAndCommentRowsDoNotCountTowardsTheCap() throws Exception {
        // The first record is always the header; comment rows sit between data rows.
        String csv = "name,type\n# note\na,MYSQL\n# another\nb,MYSQL\n";
        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(
                csv.getBytes(StandardCharsets.UTF_8)), 2);
        assertThat(rows.rows()).hasSize(2);
    }

    @Test
    void skipsEmptyRecords() throws Exception {
        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(
                "a,b\n\n1,2\n".getBytes(StandardCharsets.UTF_8)));
        assertThat(rows.rows()).singleElement()
                .satisfies(row -> assertThat(row.get("a")).isEqualTo("1"));
    }

    @Test
    void skipsOnlyTheHashSpaceCommentRow() throws Exception {
        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(
                ("name,type\n"
                 + "# demo-src,MYSQL\n"
                 + "#demo-src,ORACLE\n"
                 + "real-src,POSTGRESQL\n").getBytes(StandardCharsets.UTF_8)));

        // "# " is the template comment marker; "#demo-src" is a legitimate name and must
        // import instead of disappearing without a row error.
        assertThat(rows.rows()).extracting(row -> row.get("name"))
                .containsExactly("#demo-src", "real-src");
    }

    @Test
    void mapHeadersRewritesKeysForLocalizedTemplates() throws Exception {
        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(
                "名称,类型\ndemo,MYSQL\n".getBytes(StandardCharsets.UTF_8)))
                .mapHeaders(header -> "名称".equals(header) ? "name"
                        : "类型".equals(header) ? "type" : header);

        assertThat(rows.headers()).containsExactly("name", "type");
        assertThat(rows.rows().get(0).get("name")).isEqualTo("demo");
    }
}
