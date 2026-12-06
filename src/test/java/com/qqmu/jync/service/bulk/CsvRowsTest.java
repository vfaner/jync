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
    void skipsEmptyRecords() throws Exception {
        CsvRows rows = CsvRows.parse(new ByteArrayInputStream(
                "a,b\n\n1,2\n".getBytes(StandardCharsets.UTF_8)));
        assertThat(rows.rows()).singleElement()
                .satisfies(row -> assertThat(row.get("a")).isEqualTo("1"));
    }
}
