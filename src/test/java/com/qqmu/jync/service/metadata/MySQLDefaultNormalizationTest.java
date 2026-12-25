package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Driver differences in MySQL-family default metadata: raw (Connector/J/OceanBase) vs quoted (MariaDB). */
class MySQLDefaultNormalizationTest {

    @Test
    void mysqlQuotedLiteralsDecodeDoubledQuotesAndBackslashEscapes() {
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("'hello'")).isEqualTo("hello");
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("'it''s'")).isEqualTo("it's");
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("'''abc'''")).isEqualTo("'abc'");
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("''")).isEmpty();
        // MariaDB returns SQL-escaped literals; decoding first prevents double escaping.
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("'a\\\\b'")).isEqualTo("a\\b");
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("'x\\ny'")).isEqualTo("x\ny");
    }

    @Test
    void nonLiteralExpressionsAreNotParsedAsStringLiterals() {
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("concat('a','b')")).isNull();
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral("'unterminated")).isNull();
        assertThat(MySQLMetadataReader.parseMySqlQuotedLiteral(null)).isNull();
    }
}
