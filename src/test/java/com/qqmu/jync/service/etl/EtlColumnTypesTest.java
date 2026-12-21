package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;

import org.junit.jupiter.api.Test;

/** Type families, precheck compatibility and the narrow safe-conversion rules. */
class EtlColumnTypesTest {

    @Test
    void sameFamilyTypesAreCompatibleAcrossVendorNames() {
        assertThat(EtlColumnTypes.compatible(Types.INTEGER, "INT",
                Types.BIGINT, "BIGINT")).isTrue();
        assertThat(EtlColumnTypes.compatible(Types.VARCHAR, "VARCHAR2",
                Types.NVARCHAR, "NVARCHAR")).isTrue();
        assertThat(EtlColumnTypes.compatible(Types.DATE, "DATE",
                Types.TIMESTAMP, "TIMESTAMP")).isTrue();
        assertThat(EtlColumnTypes.compatible(Types.INTEGER, "INT",
                Types.BOOLEAN, "BOOLEAN")).isTrue();
        // MySQL YEAR reports JDBC DATE but holds an integer.
        assertThat(EtlColumnTypes.kind(Types.DATE, "YEAR"))
                .isEqualTo(EtlColumnTypes.Kind.NUMBER);
    }

    @Test
    void textDateFormatAndNumberTargetsAreReportedAsMismatched() {
        assertThat(EtlColumnTypes.compatible(Types.VARCHAR, "VARCHAR",
                Types.DATE, "DATE")).isFalse();
        assertThat(EtlColumnTypes.compatible(Types.VARCHAR, "VARCHAR",
                Types.INTEGER, "INTEGER")).isFalse();
        assertThat(EtlColumnTypes.compatible(Types.DATE, "DATE",
                Types.INTEGER, "INTEGER")).isFalse();
        assertThat(EtlColumnTypes.compatible(Types.BINARY, "VARBINARY",
                Types.VARCHAR, "VARCHAR")).isFalse();
    }

    @Test
    void aPlainDecimalTextConvertsExactlyToANumber() {
        Object converted = EtlColumnTypes.convert(" 12.50 ", EtlColumnTypes.Kind.NUMBER,
                Types.NUMERIC, "NUMERIC");

        assertThat(converted).isEqualTo(new BigDecimal("12.50"));
        // Arbitrary text is not an implicit number.
        assertThat(EtlColumnTypes.convert("12a", EtlColumnTypes.Kind.NUMBER,
                Types.INTEGER, "INTEGER")).isEqualTo("12a");
    }

    @Test
    void standardIsoTextConvertsToTemporalValues() {
        assertThat(EtlColumnTypes.convert("2026-01-02", EtlColumnTypes.Kind.TEMPORAL,
                Types.DATE, "DATE")).isEqualTo(LocalDate.of(2026, 1, 2));
        assertThat(EtlColumnTypes.convert("2026-01-02 03:04:05.123",
                EtlColumnTypes.Kind.TEMPORAL, Types.TIMESTAMP, "TIMESTAMP"))
                .isEqualTo(LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123_000_000));
        // Non-ISO text is left to the database instead of being guessed.
        assertThat(EtlColumnTypes.convert("2026/01/02", EtlColumnTypes.Kind.TEMPORAL,
                Types.DATE, "DATE")).isEqualTo("2026/01/02");
    }

    @Test
    void booleanAndZeroOneConvertOnlyForTheSupportedDirections() {
        assertThat(EtlColumnTypes.convert(true, EtlColumnTypes.Kind.NUMBER,
                Types.INTEGER, "INTEGER")).isEqualTo(1);
        assertThat(EtlColumnTypes.convert(0, EtlColumnTypes.Kind.BOOLEAN,
                Types.BOOLEAN, "BOOLEAN")).isEqualTo(false);
        assertThat(EtlColumnTypes.convert(1L, EtlColumnTypes.Kind.BOOLEAN,
                Types.BOOLEAN, "BOOLEAN")).isEqualTo(true);
        // 2..127 are real status values in a MySQL TINYINT(1) target; never collapse them.
        assertThat(EtlColumnTypes.convert(5, EtlColumnTypes.Kind.BOOLEAN,
                Types.BIT, "BIT")).isEqualTo(5);
        assertThat(EtlColumnTypes.convert("1", EtlColumnTypes.Kind.BOOLEAN,
                Types.BOOLEAN, "BOOLEAN")).isEqualTo("1");
    }

    @Test
    void binaryAndBitStringSourcesAreNotSilentlyConvertedToNumbersOrBooleans() {
        EtlSourceColumn binary = new EtlSourceColumn("payload", Types.VARBINARY,
                "VARBINARY", 8, 0, true);
        assertThat(EtlColumnTypes.supportsConversion(binary,
                new EtlTargetColumn("payload", Types.INTEGER, "INTEGER", 10, 0))).isFalse();
        assertThat(EtlColumnTypes.supportsConversion(binary,
                new EtlTargetColumn("payload", Types.BOOLEAN, "BOOLEAN", 1, 0))).isFalse();
        // Bit strings wider than one bit are not Booleans.
        assertThat(EtlColumnTypes.kind(Types.BIT, "BIT(4)"))
                .isEqualTo(EtlColumnTypes.Kind.OTHER);
        assertThat(EtlColumnTypes.kind(Types.VARBINARY, "BIT VARYING"))
                .isEqualTo(EtlColumnTypes.Kind.OTHER);
        assertThat(EtlColumnTypes.kind(Types.BIT, "BIT(1)"))
                .isEqualTo(EtlColumnTypes.Kind.BOOLEAN);
    }

    @Test
    void diagnosticsNameTheObviousProblemWithoutRejectingValues() {
        EtlTargetColumn date = new EtlTargetColumn("birth", Types.DATE, "DATE", 10, 0);
        EtlTargetColumn number = new EtlTargetColumn("amount", Types.INTEGER, "INTEGER", 10, 0);
        EtlTargetColumn text = new EtlTargetColumn("name", Types.VARCHAR, "VARCHAR", 3, 0);

        assertThat(EtlColumnTypes.problem("2026/01/02", date).key())
                .isEqualTo("etl.diag.dateFormat");
        assertThat(EtlColumnTypes.problem("abc", date).key())
                .isEqualTo("etl.diag.dateFormat");
        assertThat(EtlColumnTypes.problem("abc", number).key())
                .isEqualTo("etl.diag.notNumber");
        assertThat(EtlColumnTypes.problem("9999999999", number).key())
                .isEqualTo("etl.diag.integerRange");
        assertThat(EtlColumnTypes.problem("abcd", text).key())
                .isEqualTo("etl.diag.textTooLong");
        assertThat(EtlColumnTypes.problem("abcd", text).arg()).isEqualTo("3");
    }
}
