package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class PgCopyBinaryRendererTest {

    @Test
    void rendersSupportedTypesAndNullEmptyFields() throws Exception {
        List<Integer> pkTypes = List.of(Types.BIGINT, Types.VARCHAR, Types.NUMERIC,
                Types.TIMESTAMP, Types.DATE);
        Object[] pkRow = {
                42L, "", new BigDecimal("-123.45"),
                Timestamp.valueOf("2026-01-02 03:04:05.123456"),
                Date.valueOf("2026-02-03")
        };
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(PgCopyBinaryRenderer.HEADER, 0, PgCopyBinaryRenderer.HEADER.length);
        long bytes = PgCopyBinaryRenderer.writeRow(out, pkRow, pkTypes);
        out.write(PgCopyBinaryRenderer.TRAILER, 0, PgCopyBinaryRenderer.TRAILER.length);
        byte[] stream = out.toByteArray();

        PgCopyBinaryTracker tracker = new PgCopyBinaryTracker(pkTypes,
                List.of("int8", "text", "numeric", "timestamp", "date"));
        tracker.feed(stream, stream.length);
        tracker.finish();
        assertThat(tracker.rows()).isEqualTo(1);
        assertThat(tracker.lastPk()).containsExactly(42L, "", new BigDecimal("-123.45"),
                Timestamp.valueOf("2026-01-02 03:04:05.123456"), Date.valueOf("2026-02-03"));
        assertThat(stream[0]).isEqualTo((byte) 'P');
        assertThat(stream[stream.length - 2]).isEqualTo((byte) 0xff);
        assertThat(stream[stream.length - 1]).isEqualTo((byte) 0xff);
        assertThat(bytes).isGreaterThan(0L);

        List<Integer> allTypes = List.of(Types.BIGINT, Types.VARCHAR, Types.VARCHAR,
                Types.NUMERIC, Types.TIMESTAMP, Types.DATE, Types.BOOLEAN,
                Types.VARBINARY);
        Object[] rowWithNull = {
                42L, "", null, new BigDecimal("-123.45"),
                Timestamp.valueOf("2026-01-02 03:04:05.123456"),
                Date.valueOf("2026-02-03"), true, new byte[]{0, 1, (byte) 0xff}
        };
        ByteArrayOutputStream withNull = new ByteArrayOutputStream();
        assertThat(PgCopyBinaryRenderer.writeRow(withNull, rowWithNull, allTypes))
                .isGreaterThan(0L);
        // The null field is encoded as a -1 int32 length somewhere after the tuple header.
        byte[] encoded = withNull.toByteArray();
        boolean sawNullField = false;
        for (int i = 0; i + 3 < encoded.length; i++) {
            if (encoded[i] == (byte) 0xff && encoded[i + 1] == (byte) 0xff
                    && encoded[i + 2] == (byte) 0xff && encoded[i + 3] == (byte) 0xff) {
                sawNullField = true;
                break;
            }
        }
        assertThat(sawNullField).isTrue();

        ByteArrayOutputStream mapOut = new ByteArrayOutputStream();
        long mapBytes = PgCopyBinaryRenderer.writeRow(mapOut,
                Map.of("id", 1L, "name", "x"), List.of("id", "name"),
                new Integer[]{Types.BIGINT, Types.VARCHAR});
        assertThat(mapBytes).isEqualTo(mapOut.size());
    }

    @Test
    void aTargetSpellingThatDiffersOnlyInCaseResolvesTheSourceRow() throws Exception {
        Integer[] types = {Types.BIGINT, Types.VARCHAR};
        String[] names = {"int8", "text"};
        ByteArrayOutputStream exact = new ByteArrayOutputStream();
        PgCopyBinaryRenderer.writeRow(exact, Map.of("id", 1L, "name", "x"),
                List.of("id", "name"), types, names);
        ByteArrayOutputStream mixed = new ByteArrayOutputStream();
        PgCopyBinaryRenderer.writeRow(mixed, Map.of("ID", 1L, "NAME", "x"),
                List.of("id", "name"), types, names);
        assertThat(mixed.toByteArray()).isEqualTo(exact.toByteArray());
    }

    @Test
    void booleanStringsAndByteArraysUseTheirRealTruthValue() throws Exception {
        byte[] encoded = PgCopyBinaryRenderer.renderRow(
                new Object[]{"1", "t", "0", "false", new byte[]{0, 1}},
                List.of(Types.BOOLEAN, Types.BIT, Types.BOOLEAN, Types.BIT, Types.BOOLEAN));
        assertThat(encoded).containsExactly(
                0, 5,
                0, 0, 0, 1, 1,
                0, 0, 0, 1, 1,
                0, 0, 0, 1, 0,
                0, 0, 0, 1, 0,
                0, 0, 0, 1, 1);
    }

    @Test
    void rendersCommonPostgresArrays() throws Exception {
        List<Integer> types = List.of(Types.ARRAY, Types.ARRAY, Types.ARRAY, Types.ARRAY);
        List<String> names = java.util.Arrays.asList("_int4", "_text", "_bool", "_uuid");
        Object[] row = {
                "{1,NULL,3}",
                "{a,\"b,c\",NULL}",
                "{t,f}",
                "{\"123e4567-e89b-12d3-a456-426614174000\"}"
        };
        byte[] encoded = PgCopyBinaryRenderer.renderRow(row, types, names);
        // Tuple header (int16 field count) + lengths; verify the int4 array payload structure.
        byte[] expectedInt4Prefix = {
                0, 4,                         // four fields in the tuple
                0, 0, 0, 40,                  // int4[] field length
                0, 0, 0, 1,                   // ndim = 1
                0, 0, 0, 1,                   // hasNull = 1
                0, 0, 0, 23,                  // element OID int4
                0, 0, 0, 3,                   // dimension length = 3
                0, 0, 0, 1,                   // lower bound = 1
                0, 0, 0, 4, 0, 0, 0, 1,       // 1
                (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, // NULL
                0, 0, 0, 4, 0, 0, 0, 3        // 3
        };
        assertThat(java.util.Arrays.copyOf(encoded, expectedInt4Prefix.length))
                .containsExactly(expectedInt4Prefix);
    }

    @Test
    void numericEncodingMatchesExpectedGroups() throws Exception {
        byte[] zero = PgCopyBinaryRenderer.encodeNumeric(BigDecimal.ZERO);
        assertThat(zero).containsExactly(0, 0, 0, 0, 0, 0, 0, 0);

        byte[] value = PgCopyBinaryRenderer.encodeNumeric(new BigDecimal("-123.45"));
        // ndigits=2, weight=0, sign=negative(0x4000), dscale=2, digits [123, 4500]
        assertThat(value).containsExactly(0, 2, 0, 0, 0x40, 0, 0, 2,
                0, 123, 0x11, (byte) 0x94);
    }

    @Test
    void supportsOnlyDocumentedTypes() {
        assertThat(PgCopyBinaryRenderer.supports(Types.BIGINT)).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.VARCHAR)).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.NUMERIC)).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.TIMESTAMP_WITH_TIMEZONE)).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.TIME)).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.TIME_WITH_TIMEZONE)).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.CLOB)).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(null)).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(Types.OTHER, "uuid")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.OTHER, "JSONB")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.OTHER, "json")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.OTHER, "xml")).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(Types.OTHER, null)).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(Types.BIT, "bool")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.BIT, "bit(4)")).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(Types.BIT, "varbit")).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "_int4")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "text[]")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "_timestamptz")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "_json")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "_jsonb")).isTrue();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "_unknown")).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, null)).isFalse();
        // H2/multi-dim array spellings must stay on the batched writer, never binary COPY.
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "INTEGER ARRAY")).isFalse();
        assertThat(PgCopyBinaryRenderer.supports(Types.ARRAY, "INTEGER ARRAY ARRAY")).isFalse();
        assertThatThrownBy(() -> PgCopyBinaryRenderer.renderRow(
                new Object[]{"{{1,2},{3,NULL}}"},
                List.of(Types.ARRAY), List.of("_int4")))
                .hasMessageContaining("multi-dimensional arrays are not supported");
    }

    @Test
    void numericSpecialValuesAndTemporalInfinityUsePostgresWireEncoding() throws Exception {
        assertThat(PgCopyBinaryRenderer.specialNumeric("NaN"))
                .containsExactly(0, 0, 0, 0, (byte) 0xC0, 0, 0, 0);
        assertThat(PgCopyBinaryRenderer.specialNumeric("Infinity"))
                .containsExactly(0, 0, 0, 0, (byte) 0xD0, 0, 0, 0x20);
        assertThat(PgCopyBinaryRenderer.specialNumeric("-Infinity"))
                .containsExactly(0, 0, 0, 0, (byte) 0xF0, 0, 0, 0x20);
        assertThat(PgCopyBinaryRenderer.specialNumeric("+Inf")).isNotNull();
        assertThat(PgCopyBinaryRenderer.specialNumeric("12.5")).isNull();

        byte[] temporal = PgCopyBinaryRenderer.renderRow(
                new Object[]{"infinity", "-infinity", "infinity"},
                List.of(Types.DATE, Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE));
        assertThat(temporal).containsExactly(
                0, 3,
                0, 0, 0, 4, 0x7f, (byte) 0xff, (byte) 0xff, (byte) 0xff,
                0, 0, 0, 8, (byte) 0x80, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 8, 0x7f, (byte) 0xff, (byte) 0xff, (byte) 0xff,
                (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff);

        byte[] specials = PgCopyBinaryRenderer.renderRow(
                new Object[]{"{NaN,Infinity,-Infinity}"},
                List.of(Types.ARRAY), List.of("_numeric"));
        assertThat(specials).isNotEmpty();

        byte[] jsonArrays = PgCopyBinaryRenderer.renderRow(
                new Object[]{"{\"{\\\"a\\\":1}\",NULL}", "{\"{\\\"b\\\":[1,2]}\",\"\"}"},
                List.of(Types.ARRAY, Types.ARRAY), List.of("_json", "_jsonb"));
        assertThat(jsonArrays).isNotEmpty();
    }

    @Test
    void textArrayDistinguishesEmptyStringFromNullAndQuotedNull() throws Exception {
        byte[] row = PgCopyBinaryRenderer.renderRow(
                new Object[]{"{\"\",NULL,\"NULL\"}"},
                List.of(Types.ARRAY), List.of("_text"));
        assertThat(row).containsExactly(
                0, 1,
                0, 0, 0, 36,
                0, 0, 0, 1,
                0, 0, 0, 1,
                0, 0, 0, 25,
                0, 0, 0, 3,
                0, 0, 0, 1,
                0, 0, 0, 0,
                (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff,
                0, 0, 0, 4, 'N', 'U', 'L', 'L');

        assertThat(PgCopyBinaryRenderer.renderRow(
                new Object[]{"{ NULL }"}, List.of(Types.ARRAY), List.of("_text")))
                .isEqualTo(PgCopyBinaryRenderer.renderRow(
                        new Object[]{"{NULL}"}, List.of(Types.ARRAY), List.of("_text")));
    }

    @Test
    void targetTypeNamesSelectTheCorrectWireFormat() throws Exception {
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.LONGVARCHAR, "jsonb"))
                .isEqualTo(Types.OTHER);
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.VARCHAR, "json"))
                .isEqualTo(Types.OTHER);
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.VARCHAR, "uuid"))
                .isEqualTo(Types.OTHER);
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.VARCHAR, "text"))
                .isEqualTo(Types.VARCHAR);
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.OTHER, "_int4"))
                .isEqualTo(Types.ARRAY);
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.OTHER, "timestamp[]"))
                .isEqualTo(Types.ARRAY);
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.OTHER, "timetz"))
                .isEqualTo(Types.TIME_WITH_TIMEZONE);
        assertThat(PgCopyBinaryRenderer.targetJdbcType(Types.OTHER, "timestamptz"))
                .isEqualTo(Types.TIMESTAMP_WITH_TIMEZONE);

        int jsonbType = PgCopyBinaryRenderer.targetJdbcType(Types.LONGVARCHAR, "jsonb");
        byte[] jsonb = PgCopyBinaryRenderer.renderRow(new Object[]{"{\"a\":1}"},
                List.of(jsonbType), List.of("jsonb"));
        assertThat(jsonb[6]).isEqualTo((byte) 1);
        assertThat(jsonb[7]).isEqualTo((byte) '{');
        int jsonType = PgCopyBinaryRenderer.targetJdbcType(Types.LONGVARCHAR, "json");
        byte[] json = PgCopyBinaryRenderer.renderRow(new Object[]{"{\"a\":1}"},
                List.of(jsonType), List.of("json"));
        assertThat(json[6]).isEqualTo((byte) '{');

        // openGauss reports DATE[] as _timestamp and renders dates as timestamps; the array
        // encoders accept both date-only and timestamp-form tokens.
        assertThat(PgCopyBinaryRenderer.renderRow(new Object[]{"{2026-01-02}"},
                List.of(Types.ARRAY), List.of("_timestamp"))).isNotEmpty();
        assertThat(PgCopyBinaryRenderer.renderRow(new Object[]{"{2026-01-02 00:00:00}"},
                List.of(Types.ARRAY), List.of("_date"))).isNotEmpty();
    }

    @Test
    void rendersUuidJsonAndTimeTypes() throws Exception {
        List<Integer> types = List.of(Types.OTHER, Types.OTHER, Types.OTHER, Types.TIME,
                Types.TIME_WITH_TIMEZONE, Types.TIMESTAMP_WITH_TIMEZONE);
        List<String> names = java.util.Arrays.asList("uuid", "json", "jsonb", null, null, null);
        Object[] row = {
                "123e4567-e89b-12d3-a456-426614174000",
                "{\"a\":1}",
                "{\"b\":[1,2]}",
                "03:04:05.123456",
                "03:04:05+08:00",
                Timestamp.from(java.time.Instant.parse("2026-01-02T03:04:05Z"))
        };
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(PgCopyBinaryRenderer.HEADER, 0, PgCopyBinaryRenderer.HEADER.length);
        PgCopyBinaryRenderer.writeRow(out, row, types, names);
        out.write(PgCopyBinaryRenderer.TRAILER, 0, PgCopyBinaryRenderer.TRAILER.length);
        byte[] stream = out.toByteArray();
        PgCopyBinaryTracker tracker = new PgCopyBinaryTracker(List.of(Types.OTHER),
                List.of("uuid"));
        tracker.feed(stream, stream.length);
        tracker.finish();
        assertThat(tracker.rows()).isEqualTo(1);
        assertThat(tracker.lastPk()).containsExactly("123e4567-e89b-12d3-a456-426614174000");
    }
}
