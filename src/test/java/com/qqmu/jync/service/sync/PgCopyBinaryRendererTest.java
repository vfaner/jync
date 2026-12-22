package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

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
