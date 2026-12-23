package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/** CSV 渲染规则：NULL 与空串可区分、引号/换行安全、bytea 走 \x hex。 */
class PgCopyRendererTest {

    private static final List<String> ORDER = List.of("a", "b", "c", "d", "e");
    private static final Map<String, Integer> TYPES = Map.of(
            "a", Types.INTEGER, "b", Types.VARCHAR, "c", Types.VARBINARY,
            "d", Types.BOOLEAN, "e", Types.TIMESTAMP);

    private static String render(Map<String, Object> row) {
        return new String(PgCopyRenderer.renderRow(row, ORDER, TYPES), StandardCharsets.UTF_8);
    }

    @Test
    void nullIsEmptyUnquotedAndEmptyStringIsQuoted() {
        assertThat(render(Map.of("a", 1, "c", new byte[0], "d", true,
                        "e", java.sql.Timestamp.valueOf("2026-12-11 01:02:03"))))
                .startsWith("1,,");
        assertThat(render(Map.of("a", 1, "b", "", "c", new byte[0], "d", false,
                        "e", java.sql.Timestamp.valueOf("2026-12-11 01:02:03"))))
                .contains(",\"\",");
    }

    @Test
    void quotesNewlinesAndCommasStayInsideOneField() {
        String line = render(Map.of("a", 1, "b", "he said \"hi\",\nnext", "c", new byte[0],
                "d", true, "e", java.sql.Timestamp.valueOf("2026-12-11 01:02:03")));
        assertThat(line).contains("\"he said \"\"hi\"\",\nnext\"");
        assertThat(line.trim().split(",", -1)).hasSizeGreaterThanOrEqualTo(5);
    }

    @Test
    void timestamptzTargetReceivesAnInstantWithOffset() {
        java.sql.Timestamp ts = java.sql.Timestamp.from(
                java.time.Instant.parse("2026-12-11T01:02:03Z"));
        String line = new String(PgCopyRenderer.renderRow(Map.of("v", ts),
                List.of("v"), Map.of("v", Types.TIMESTAMP_WITH_TIMEZONE)),
                StandardCharsets.UTF_8);
        assertThat(line.trim()).endsWith("Z");
        assertThat(java.time.Instant.parse(line.trim()))
                .isEqualTo(java.time.Instant.parse("2026-12-11T01:02:03Z"));
    }

    @Test
    void booleanAndNumericCellsFollowTargetTypeConversions() {
        String boolToNumber = new String(PgCopyRenderer.renderRow(
                Map.of("v", true), List.of("v"), Map.of("v", Types.SMALLINT)),
                StandardCharsets.UTF_8);
        assertThat(boolToNumber.trim()).isEqualTo("1");
        String numberToBool = new String(PgCopyRenderer.renderRow(
                Map.of("v", 5), List.of("v"), Map.of("v", Types.BOOLEAN)),
                StandardCharsets.UTF_8);
        assertThat(numberToBool.trim()).isEqualTo("true");
    }

    @Test
    void mysqlBitBytesBoundToANumericTargetGoOutAsTheNumber() {
        // MySQL BIT(n>1) is read as a big-endian byte[] and the metadata maps the target
        // column to an integer; COPY has no bind conversion, so the renderer must emit the
        // decimal. The hex form made every COPY segment of such a table fail on the target.
        String line = new String(PgCopyRenderer.renderRow(Map.of("v", new byte[]{0x05}),
                List.of("v"), Map.of("v", Types.SMALLINT)), StandardCharsets.UTF_8);
        assertThat(line.trim()).isEqualTo("5");
    }

    @Test
    void byteaGoesOutAsHexAndTemporalsAsIsoText() {
        String line = render(Map.of("a", 7, "b", "x", "c", new byte[]{0x0A, (byte) 0xFF},
                "d", false, "e", java.sql.Timestamp.valueOf("2026-12-11 01:02:03.456")));
        assertThat(line).contains("\\x0aff");
        assertThat(line).contains("2026-12-11 01:02:03.456");
        assertThat(line).contains(",false,");
    }

    @Test
    void plainTextStaysUnquotedAndOnlyGrammarRequiringFieldsAreQuoted() {
        java.sql.Timestamp ts = java.sql.Timestamp.valueOf("2026-12-11 01:02:03");
        // Bare text saves bytes on every COPY baseline; the CSV reader takes it literally.
        assertThat(render(Map.of("a", 1, "b", "plain text", "c", new byte[0], "d", true,
                "e", ts))).startsWith("1,plain text,");
        // Edge whitespace must not be trimmed, so it keeps its quotes.
        assertThat(render(Map.of("a", 1, "b", " padded ", "c", new byte[0], "d", true,
                "e", ts))).contains(",\" padded \",");
        // A lone \. line would terminate COPY as its end-of-data marker.
        assertThat(render(Map.of("a", 1, "b", "\\.", "c", new byte[0], "d", true,
                "e", ts))).contains(",\"\\.\",");
        // An ordinary backslash is literal in CSV and stays unquoted.
        assertThat(render(Map.of("a", 1, "b", "a\\b", "c", new byte[0], "d", true,
                "e", ts))).contains(",a\\b,");
    }

    @Test
    void reusableBuilderReturnsTheExactUtf8ByteCount() {
        StringBuilder line = new StringBuilder();
        Integer[] types = {Types.INTEGER, Types.VARCHAR};
        Map<String, Object> row = Map.of("a", 1, "b", "中,\"x\"");
        long bytes = PgCopyRenderer.renderRow(row, List.of("a", "b"), types, line);
        assertThat(bytes).isEqualTo(line.toString().getBytes(StandardCharsets.UTF_8).length);
        assertThat(line.toString()).isEqualTo("1,\"中,\"\"x\"\"\"\n");
    }

    @Test
    void aTargetSpellingThatDiffersOnlyInCaseStillReadsTheSourceRow() {
        // Vastbase lower-cases quoted target columns, so the COPY column list can differ in
        // case from the ResultSet-keyed row map while the values are still the same columns.
        String line = new String(PgCopyRenderer.renderRow(
                Map.of("ID", 7, "NAME", "widget"), List.of("id", "name"),
                Map.of("id", Types.INTEGER, "name", Types.VARCHAR)),
                StandardCharsets.UTF_8);
        assertThat(line).isEqualTo("7,widget\n");
    }

    @Test
    void aStreamedLobValueFailsInsteadOfWritingItsObjectIdentity() {
        // The COPY gate excludes tables whose values can stream; if a plan/value mismatch
        // ever slips through, fail the segment rather than write "OneShotLobValue@1a2b"
        // into a text column.
        Map<String, Object> row = Map.of("a", 1, "b",
                com.qqmu.jync.service.lob.LobValues.text("large"),
                "c", new byte[0], "d", true,
                "e", java.sql.Timestamp.valueOf("2026-12-11 01:02:03"));
        org.assertj.core.api.Assertions
                .assertThatThrownBy(() -> PgCopyRenderer.renderRow(row, ORDER, TYPES))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("streamed LOB");
    }
}
