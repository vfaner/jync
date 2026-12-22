package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PgTestDecodingParserTest {

    private final PgTestDecodingParser parser = new PgTestDecodingParser();

    @Test
    void beginAndCommitLinesParseAsTransactionBoundaries() {
        PgTestDecodingParser.SlotLine start = parser.parse("BEGIN 12345");
        assertThat(start.txStart).isTrue();
        assertThat(start.txEnd).isFalse();
        assertThat(start.xid).isEqualTo(12345L);

        PgTestDecodingParser.SlotLine commit = parser.parse("COMMIT 12345");
        assertThat(commit.txStart).isFalse();
        assertThat(commit.txEnd).isTrue();
        assertThat(commit.xid).isEqualTo(12345L);
    }

    @Test
    void openGaussCommitLineWithCsnSuffixStillEndsTheTransaction() {
        // docker 实测(openGauss 5.0.0):COMMIT 行多一段 " CSN <n>";解析器用行首匹配,
        // 天然忽略。这个用例只钉住该容错,防止将来改成严格正则时回归。
        PgTestDecodingParser.SlotLine commit = parser.parse(
                "COMMIT 13480 (at 2026-10-28 19:59:42.711244+08) CSN 1055");
        assertThat(commit.txStart).isFalse();
        assertThat(commit.txEnd).isTrue();
        assertThat(commit.xid).isEqualTo(13480L);
        // 时间就在括号里,是这条事务的提交时刻 —— 延迟指标唯一的真实来源。
        assertThat(commit.commitMillis).isEqualTo(1_793_188_782_711L);
    }

    @Test
    void vanillaPostgresCommitTimeComesFromTheTimestampOption() {
        // docker 实测(postgres:16, include-timestamp=1):
        //   COMMIT 732 (at 2026-11-02 00:35:38.81995+00)
        PgTestDecodingParser.SlotLine commit = parser.parse(
                "COMMIT 732 (at 2026-11-02 00:35:38.81995+00)");
        assertThat(commit.xid).isEqualTo(732L);
        assertThat(commit.commitMillis).isEqualTo(1_793_579_738_819L);
    }

    @Test
    void aCommitLineWithoutATimestampHasNoCommitTime() {
        PgTestDecodingParser.SlotLine commit = parser.parse("COMMIT 12345");
        assertThat(commit.txEnd).isTrue();
        assertThat(commit.commitMillis).isNull();
    }

    @Test
    void sequenceAndNonRowTableLinesAreIgnorableNotDecodeFailures() {
        // KingbaseES test_decoding emits nextval() activity as "table public.*_seq:" with
        // no row op. It is not a table change Jync mirrors and must be ignored silently:
        // counting it as unsupported or a decode failure caused warning/parse-failure noise.
        PgTestDecodingParser.SlotLine seq =
                parser.parse("table public.trans_process_id_seq:");
        assertThat(seq.change.isSkipped()).isTrue();
        assertThat(seq.change.skip).isEqualTo(PgTestDecodingParser.Skip.IGNORABLE);
        assertThat(seq.change.unsupportedReason).containsIgnoringCase("sequence");

        PgTestDecodingParser.SlotLine noColon =
                parser.parse("table public.trans_process_id_seq");
        assertThat(noColon.change.skip).isEqualTo(PgTestDecodingParser.Skip.IGNORABLE);

        PgTestDecodingParser.SlotLine truncate =
                parser.parse("table public.orders: TRUNCATE: (no-flags)");
        assertThat(truncate.change.isSkipped()).isFalse();
        assertThat(truncate.change.op).isEqualTo(PgTestDecodingParser.Op.TRUNCATE);
        assertThat(truncate.change.truncatedTables).containsExactly("public.orders");
        assertThat(truncate.change.truncateCascade).isFalse();
        assertThat(truncate.change.truncateRestartIdentity).isFalse();
    }

    @Test
    void truncateLineParsesMultipleTablesAndFlags() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.parent, public.\"Child\": TRUNCATE: restart_seqs cascade");
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.TRUNCATE);
        assertThat(line.change.truncatedTables)
                .containsExactly("public.parent", "public.Child");
        assertThat(line.change.truncateCascade).isTrue();
        assertThat(line.change.truncateRestartIdentity).isTrue();
        // A multi-table line cannot be pre-filtered by the single-table quick scan.
        assertThat(PgTestDecodingParser.quickQualifiedTable(
                "table public.parent, public.child: TRUNCATE: (no-flags)")).isNull();
    }

    @Test
    void insertRowParsesColumnAndValuePairs() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.orders: INSERT: id[integer]:1 status[text]:'new' total[numeric]:9.99");
        assertThat(line.txStart).isFalse();
        assertThat(line.txEnd).isFalse();
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.INSERT);
        assertThat(line.change.qualifiedTable).isEqualTo("public.orders");
        assertThat(line.change.row.get("id")).isEqualTo(1);
        assertThat(line.change.row.get("status")).isEqualTo("new");
        assertThat(line.change.row.get("total")).isEqualTo(new java.math.BigDecimal("9.99"));
    }

    /** format_type_be 带 typmod 的类型标签仍要正确强制转换，不能退化为 String。 */
    @Test
    void typmodTypeLabelsStillCoerce() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.orders: INSERT: total[numeric(10,2)]:9.99 "
                        + "ts[timestamp(3) without time zone]:'2026-11-01 12:00:00.123' "
                        + "tz[timestamptz(3)]:'2026-11-01 12:00:00+08'");
        assertThat(line.change.row.get("total")).isEqualTo(new java.math.BigDecimal("9.99"));
        assertThat(line.change.row.get("ts")).isInstanceOf(java.sql.Timestamp.class);
        assertThat(line.change.row.get("tz")).isNotInstanceOf(String.class);
    }

    @Test
    void updateRowSkipsOldKeyAndKeepsNewTuple() {
        // docker 实测(postgres:16,REPLICA IDENTITY FULL):真实的分隔标记是
        // "old-key:" … "new-tuple:",旧实现找的 " : new " 是 PostgreSQL 从不输出的格式。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.og_full: UPDATE: old-key: id[bigint]:1 name[text]:'a'"
                        + " new-tuple: id[bigint]:1 name[text]:'b'");
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.UPDATE);
        assertThat(line.change.row).containsOnlyKeys("id", "name");
        assertThat(line.change.row.get("id")).isEqualTo(1L);
        assertThat(line.change.row.get("name")).isEqualTo("b");
    }

    @Test
    void updateWhoseKeyChangedKeepsTheNewKey() {
        // 主键变更时的真实输出(docker 实测):旧实现把 "old-key: id" 当作列名,
        // 新行里没有真正的主键列 → 目标端 upsert 绑 NULL 主键,重放永远失败直到 strike-out。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.og_pk: UPDATE: old-key: id[bigint]:1"
                        + " new-tuple: id[bigint]:2 name[text]:'a'");
        assertThat(line.change.row).containsOnlyKeys("id", "name");
        assertThat(line.change.row.get("id")).isEqualTo(2L);
        assertThat(line.change.row.get("name")).isEqualTo("a");
    }

    @Test
    void updateSplitsOldAndNewImagePastAnEscapedQuoteInAnEString() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: UPDATE: old-key: id[bigint]:1"
                        + " note[text]:E'a\\' new-tuple: x'"
                        + " new-tuple: id[bigint]:1 note[text]:'b'");
        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.UPDATE);
        assertThat(line.change.oldImage).containsEntry("note", "a' new-tuple: x");
        assertThat(line.change.row).containsEntry("note", "b");
    }

    @Test
    void updateExposesTheOldImageSoACrossKeyMoveCanDeleteTheOldRow() {
        // PostgreSQL 在主键变更时(REPLICA IDENTITY 默认也一样)输出 old-key:
        // 新镜像定位不到旧行。只留新镜像 → 目标端旧主键的行永远留成幽灵行。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.og_pk: UPDATE: old-key: id[bigint]:1 note[text]:'x'"
                        + " new-tuple: id[bigint]:2 note[text]:'x'");
        assertThat(line.change.oldImage).containsEntry("id", 1L);
        assertThat(line.change.row).containsEntry("id", 2L);
    }

    @Test
    void plainUpdateWithoutOldKeyCarriesNoOldImage() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.orders: UPDATE: id[integer]:7 status[text]:'changed'");
        assertThat(line.change.oldImage).isNull();
    }

    @Test
    void updateWithoutOldKeyParsesTheNewImageDirectly() {
        // 默认 REPLICA IDENTITY 且主键未变:没有 old-key/new-tuple 段,整行即新镜像
        // (docker 实测的 IT 流就是这个形态)。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.orders: UPDATE: id[integer]:7 status[text]:'changed'");
        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row.get("id")).isEqualTo(7);
        assertThat(line.change.row.get("status")).isEqualTo("changed");
    }

    @Test
    void deleteRowParsesKeyImage() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.orders: DELETE: id[integer]:42");
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.DELETE);
        assertThat(line.change.row.get("id")).isEqualTo(42);
    }

    @Test
    void nullTokenIsCaseInsensitiveAndParsesAsJavaNull() {
        // docker 实测(postgres:16):test_decoding 把 SQL NULL 打成小写 null
        // (test_decoding.c: appendStringInfoString(s, "null"))。旧实现只认大写 "NULL":
        // text 列被写成字符串 "null"(静默损坏),int/numeric 列绑定失败、事务重放
        // 直到 APPLY_STRIKE_OUT。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.og_nulls: INSERT: id[bigint]:1 note[text]:null n[integer]:null"
                        + " legacy[text]:NULL");
        assertThat(line.change.row.get("note")).isNull();
        assertThat(line.change.row.get("n")).isNull();
        assertThat(line.change.row.get("legacy")).isNull();
        assertThat(line.change.row.get("id")).isEqualTo(1L);
    }

    @Test
    void doubleQuotesInsideQuotedValuesAndEscapedIdentifiersSurvive() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.\"Orders\": INSERT: \"Order\"\"ID\"[integer]:1"
                        + " \"Memo\"[text]:'say \"hi\" and it''s ok'");
        assertThat(line.change.qualifiedTable).isEqualTo("public.Orders");
        assertThat(line.change.row.get("Order\"ID")).isEqualTo(1);
        assertThat(line.change.row.get("Memo")).isEqualTo("say \"hi\" and it's ok");
    }

    @Test
    void quotedStringWithDoubledQuoteUnescapes() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 body[text]:'it''s a test'");
        assertThat(line.change.row.get("body")).isEqualTo("it's a test");
        assertThat(line.change.row.get("id")).isEqualTo(1);
    }

    @Test
    void unterminatedQuotedStringIsAMalformedPayloadNotAPartialRow() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 body[text]:'never closed");

        assertThat(line.change.skip).isEqualTo(PgTestDecodingParser.Skip.DECODE_FAILURE);
        assertThat(line.change.qualifiedTable).isEqualTo("public.t");
        assertThat(line.change.row).isNull();
    }

    @Test
    void unterminatedEscapeStringIsAMalformedPayload() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 body[text]:E'never closed\\");

        assertThat(line.change.skip).isEqualTo(PgTestDecodingParser.Skip.DECODE_FAILURE);
        assertThat(line.change.row).isNull();
    }

    @Test
    void nonTableLineIsSkippedWithReason() {
        PgTestDecodingParser.SlotLine line = parser.parse("some random noise");
        assertThat(line.change).isNotNull();
        assertThat(line.change.isSkipped()).isTrue();
        assertThat(line.change.unsupportedReason).contains("not a row event");
    }

    // —— P1-4:numeric/money 精度与 timestamptz/timetz 时区偏移。numeric 走 Double
    // 会把 38 位精度砍到 15-17 位(源 numeric(38,10) → 目标精度对不上);timestamptz
    // 输出带 "+08" 后缀,Timestamp.valueOf 直接抛异常回退成字符串 → 目标端绑定失败。——

    @Test
    void numericKeepsBigDecimalPrecision() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1"
                        + " total[numeric]:12345678901234567890.1234567890");
        Object total = line.change.row.get("total");
        assertThat(total).isInstanceOf(java.math.BigDecimal.class);
        assertThat((java.math.BigDecimal) total)
                .isEqualByComparingTo("12345678901234567890.1234567890");
    }

    @Test
    void moneyWithoutFractionDigitsTreatsSeparatorsAsGrouping() {
        assertThat(com.qqmu.jync.util.MoneyText.parse("￥1,234"))
                .isEqualByComparingTo("1234");
        assertThat(com.qqmu.jync.util.MoneyText.parse("1.234,56 €"))
                .isEqualByComparingTo("1234.56");
        assertThat(com.qqmu.jync.util.MoneyText.parse("$1,234.56"))
                .isEqualByComparingTo("1234.56");
    }

    @Test
    void moneyStripsLocaleDecorationsIntoBigDecimal() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: a[money]:'$9.99' b[money]:'-$1,234.56'"
                        + " c[money]:'($0.50)'");
        assertThat(line.change.row.get("a")).isInstanceOf(java.math.BigDecimal.class);
        assertThat((java.math.BigDecimal) line.change.row.get("a"))
                .isEqualByComparingTo("9.99");
        assertThat((java.math.BigDecimal) line.change.row.get("b"))
                .isEqualByComparingTo("-1234.56");
        // 括号是 money 的负数写法(部分 lc_monetary)。
        assertThat((java.math.BigDecimal) line.change.row.get("c"))
                .isEqualByComparingTo("-0.50");
    }

    @Test
    void europeanMoneyUsesCommaAsTheDecimalPoint() {
        // lc_monetary 为德语等欧洲格式时,PostgreSQL 把 money 渲染成 1.234,56 €——
        // '.' 是千位分隔符、',' 才是小数点。旧解析只认 '.'、丢弃 ',',把 1.234,56
        // 读成 1.23456(小两个数量级)。规则改为「最后一个 . 或 , 是小数点」后
        // 两种地区格式都能还原。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: a[money]:'1.234,56 €' b[money]:'-9,99 €'");
        assertThat((java.math.BigDecimal) line.change.row.get("a"))
                .isEqualByComparingTo("1234.56");
        assertThat((java.math.BigDecimal) line.change.row.get("b"))
                .isEqualByComparingTo("-9.99");
    }

    @Test
    void timestamptzParsesInstantWithUtcOffset() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: a[timestamptz]:'2026-10-13 10:00:00+08'"
                        + " b[timestamp with time zone]:'2026-10-13 10:00:00.123456+05:30'");
        // Keep the offset so Kafka/Redis render the same wall time + offset as the baseline
        // (a Timestamp would lose it and be formatted in the JVM zone).
        assertThat(line.change.row.get("a")).isEqualTo(
                java.time.OffsetDateTime.of(2026, 10, 13, 10, 0, 0, 0,
                        java.time.ZoneOffset.ofHours(8)));
        assertThat(line.change.row.get("b")).isEqualTo(
                java.time.OffsetDateTime.of(2026, 10, 13, 10, 0, 0, 123_456_000,
                        java.time.ZoneOffset.ofHoursMinutes(5, 30)));
    }

    @Test
    void timestamptzWithoutOffsetFallsBackToWallTime() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: a[timestamptz]:'2026-10-13 10:00:00'");
        assertThat(line.change.row.get("a"))
                .isEqualTo(java.sql.Timestamp.valueOf("2026-10-13 10:00:00"));
    }

    @Test
    void timetzKeepsItsOffsetForTheTargetToParse() {
        // Stripping the offset into java.sql.Time made a PG target attach its own session
        // offset; the literal text lets stringtype=unspecified parse it back faithfully.
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: a[timetz]:'10:00:00+05:30'");
        assertThat(line.change.row.get("a")).isEqualTo("10:00:00+05:30");
    }

    @Test
    void escapeStringLiteralsDecodeBackslashesAndDoubledQuotes() {
        // quote_literal_cstr emits E'...' whenever the value contains a backslash.
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: path[text]:E'C:\\\\temp'"
                        + " mixed[text]:E'it''s \\\\ok'"
                        + " spaced[text]:E'C:\\\\Program Files'");
        assertThat(line.change.row.get("path")).isEqualTo("C:\\temp");
        assertThat(line.change.row.get("mixed")).isEqualTo("it's \\ok");
        // The space inside the escape literal must not split the column token.
        assertThat(line.change.row.get("spaced")).isEqualTo("C:\\Program Files");
    }

    @Test
    void escapeStringKeepsJsonBackslashU() {
        // The JSON text itself contains a backslash-u escape; test_decoding doubles the
        // backslash, and the decoded value must keep one (the JSON escape, not a character).
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: doc[json]:E'{\"a\": \"\\\\u4e2d\"}'");
        assertThat(line.change.row.get("doc")).isEqualTo("{\"a\": \"\\u4e2d\"}");
    }

    // —— P2-1:bytea \x hex → byte[];boolean 大小写不敏感 ——

    @Test
    void byteaHexLiteralDecodesToByteArray() {
        // test_decoding 默认 bytea_output=hex 输出 \x48656c6c6f;保持字符串会让
        // 目标端 bytea 列绑定失败(跨库目标尤其)。必须解码成 byte[]。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 data[bytea]:\\x48656c6c6f");
        assertThat(line.change.row.get("data")).isEqualTo(new byte[]{
                (byte) 0x48, (byte) 0x65, (byte) 0x6c, (byte) 0x6c, (byte) 0x6f});
    }

    @Test
    void byteaWithAnInvalidEscapeFallsBackToRawString() {
        // Plain printable ASCII is valid bytea_output=escape output; a non-ASCII literal
        // cannot be escape output and stays as the raw text (never a guessed byte[]).
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: data[bytea]:caf\u00e9");
        assertThat(line.change.row.get("data")).isEqualTo("caf\u00e9");
    }

    @Test
    void booleanLiteralsAreCaseInsensitive() {
        // 旧实现 raw.equals("t") 大小写敏感:'T' 会静默变 false(数据损坏)。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: a[bool]:T b[boolean]:TRUE c[bool]:f"
                        + " d[boolean]:false e[bool]:t");
        assertThat(line.change.row.get("a")).isEqualTo(true);
        assertThat(line.change.row.get("b")).isEqualTo(true);
        assertThat(line.change.row.get("c")).isEqualTo(false);
        assertThat(line.change.row.get("d")).isEqualTo(false);
        assertThat(line.change.row.get("e")).isEqualTo(true);
    }

    @Test
    void anArrayWithExplicitLowerBoundsIsParsedAsOneValue() {
        PgTestDecodingParser parser = new PgTestDecodingParser();
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[bigint]:1 tags[text[]]:[0:1]={\"a b\",it's}");
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.INSERT);
        assertThat(line.change.row.get("tags")).isEqualTo("[0:1]={\"a b\",it's}");
    }

    @Test
    void anUnquotedArrayWithAnApostropheDoesNotHideTheNewTupleMarker() {
        PgTestDecodingParser parser = new PgTestDecodingParser();
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: UPDATE: old-key: id[bigint]:1 tags[text[]]:{it's}"
                        + " new-tuple: id[bigint]:1 tags[text[]]:{a,b}");
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.UPDATE);
        assertThat(line.change.row.get("tags")).isEqualTo("{a,b}");
        assertThat(line.change.oldImage).containsEntry("tags", "{it's}");
    }

    // —— P2-2:"new-tuple:" 分隔符的扫描必须是 quote-aware 的 ——

    @Test
    void updateOldValueContainingTheNewTupleMarkerDoesNotCorruptNewImage() {
        // old-key 的 text 值恰含 "new-tuple:" 字样:标记扫描必须跳过引号内文本,
        // 否则 new image 被拦腰截断、目标端收到损坏行。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.orders: UPDATE: old-key: username[text]:'see new-tuple: x'"
                        + " new-tuple: username[text]:'bob' status[text]:'paid'");
        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row).containsOnlyKeys("username", "status");
        assertThat(line.change.row.get("username")).isEqualTo("bob");
        assertThat(line.change.row.get("status")).isEqualTo("paid");
    }

    @Test
    void updateOldValueContainingQuotedColonMarkerParsesTheNewImage() {
        // 更强的对抗形态:引号值内含完整的 " : new-tuple: " 序列。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: UPDATE: old-key: note[text]:'see : new-tuple: doc'"
                        + " new-tuple: note[text]:'x'");
        assertThat(line.change.row).containsOnlyKeys("note");
        assertThat(line.change.row.get("note")).isEqualTo("x");
    }

    @Test
    void updateWithQuotedIdentifierContainingAnApostropheParsesTheNewImage() {
        // test_decoding 对需要引用的列名输出双引号形式(quote_identifier)。列名本身带
        // 撇号时,只跟踪单引号的扫描器把撇号当成字符串起点,真正的 new-tuple: 标记被
        // 跳过 → 判成「有旧映像无新映像」的解码失败;连续 6 次会把项目停进 ERROR。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: UPDATE: old-key: \"it's\"[text]:'a' id[integer]:1"
                        + " new-tuple: \"it's\"[text]:'b' id[integer]:1");
        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row.get("it's")).isEqualTo("b");
        assertThat(line.change.row.get("id")).isEqualTo(1);
    }

    // —— test_decoding 的 TOAST 占位符:unchanged-toast-datum ——
    // 未修改的 TOASTed 值(test_decoding.c: VARATT_IS_EXTERNAL_ONDISK)只输出占位符,
    // 真实值不在流里。把它当普通字符串写进目标 = 静默损坏。

    @Test
    void unchangedToastDatumOnUpdateBecomesAPartialRow() {
        // 未修改的 TOASTed 列不需要写:它在目标上的值本来就是对的。解析器把它从行里
        // 移除并记下列名,消费端据此生成 UPDATE-only 语句,而不是跳过整行。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: UPDATE: id[bigint]:1 body[text]:unchanged-toast-datum");
        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.op).isEqualTo(PgTestDecodingParser.Op.UPDATE);
        assertThat(line.change.row).containsOnlyKeys("id");
        assertThat(line.change.unchangedColumns).containsExactly("body");
    }

    @Test
    void unchangedToastDatumIsClassifiedAsAValueWeCannotReproduceOnInsert() {
        // INSERT 无法"只写其余列":新行没有值可填。保留可识别的跳过原因,消费端按表
        // 计数并限流告警(与 LogMiner 行外 LOB 同口径),所以还要带上表名。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[bigint]:1 body[text]:unchanged-toast-datum");
        assertThat(line.change.skip).isEqualTo(PgTestDecodingParser.Skip.VALUE_UNAVAILABLE);
        assertThat(line.change.qualifiedTable).isEqualTo("public.t");
    }

    @Test
    void unchangedToastDatumInTheOldImageIsDroppedFromThePartialRow() {
        // REPLICA IDENTITY FULL 下旧镜像带整行,未修改的 TOASTed 列同样只输出占位符。
        // 旧镜像只用于主键比对/删除旧键,占位绝不能当作可绑定的值留下。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: UPDATE: old-key: id[bigint]:1"
                        + " body[text]:unchanged-toast-datum"
                        + " new-tuple: id[bigint]:1 body[text]:unchanged-toast-datum");

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.unchangedColumns).containsExactly("body");
        assertThat(line.change.oldImage).containsOnlyKeys("id");
        // Old image carries the placeholder while the new tuple is inline (e.g. FULL
        // identity UPDATE that materialised the TOASTed column): the sentinel must still
        // be stripped from the old image, not only from the new row.
        PgTestDecodingParser.SlotLine inline = parser.parse(
                "table public.t: UPDATE: old-key: id[bigint]:1"
                        + " body[text]:unchanged-toast-datum"
                        + " new-tuple: id[bigint]:1 body[text]:'inline'");
        assertThat(inline.change.oldImage).containsOnlyKeys("id");
        assertThat(inline.change.row).containsEntry("body", "inline");
    }

    @Test
    void unchangedToastDatumOnInsertSkipsTheRowToo() {
        // INSERT ... SELECT 可以复用另一个元组的磁盘 TOAST 值,同样只输出占位符。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[bigint]:1 body[text]:unchanged-toast-datum");
        assertThat(line.change.isSkipped()).isTrue();
    }

    @Test
    void unchangedToastDatumOnDeleteDropsOnlyThatColumn() {
        // DELETE 的关键镜像在 REPLICA IDENTITY FULL 下是整行,但应用端只绑定主键列:
        // 丢掉无法还原的 TOAST 列,删除照常执行。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: DELETE: id[bigint]:1 body[text]:unchanged-toast-datum");
        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row).containsOnlyKeys("id");
        assertThat(line.change.row.get("id")).isEqualTo(1L);
    }

    @Test
    void deleteWithoutTupleDataIsAKnownSkipNotADecodeFailure() {
        // 源表无主键或 REPLICA IDENTITY NOTHING 时，test_decoding 的 DELETE 只输出
        // (no-tuple-data)。这是已知的源端配置缺口，不是列格式错误，不能计入
        // PARSE_STRIKE_OUT（整库解码时一张无关表的删除就会停掉整个项目）。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.msg_queue_log: DELETE: (no-tuple-data)");
        assertThat(line.change.isSkipped()).isTrue();
        assertThat(line.change.skip).isEqualTo(PgTestDecodingParser.Skip.NO_TUPLE_DATA);
        assertThat(line.change.qualifiedTable).isEqualTo("public.msg_queue_log");
        assertThat(line.change.unsupportedReason).contains("no-tuple-data");
        assertThat(line.change.unsupportedReason).contains("REPLICA IDENTITY");
    }

    @Test
    void noTupleDataAsTheNewImageOfAnUpdateIsAlsoSkipped() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.\"Orders\": UPDATE: old-key: id[integer]:1"
                        + " new-tuple: (no-tuple-data)");
        assertThat(line.change.skip).isEqualTo(PgTestDecodingParser.Skip.NO_TUPLE_DATA);
        assertThat(line.change.qualifiedTable).isEqualTo("public.Orders");
    }

    @Test
    void quotedLiteralThatLooksLikeTheToastSentinelIsKeptAsData() {
        // 引号值才是真正的文本数据——“unchanged-toast-datum” 作为列值必须原样保留。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[bigint]:1 body[text]:'unchanged-toast-datum'");
        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row.get("body")).isEqualTo("unchanged-toast-datum");
    }

    // —— test_decoding 对"需要引用的标识符"（混合大小写、保留字）会输出
    // quote_identifier/quote_qualified_identifier 的结果：table public."Orders":
    // ... "OrderID"[integer]:1。解析结果必须还原成裸名字，否则表名永远匹配不上
    // 选择列表（整表静默丢行），列名与元数据对不上（绑定写 NULL）。 ——

    @Test
    void quotedMixedCaseIdentifiersAreUnquotedAndKeepTheirCase() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.\"Orders\": INSERT: \"OrderID\"[integer]:1 \"Status\"[text]:'paid'");

        assertThat(line.change.qualifiedTable).isEqualTo("public.Orders");
        assertThat(line.change.row).containsOnlyKeys("OrderID", "Status");
        assertThat(line.change.row.get("OrderID")).isEqualTo(1);
        assertThat(line.change.row.get("Status")).isEqualTo("paid");
    }

    @Test
    void quotedSchemaAndReservedWordTableAndColumnAreUnquoted() {
        // 保留字同样会被 quote_identifier 加上引号（order 是保留字）。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table \"Sales\".\"order\": INSERT: id[integer]:1 \"user\"[text]:'u1'");

        assertThat(line.change.qualifiedTable).isEqualTo("Sales.order");
        assertThat(line.change.row).containsOnlyKeys("id", "user");
        assertThat(line.change.row.get("user")).isEqualTo("u1");
    }

    @Test
    void doubledQuoteInsideAQuotedIdentifierUnescapes() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.\"we\"\"ird\": INSERT: id[integer]:1");

        assertThat(line.change.qualifiedTable).isEqualTo("public.we\"ird");
    }

    @Test
    void aQuotedTableNameContainingAColonIsNotSplitAtTheWrongColon() {
        // PG 允许标识符里带 ':'；quote_qualified_identifier 会输出
        // table public."audit:2026": INSERT: ...。旧实现用行内第一个 ':' 切表名，
        // 撞上引号里的那个，op 变成 2026"，整行按「未知 op」跳过——该表所有变更静默丢失。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.\"audit:2026\": INSERT: id[integer]:1 note[text]:'x'");

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.qualifiedTable).isEqualTo("public.audit:2026");
        assertThat(line.change.row).containsOnlyKeys("id", "note");
        assertThat(line.change.row.get("id")).isEqualTo(1);
    }

    @Test
    void aQuotedColumnNameContainingABracketKeepsItsWholeName() {
        // 引号里的 '[' 会让旧的 indexOf('[') 在名字中间截断：列名变成 "\"a"，类型串
        // 变成 b"[integer，绑定阶段对不上元数据，该列静默写成 NULL。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: \"a[b\"[integer]:1");

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row).containsOnlyKeys("a[b");
        assertThat(line.change.row.get("a[b")).isEqualTo(1);
    }

    // —— 数组类型:test_decoding 的格式是 列名[<元素类型>[]]:值 ——
    // docker 实测(postgres:16):arr[integer[]]:'{1,2,3}'。类型标签里自带一个 ']',
    // 旧的「读到第一个 ']'」把类型截成 "integer["、i 停在多余的 ']' 上，整行判
    // malformed column payload → DECODE_FAILURE;消费端累计 6 行就 PARSE_STRIKE_OUT
    // 把项目 park 掉，而该表的每一行都会这样 —— 一张带数组列的表就能停掉整个项目。
    // 数组值本身是 PG 的文本表示（'{1,2,3}'）：连接串带 stringtype=unspecified，
    // PG 目标列由服务端解析回数组，其他目标存文本。整行照常应用，绝不丢行。

    @Test
    void arrayTypeTagWithItsOwnBracketsIsParsedAsOneField() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 tags[text[]]:'{a,b}'");

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.qualifiedTable).isEqualTo("public.t");
        assertThat(line.change.row.get("id")).isEqualTo(1);
        assertThat(line.change.row.get("tags")).isEqualTo("{a,b}");
    }

    @Test
    void arrayValueOnUpdateIsApplied() {
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: UPDATE: id[integer]:1 nums[integer[]]:'{1,2}'");

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row.get("nums")).isEqualTo("{1,2}");
    }

    @Test
    void nullArrayValueIsAppliedNormallyInsteadOfRefusingTheRow() {
        // NULL 数组没有「文本表示绑不上」的问题：显式写 NULL 是准确的，行照常应用。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 nums[integer[]]:null note[text]:'x'");

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row).containsOnlyKeys("id", "nums", "note");
        assertThat(line.change.row.get("id")).isEqualTo(1);
        assertThat(line.change.row.get("nums")).isNull();
        assertThat(line.change.row.get("note")).isEqualTo("x");
    }

    @Test
    void arrayValueOnDeleteKeepsParsingTheKeyAfterIt() {
        // DELETE 只绑定主键列，但解析器仍必须正确跨过数组值（数组在前也必须按一个
        // 字段读完），否则后面的主键会被错位吞掉。REPLICA IDENTITY FULL 下 DELETE
        // 的旧镜像就是整行，数组列就在里面。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: DELETE: nums[integer[]]:'{1,2}' id[integer]:5");

        assertThat(line.change.isSkipped()).isFalse();
        assertThat(line.change.row.get("id")).isEqualTo(5);
        assertThat(line.change.row.get("nums")).isEqualTo("{1,2}");
    }

    @Test
    void pgBitIsReadAsItsIntegerValueNotDecimalText() {
        // bit(16) 的目标列是整数。把 "1010101010101010" 按文本绑定会让服务端当十进制
        // 解析成 1010101010101010；正确值是 43690。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 b[bit(16)]:1010101010101010");

        assertThat(line.change.row.get("b"))
                .isEqualTo(new java.math.BigInteger("43690"));
    }

    @Test
    void pgTestDecodingBitLiteralWrapperIsStripped() {
        // PostgreSQL 16 test_decoding prints bit/varbit through B'...' (or X'...').
        PgTestDecodingParser.SlotLine bit = parser.parse(
                "table public.t: INSERT: id[integer]:1 b[bit(16)]:B'1010101010101010'");
        assertThat(bit.change.row.get("b"))
                .isEqualTo(new java.math.BigInteger("43690"));

        PgTestDecodingParser.SlotLine varbit = parser.parse(
                "table public.t: INSERT: id[integer]:1 v[varbit]:B'1010'");
        assertThat(varbit.change.row.get("v")).isEqualTo("1010");

        assertThat(PgTestDecodingParser.coerceByType("X'AF'", "bit"))
                .isEqualTo(new java.math.BigInteger("175"));
    }

    @Test
    void escapeFormatByteaIsDecodedToo() {
        // bytea_output=escape: non-printable bytes are three-digit octal escapes.
        assertThat(PgTestDecodingParser.coerceByType("\\001\\002", "bytea"))
                .isEqualTo(new byte[]{1, 2});
        assertThat(PgTestDecodingParser.coerceByType("a\\\\b", "bytea"))
                .isEqualTo(new byte[]{'a', (byte) '\\', 'b'});
    }

    @Test
    void varbitKeepsItsTextLiteral() {
        // varbit maps to a varbit/TEXT target (pgjdbc reports it as OTHER); converting the
        // literal to a number would bind numeric into a varbit column.
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 v[varbit]:1010");

        assertThat(line.change.row.get("v")).isEqualTo("1010");
    }

    @Test
    void postgisGeometryTextIsDecodedToEwkbBytes() {
        // PostGIS 输出十六进制 EWKB（无 \x 前缀），目标列是 bytea/BLOB。
        PgTestDecodingParser.SlotLine line = parser.parse(
                "table public.t: INSERT: id[integer]:1 g[geometry]:0101000020E6100000");

        assertThat(line.change.row.get("g"))
                .isEqualTo(new byte[]{0x01, 0x01, 0x00, 0x00, 0x20, (byte) 0xE6,
                        0x10, 0x00, 0x00});
    }

    @Test
    void schemaAndTableNamesContainingDotsStayDistinctThroughFormattingAndSplit() {
        String line = "table \"My.Schema\".\"My.Table\": INSERT: id[integer]:1"
                + " note[text]:'x'";
        String quick = PgTestDecodingParser.quickQualifiedTable(line);
        assertThat(PgTestDecodingParser.splitQualifiedTable(quick))
                .containsExactly("My.Schema", "My.Table");
        PgTestDecodingParser.SlotLine parsed = parser.parse(line);
        assertThat(parsed.change.qualifiedTable).isEqualTo(quick);
        assertThat(PgTestDecodingParser.splitQualifiedTable(parsed.change.qualifiedTable))
                .containsExactly("My.Schema", "My.Table");
        // A plain name with no identifier-internal dot keeps the historical unquoted form.
        assertThat(PgTestDecodingParser.quickQualifiedTable(
                "table public.orders: INSERT: id[integer]:1")).isEqualTo("public.orders");
    }

    @Test
    void quickTableExtractionHandlesQuotedIdentifiersAndNonRowLines() {
        assertThat(PgTestDecodingParser.quickQualifiedTable(
                "table public.\"audit:2026\": INSERT: id[integer]:1"))
                .isEqualTo("public.audit:2026");
        assertThat(PgTestDecodingParser.quickQualifiedTable(
                "table \"My Schema\".\"Orders\": UPDATE: id[integer]:1"))
                .isEqualTo("My Schema.Orders");
        assertThat(PgTestDecodingParser.quickQualifiedTable(
                "BEGIN 123 (at 2026-01-01 00:00:00+00)")).isNull();
        assertThat(PgTestDecodingParser.quickQualifiedTable("COMMIT 123")).isNull();
    }

    @Test
    void oidValuesAboveSignedIntRangeCoerceToLongInsteadOfRawText() {
        assertThat(PgTestDecodingParser.coerceByType("4294967295", "oid"))
                .isEqualTo(4294967295L);
        assertThat(PgTestDecodingParser.coerceByType("2147483648", "oid"))
                .isEqualTo(2147483648L);
        assertThat(PgTestDecodingParser.coerceByType("42", "oid")).isEqualTo(42L);
    }
}
