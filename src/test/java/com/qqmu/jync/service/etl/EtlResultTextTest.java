package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.springframework.context.support.ResourceBundleMessageSource;

/**
 * The summary badge stores what the run wrote, which for a program failure is an i18n key.
 * Rendering it raw leaks {@code error.etl.*} onto the page; the helper translates the known
 * key and leaves a driver's own message exactly as the database said it.
 */
class EtlResultTextTest {

    private static final Locale ZH = Locale.SIMPLIFIED_CHINESE;

    private final EtlResultText text = new EtlResultText(messages());

    private static ResourceBundleMessageSource messages() {
        ResourceBundleMessageSource source = new ResourceBundleMessageSource();
        source.setBasenames("i18n/messages");
        source.setDefaultEncoding("UTF-8");
        // Mirrors spring.messages.fallback-to-system-locale=false: without it a JVM whose
        // default locale is zh_CN answers Locale.ENGLISH from the Chinese bundle.
        source.setFallbackToSystemLocale(false);
        return source;
    }

    @Test
    void aProgramKeyIsTranslatedAndTheColumnAfterTheColonStaysVisible() {
        assertThat(text.display("FAILED side=PROGRAM error=error.etl.resumeKey.null:id", ZH))
                .isEqualTo("失败 · 端：程序 · 错误：取数结果中的续传键值为 NULL，"
                        + "续跑永远读不到该行。 id");
    }

    @Test
    void aBatchWhereEveryMemberFailedReadsAsFailedWithItsCounts() {
        assertThat(text.display(
                "FAILED members=2 ok=0 failed=2 skipped=0 read=5 written=0", ZH))
                .isEqualTo("失败 · 成员 2 · 成功 0 · 失败 2 · 跳过 0 · 读取 5 · 写入 0");
    }

    @Test
    void aKeyWithoutAContextSuffixIsTranslated() {
        assertThat(text.display("FAILED error=error.etl.queue.full", ZH))
                .isEqualTo("失败 · 错误：" + message("error.etl.queue.full"));
    }

    @Test
    void successfulAndPartialSummariesUseThePageLanguage() {
        assertThat(text.display("SUCCESS read=10 written=10", ZH))
                .isEqualTo("成功 · 读取 10 · 写入 10");
        assertThat(text.display("SUCCESS read=10 written=9 skipped=item_id", ZH))
                .isEqualTo("成功 · 读取 10 · 写入 9 · 跳过列 item_id");
        assertThat(text.display("SUCCESS members=2 read=10 written=10", ZH))
                .isEqualTo("成功 · 成员 2 · 读取 10 · 写入 10");
        assertThat(text.display("PARTIAL members=2 ok=1 failed=1 skipped=0 read=5 written=5", ZH))
                .isEqualTo("部分成功 · 成员 2 · 成功 1 · 失败 1 · 跳过 0 · 读取 5 · 写入 5");
        assertThat(text.display("SUCCESS read=10 written=10", Locale.ENGLISH))
                .isEqualTo("Success · read 10 · written 10");
    }

    @Test
    void aDriverMessageOnTheErrorTailKeepsItsWordsButLabelsAreLocalized() {
        String driver = "FAILED side=TARGET error=Unknown column 'region' in 'field list'";
        assertThat(text.display(driver, ZH))
                .isEqualTo("失败 · 端：目标端 · 错误：Unknown column 'region' in 'field list'");
    }

    @Test
    void aDriverMessageWithAnAppendedRemedyTranslatesOnlyTheRemedy() {
        String driver = "FAILED side=TARGET error=ERROR: incorrect binary data format in bind"
                + " parameter 1 (if the target is Huawei GaussDB, try batchMode=off — and"
                + " blobMode=off for bytea — in the connection's extra parameters or custom URL)";
        assertThat(text.display(driver, ZH))
                .startsWith("失败 · 端：目标端 · 错误：ERROR: incorrect binary data format")
                .contains("如果目标是华为 GaussDB")
                .contains("batchMode=off")
                .doesNotContain("if the target is Huawei GaussDB");
    }

    @Test
    void anEtlUniqueConflictRemedyIsShownInChineseAfterTheDriverMessage() {
        String raw = "FAILED side=TARGET error=Violate unique constraint on"
                + " [HR_ANNUAL_EXAM] [D_PK_HR_ANNUAL_EXAM]"
                + com.qqmu.jync.util.ErrorAdviceSuffixes.ETL_UNIQUE_CONFLICT_SUFFIX;
        String shown = text.display(raw, ZH);
        assertThat(shown)
                .startsWith("失败 · 端：目标端 · 错误：目标表「HR_ANNUAL_EXAM」写入失败")
                .contains("「D_PK_HR_ANNUAL_EXAM」")
                .contains("重复值")
                .contains("无需重新全量")
                .doesNotContain("Violate unique")
                .doesNotContain("ETL upsert key conflict");
    }

    @Test
    void aTargetWriteFailureWithColumnContextIsLocalizedAsOneMessage() {
        String detail = "表 dst，第 2 行（本批 3 行），疑似 列 BIRTH（取数 VARCHAR -> 目标 DATE），"
                + "值 \"2026/01/03\"，不是标准日期/时间格式；原始错误：Data conversion error";
        assertThat(text.display("FAILED side=TARGET error=error.etl.target.write:" + detail, ZH))
                .isEqualTo("失败 · 端：目标端 · 错误：目标端写入失败：" + detail);
    }

    @Test
    void aKeyShapedTailTheBundleDoesNotDefineIsNotHalfTranslated() {
        String unknown = "FAILED error=error.etl.someFutureKey:margin";
        assertThat(text.display(unknown, ZH)).isEqualTo(unknown);
    }

    @Test
    void englishUsesTheEnglishBundle() {
        assertThat(text.display("FAILED error=error.etl.resumeKey.null:id", Locale.ENGLISH))
                .isEqualTo("Failed · error: The resume key is NULL in the extraction result;"
                        + " a continuation can never reach that row. id");
    }

    @Test
    void aCanceledSummaryAndItsReasonAreLocalized() {
        assertThat(text.display("CANCELED read=5 written=2 error=error.etl.timeout", ZH))
                .isEqualTo("已取消 · 读取 5 · 写入 2 · 错误：运行超过允许时间，已取消。");
    }

    @Test
    void aCanceledTaskNamesSkippedColumnsOnlyOnce() {
        assertThat(text.display("CANCELED read=5 written=2 skipped=item_id "
                        + "error=error.etl.cancelled", ZH))
                .isEqualTo("已取消 · 读取 5 · 写入 2 · 跳过列 item_id · 错误：运行已取消。");
    }

    @Test
    void aCanceledBatchKeepsTheMemberSkipCountAsACount() {
        assertThat(text.display("CANCELED members=2 ok=1 failed=0 skipped=1 read=5 written=2 "
                        + "error=error.etl.cancelled", ZH))
                .isEqualTo("已取消 · 成员 2 · 成功 1 · 失败 0 · 跳过 1 · 读取 5 · 写入 2"
                        + " · 错误：运行已取消。");
    }

    @Test
    void aMissingSummaryStaysMissing() {
        assertThat(text.display(null, ZH)).isNull();
    }

    private String message(String key) {
        return messages().getMessage(key, null, ZH);
    }

    @Test
    void skippedColumnLabelsAreExposedForBadges() {
        assertThat(text.skippedColumns("SUCCESS read=10 written=9 skipped=item_id"))
                .containsExactly("item_id");
        assertThat(text.skippedColumns("SUCCESS read=10 written=9 skipped=a,b"))
                .containsExactly("a", "b");
        assertThat(text.skippedColumns("FAILED side=TARGET skipped=item_id error=boom"))
                .containsExactly("item_id");
        // A batch summary's "skipped" is a member count, not a column list.
        assertThat(text.skippedColumns("PARTIAL members=2 ok=1 failed=1 skipped=1 read=5 written=5"))
                .isEmpty();
        assertThat(text.skippedColumns("SUCCESS read=1 written=1")).isEmpty();
        assertThat(text.skippedColumns(null)).isEmpty();
    }
}
