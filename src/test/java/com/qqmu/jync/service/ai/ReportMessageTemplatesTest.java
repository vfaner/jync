package com.qqmu.jync.service.ai;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.ZoneId;

import org.junit.jupiter.api.Test;

/** Scheduled report templates: presentation variables, single-pass expansion, blank default. */
class ReportMessageTemplatesTest {

    private static final Instant AT = Instant.parse("2026-12-21T01:30:00Z");
    private static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");

    @Test
    void knownVariablesRenderAndUnknownTokensStayLiteral() {
        String text = ReportMessageTemplates.render(
                "【{period}】{periodCode} {range} @ {time} / {timeIso} {unknown}\n{summary}\n{facts}",
                "【Jync】运维周报", "周报", "WEEKLY", "2026-12-14 ~ 2026-12-20",
                "摘要正文", "事实正文", AT, ZONE);

        assertThat(text).isEqualTo(
                "【周报】WEEKLY 2026-12-14 ~ 2026-12-20 @ 2026-12-21 09:30:00 / "
                        + "2026-12-21T09:30:00+08:00 {unknown}\n摘要正文\n事实正文");
    }

    @Test
    void nullOrBlankTemplateMeansBuiltInLayout() {
        assertThat(ReportMessageTemplates.render(null, "h", "p", "DAILY", "r", "s", "f",
                AT, ZONE)).isNull();
        assertThat(ReportMessageTemplates.render("  ", "h", "p", "DAILY", "r", "s", "f",
                AT, ZONE)).isNull();
    }

    @Test
    void conclusionRendersIndependentlyFromFacts() {
        String text = ReportMessageTemplates.render(
                "🎯 {conclusion}\n📊 {facts}", "H", "日报", "DAILY", "2026-12-24",
                "总结正文", "旧版摘要", "分类明细", AT, ZONE);
        assertThat(text).isEqualTo("🎯 总结正文\n📊 分类明细");
    }

}
