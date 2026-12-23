package com.qqmu.jync.service.alert;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.ZoneId;

import org.junit.jupiter.api.Test;

/** 自定义消息模板：变量替换、未知占位符保留、空白=默认格式。 */
class AlertMessageTemplatesTest {

    private static final Instant AT = Instant.parse("2026-12-12T02:03:04Z");

    @Test
    void knownVariablesAreReplacedAndTheTimeIsRenderedInTheGivenZone() {
        String text = AlertMessageTemplates.render(
                "[业务词] {kind} {category}｜{subject} / {object}：{detail} @ {time}",
                "告警", "同步失败", "项目A", "orders", "连接断开", AT,
                ZoneId.of("Asia/Shanghai"));
        assertThat(text).isEqualTo(
                "[业务词] 告警 同步失败｜项目A / orders：连接断开 @ 2026-12-12 10:03:04");
    }

    @Test
    void unknownTokensStayLiteralSoNoTextIsSwallowed() {
        assertThat(AlertMessageTemplates.render("{kind} {unknown}", "告警", null, null, null,
                null, AT, ZoneId.of("UTC"))).isEqualTo("告警 {unknown}");
    }

    @Test
    void blankMeansBuiltInDefault() {
        assertThat(AlertMessageTemplates.render(null, "k", "c", "s", "o", "d", AT,
                ZoneId.of("UTC"))).isNull();
        assertThat(AlertMessageTemplates.render("  ", "k", "c", "s", "o", "d", AT,
                ZoneId.of("UTC"))).isNull();
    }

    @Test
    void aValueContainingAnotherTokenIsNotExpandedAgain() {
        // Single-pass substitution: the detail text is data, not template syntax.
        assertThat(AlertMessageTemplates.render("{detail}",
                "k", "c", "s", "o", "see {time} here", AT,
                ZoneId.of("UTC"))).isEqualTo("see {time} here");
    }

    @Test
    void nullValuesRenderAsEmptyNotAsNullText() {
        assertThat(AlertMessageTemplates.render("x{subject}y", "k", null, null, null, null,
                AT, ZoneId.of("UTC"))).isEqualTo("xy");
    }

    @Test
    void machineFriendlyVariablesAndIsoTimeAreAvailableForRouting() {
        String text = AlertMessageTemplates.render(
                "{kindCode}/{categoryCode}/{group}/#{projectId} @ {timeIso}",
                "告警", "ALERT", "同步失败", "SYNC_FAILURE", "SYNC", "42",
                "项目A", "orders", "详情", AT, ZoneId.of("Asia/Shanghai"));
        assertThat(text).isEqualTo("ALERT/SYNC_FAILURE/SYNC/#42 @ 2026-12-12T10:03:04+08:00");
    }

}
