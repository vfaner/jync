package com.qqmu.jync.service.ai.support.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageImpl;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.model.ScheduledReportRun;
import com.qqmu.jync.service.ai.ScheduledReportSchedule;
import com.qqmu.jync.service.ai.ScheduledReportService;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.auth.AccessGuard;

import tools.jackson.databind.ObjectMapper;

class ScheduledReportsToolTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final ToolContext ctx = new ToolContext(mock(AccessGuard.class));

    private ScheduledReport report() {
        ScheduledReport r = new ScheduledReport();
        r.setId(7L);
        r.setName("prod daily");
        r.setEnabled(true);
        r.setPeriod("DAILY");
        r.setSendTime("09:00");
        r.setZone("UTC");
        r.setWebhookEnabled(true);
        r.setLastResult("ai.report.dispatchFailed");
        r.setLastSentAt(Instant.parse("2026-12-23T01:00:00Z"));
        ZoneId utc = ZoneId.of("UTC");
        ZonedDateTime now = ZonedDateTime.now(utc);
        r.setNextRetryAt(now.plusMinutes(5).toInstant());
        r.setRetryToken(ScheduledReportSchedule.token("DAILY", now, utc));
        r.setRetryCount(1);
        return r;
    }

    @Test
    void listsReportsWithNextRetryAndLastResult() throws Exception {
        ScheduledReportService service = mock(ScheduledReportService.class);
        ScheduledReport r = report();
        when(service.findAll()).thenReturn(List.of(r));
        var tool = new ScheduledReportsTool(service, new SyncProperties());

        String json = mapper.writeValueAsString(tool.execute(mapper.createObjectNode(), ctx));

        assertThat(json).contains("prod daily", "\"retryPending\":true",
                "\"nextSendAt\":\"" + r.getNextRetryAt() + "\"",
                "\"retryAt\":\"" + r.getNextRetryAt() + "\"",
                "\"lastResult\":\"ai.report.dispatchFailed\"");
    }

    @Test
    void aStaleRetryFromAnEarlierPeriodDoesNotHideTheNextSchedule() throws Exception {
        ScheduledReportService service = mock(ScheduledReportService.class);
        ScheduledReport r = report();
        r.setNextRetryAt(Instant.parse("2020-01-01T00:00:00Z"));
        r.setRetryToken("1999-01-01");
        when(service.findAll()).thenReturn(List.of(r));
        var tool = new ScheduledReportsTool(service, new SyncProperties());

        String json = mapper.writeValueAsString(tool.execute(mapper.createObjectNode(), ctx));

        assertThat(json).contains("\"retryPending\":false", "\"retryAt\":null")
                .doesNotContain("\"nextSendAt\":\"2020-01-01T00:00:00Z\"");
    }

    @Test
    void reportIdIncludesRecentHistoryWithFailureDetail() throws Exception {
        ScheduledReportService service = mock(ScheduledReportService.class);
        ScheduledReport r = report();
        when(service.findById(7L)).thenReturn(Optional.of(r));
        ScheduledReportRun run = new ScheduledReportRun();
        run.setReportId(7L);
        run.setTriggerType("RETRY");
        run.setToken("2026-12-23");
        run.setStartedAt(Instant.parse("2026-12-23T01:05:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-23T01:05:01Z"));
        run.setSuccess(false);
        run.setResultKey("ai.report.dispatchFailed");
        run.setResultDetail("Webhook: HTTP 500");
        when(service.historyPage(org.mockito.ArgumentMatchers.eq(7L), isNull(), isNull(), any()))
                .thenReturn(new PageImpl<>(List.of(run)));
        var tool = new ScheduledReportsTool(service, new SyncProperties());

        var args = mapper.createObjectNode();
        args.put("reportId", 7L);
        String json = mapper.writeValueAsString(tool.execute(args, ctx));

        assertThat(json).contains("\"history\":", "\"trigger\":\"RETRY\"",
                "Webhook: HTTP 500");
    }
}
