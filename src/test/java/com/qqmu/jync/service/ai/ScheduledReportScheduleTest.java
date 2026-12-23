package com.qqmu.jync.service.ai;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.ScheduledReport;

class ScheduledReportScheduleTest {

    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");

    private static ScheduledReport weekly() {
        ScheduledReport r = new ScheduledReport();
        r.setId(7L);
        r.setName("weekly");
        r.setEnabled(true);
        r.setPeriod("WEEKLY");
        r.setSendTime("09:30");
        r.setWeekday(1);
        r.setZone("Asia/Shanghai");
        return r;
    }

    @Test
    void periodTokenMatchesTheReportPeriodAndZone() {
        ZonedDateTime now = ZonedDateTime.of(2026, 12, 21, 9, 10, 0, 0, SHANGHAI);

        assertThat(ScheduledReportSchedule.token("WEEKLY", now, SHANGHAI))
                .isEqualTo("2026-W52");
        assertThat(ScheduledReportSchedule.token("MONTHLY", now, SHANGHAI))
                .isEqualTo("2026-11");
        assertThat(ScheduledReportSchedule.token("DAILY", now, SHANGHAI))
                .isEqualTo("2026-12-21");
    }

    @Test
    void retryIsPendingOnlyForTheCurrentPeriodAndBudget() {
        ZonedDateTime now = ZonedDateTime.of(2026, 12, 21, 9, 10, 0, 0, SHANGHAI);
        ScheduledReport r = weekly();
        r.setNextRetryAt(Instant.parse("2026-12-21T01:15:00Z"));
        r.setRetryToken("2026-W52");
        r.setRetryCount(1);

        assertThat(ScheduledReportSchedule.retryPending(r, SHANGHAI, now)).isTrue();
        r.setRetryToken("2026-W51");
        assertThat(ScheduledReportSchedule.retryPending(r, SHANGHAI, now)).isFalse();
        r.setRetryToken("2026-W52");
        r.setRetryCount(ScheduledReportService.MAX_RETRIES + 1);
        assertThat(ScheduledReportSchedule.retryPending(r, SHANGHAI, now)).isFalse();
    }

    @Test
    void nextSendUsesPendingRetryButIgnoresStaleRetryTokens() {
        ZonedDateTime now = ZonedDateTime.of(2026, 12, 21, 9, 10, 0, 0, SHANGHAI);
        ScheduledReport r = weekly();
        r.setNextRetryAt(Instant.parse("2026-12-21T01:15:00Z"));
        r.setRetryToken("2026-W52");
        r.setRetryCount(1);

        assertThat(ScheduledReportSchedule.nextSendAt(r, SHANGHAI, now).toInstant())
                .isEqualTo(Instant.parse("2026-12-21T01:15:00Z"));

        r.setRetryToken("2026-W51");
        assertThat(ScheduledReportSchedule.nextSendAt(r, SHANGHAI, now).toInstant())
                .isEqualTo(Instant.parse("2026-12-21T01:30:00Z"));
    }
}
