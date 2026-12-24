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
    void retryIsPendingAcrossPeriodBoundaryAndWithinBudget() {
        ZonedDateTime now = ZonedDateTime.of(2026, 12, 21, 9, 10, 0, 0, SHANGHAI);
        ScheduledReport r = weekly();
        r.setNextRetryAt(Instant.parse("2026-12-21T01:15:00Z"));
        r.setRetryToken("2026-W52");
        r.setRetryCount(1);

        assertThat(ScheduledReportSchedule.retryPending(r, SHANGHAI, now)).isTrue();
        // A retry scheduled near the period boundary still belongs to the failed period.
        r.setRetryToken("2026-W51");
        assertThat(ScheduledReportSchedule.retryPending(r, SHANGHAI, now)).isTrue();
        r.setRetryToken(null);
        assertThat(ScheduledReportSchedule.retryPending(r, SHANGHAI, now)).isFalse();
        r.setRetryToken("2026-W52");
        r.setRetryCount(ScheduledReportService.MAX_RETRIES + 1);
        assertThat(ScheduledReportSchedule.retryPending(r, SHANGHAI, now)).isFalse();
    }

    @Test
    void nextSendUsesPendingRetryIncludingAnOlderPeriodToken() {
        ZonedDateTime now = ZonedDateTime.of(2026, 12, 21, 9, 10, 0, 0, SHANGHAI);
        ScheduledReport r = weekly();
        r.setNextRetryAt(Instant.parse("2026-12-21T01:15:00Z"));
        r.setRetryToken("2026-W52");
        r.setRetryCount(1);

        assertThat(ScheduledReportSchedule.nextSendAt(r, SHANGHAI, now).toInstant())
                .isEqualTo(Instant.parse("2026-12-21T01:15:00Z"));

        r.setRetryToken("2026-W51");
        assertThat(ScheduledReportSchedule.nextSendAt(r, SHANGHAI, now).toInstant())
                .isEqualTo(Instant.parse("2026-12-21T01:15:00Z"));

        r.setRetryToken(null);
        assertThat(ScheduledReportSchedule.nextSendAt(r, SHANGHAI, now).toInstant())
                .isEqualTo(Instant.parse("2026-12-21T01:30:00Z"));
    }

    @Test
    void anchorForTokenResolvesDailyWeeklyAndMonthlyScheduledInstants() {
        ScheduledReport daily = new ScheduledReport();
        daily.setPeriod("DAILY");
        daily.setSendTime("23:55");
        assertThat(ScheduledReportSchedule.anchorForToken(daily, "2026-12-24", SHANGHAI))
                .isEqualTo(ZonedDateTime.of(2026, 12, 24, 23, 55, 0, 0, SHANGHAI));

        ScheduledReport weeklyReport = weekly();
        assertThat(ScheduledReportSchedule.anchorForToken(weeklyReport, "2026-W52", SHANGHAI))
                .isEqualTo(ZonedDateTime.of(2026, 12, 21, 9, 30, 0, 0, SHANGHAI));

        ScheduledReport monthly = new ScheduledReport();
        monthly.setPeriod("MONTHLY");
        monthly.setSendTime("09:30");
        monthly.setMonthDay(21);
        assertThat(ScheduledReportSchedule.anchorForToken(monthly, "2026-11", SHANGHAI))
                .isEqualTo(ZonedDateTime.of(2026, 12, 21, 9, 30, 0, 0, SHANGHAI));
    }
}
