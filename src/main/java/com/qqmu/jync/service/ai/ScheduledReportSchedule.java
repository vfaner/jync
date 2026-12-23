package com.qqmu.jync.service.ai;

import java.time.LocalDate;
import java.time.LocalTime;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.IsoFields;
import java.util.Locale;

import com.qqmu.jync.model.ScheduledReport;

/** Shared next-send calculation for the report list and the AI support tool. */
public final class ScheduledReportSchedule {

    private static final DateTimeFormatter FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
    private static final DateTimeFormatter DATE =
            DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private ScheduledReportSchedule() {
    }

    public static ZoneId zone(ScheduledReport report, String fallbackZone) {
        String configured = report == null ? fallbackZone
                : report.zoneOrDefault(fallbackZone);
        try {
            return ZoneId.of(configured);
        } catch (RuntimeException e) {
            if (fallbackZone != null) {
                try {
                    return ZoneId.of(fallbackZone);
                } catch (RuntimeException ignored) {
                }
            }
            return ZoneId.systemDefault();
        }
    }

    /** Period token shared by dispatch, retry state, list display and the AI tool. */
    public static String token(String period, ZonedDateTime now, ZoneId zone) {
        ZonedDateTime local = now.withZoneSameInstant(zone);
        return switch (period == null ? "DAILY" : period.toUpperCase(Locale.ROOT)) {
            case "WEEKLY" -> String.format(Locale.ROOT, "%04d-W%02d",
                    local.get(IsoFields.WEEK_BASED_YEAR),
                    local.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR));
            case "MONTHLY" -> YearMonth.from(local).minusMonths(1).toString();
            default -> DATE.format(local);
        };
    }

    /**
     * Whether a retry is still pending for the current period. A leftover retry from an
     * older period (or after the retry budget is spent) will never fire, so it must not hide
     * the next real schedule.
     */
    public static boolean retryPending(ScheduledReport report, ZoneId zone, ZonedDateTime now) {
        if (report == null || report.getNextRetryAt() == null || zone == null || now == null
                || report.retryCountOrDefault() > ScheduledReportService.MAX_RETRIES) {
            return false;
        }
        String token = token(report.periodOrDefault(), now, zone);
        return token.equals(report.getRetryToken());
    }

    public static boolean retryPending(ScheduledReport report, String fallbackZone) {
        if (report == null || !report.enabledOrFalse()) {
            return false;
        }
        ZoneId zone = zone(report, fallbackZone);
        return retryPending(report, zone, ZonedDateTime.now(zone));
    }

    public static String nextSendText(ScheduledReport report, String fallbackZone) {
        if (report == null || !report.enabledOrFalse()) {
            return null;
        }
        ZoneId zone = zone(report, fallbackZone);
        ZonedDateTime next = nextSendAt(report, zone, ZonedDateTime.now(zone));
        return FORMAT.format(next);
    }

    public static ZonedDateTime nextSendAt(ScheduledReport report, ZoneId zone,
                                           ZonedDateTime now) {
        ZonedDateTime local = now.withZoneSameInstant(zone);
        if (retryPending(report, zone, local)) {
            return report.getNextRetryAt().atZone(zone);
        }
        return nextScheduled(report, zone, local);
    }

    private static ZonedDateTime nextScheduled(ScheduledReport report, ZoneId zone,
                                               ZonedDateTime now) {
        LocalTime time;
        try {
            time = LocalTime.parse(report.sendTimeOrDefault());
        } catch (RuntimeException e) {
            time = LocalTime.of(9, 0);
        }
        LocalDate today = now.toLocalDate();
        String period = report.periodOrDefault();
        if ("WEEKLY".equals(period)) {
            int target = report.weekdayOrDefault();
            int days = (target - now.getDayOfWeek().getValue() + 7) % 7;
            ZonedDateTime candidate = today.plusDays(days).atTime(time).atZone(zone);
            return candidate.isAfter(now) ? candidate : candidate.plusWeeks(1);
        }
        if ("MONTHLY".equals(period)) {
            int day = report.monthDayOrDefault();
            YearMonth month = YearMonth.from(today);
            ZonedDateTime candidate = month.atDay(day).atTime(time).atZone(zone);
            if (candidate.isAfter(now)) {
                return candidate;
            }
            return month.plusMonths(1).atDay(day).atTime(time).atZone(zone);
        }
        ZonedDateTime candidate = today.atTime(time).atZone(zone);
        return candidate.isAfter(now) ? candidate : candidate.plusDays(1);
    }
}
