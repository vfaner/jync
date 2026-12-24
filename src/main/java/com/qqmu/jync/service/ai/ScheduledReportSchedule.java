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
     * Whether a retry is still pending. A retry can cross the period boundary (a daily
     * report failing at 23:55 retries after midnight), so the stored retry token is allowed
     * to differ from the current period; only a missing token or an exhausted budget makes
     * it irrelevant.
     */
    public static boolean retryPending(ScheduledReport report, ZoneId zone, ZonedDateTime now) {
        if (report == null || report.getNextRetryAt() == null || zone == null || now == null
                || report.retryCountOrDefault() > ScheduledReportService.MAX_RETRIES) {
            return false;
        }
        if (report.getRetryToken() == null || report.getRetryToken().isBlank()) {
            return false;
        }
        // A retry may cross the period boundary, but a stale pending retry from days/months
        // ago must not hide the next regular schedule.
        return !report.getNextRetryAt().isBefore(now.toInstant().minus(java.time.Duration.ofHours(24)));
    }

    /**
     * Scheduled instant for a stored period token (used to resend a failed period after its
     * boundary, and to keep the retry marker token consistent with the report window).
     */
    public static ZonedDateTime anchorForToken(ScheduledReport report, String token,
                                               ZoneId zone) {
        if (report == null || token == null || token.isBlank() || zone == null) {
            return null;
        }
        LocalTime time;
        try {
            String text = report.sendTimeOrDefault();
            time = text == null || text.isBlank() ? LocalTime.of(9, 0)
                    : LocalTime.parse(text);
        } catch (RuntimeException e) {
            time = LocalTime.of(9, 0);
        }
        try {
            String period = report.periodOrDefault();
            if ("WEEKLY".equals(period)) {
                String[] parts = token.trim().split("-W");
                if (parts.length != 2) {
                    return null;
                }
                int year = Integer.parseInt(parts[0]);
                int week = Integer.parseInt(parts[1]);
                LocalDate monday = LocalDate.of(year, 1, 4)
                        .with(java.time.temporal.ChronoField.DAY_OF_WEEK, 1)
                        .plusWeeks(week - 1L);
                LocalDate date = monday.plusDays(report.weekdayOrDefault() - 1L);
                return date.atTime(time).atZone(zone);
            }
            if ("MONTHLY".equals(period)) {
                YearMonth periodMonth = YearMonth.parse(token.trim());
                int day = Math.min(28, Math.max(1, report.monthDayOrDefault()));
                LocalDate date = periodMonth.plusMonths(1).atDay(day);
                return date.atTime(time).atZone(zone);
            }
            LocalDate date = LocalDate.parse(token.trim(), DATE);
            return date.atTime(time).atZone(zone);
        } catch (RuntimeException e) {
            return null;
        }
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
