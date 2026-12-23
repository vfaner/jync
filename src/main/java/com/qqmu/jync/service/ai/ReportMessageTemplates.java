package com.qqmu.jync.service.ai;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * User-authored scheduled-report text. Variables are plain {@code {name}} tokens; unknown
 * tokens stay untouched, matching {@code AlertMessageTemplates}. The template receives the
 * report's already-built facts and summary, so it only controls presentation (headers,
 * separators, robot keywords in the configured language).
 */
public final class ReportMessageTemplates {

    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT);
    private static final DateTimeFormatter ISO_TIME = DateTimeFormatter.ISO_OFFSET_DATE_TIME;
    private static final Pattern TOKEN = Pattern.compile(
            "\\{(header|period|periodCode|range|conclusion|summary|facts|time|timeIso)\\}");

    private ReportMessageTemplates() {
    }

    public static String render(String template, String header, String period, String periodCode,
                                String range, String summary, String facts, Instant at,
                                ZoneId zone) {
        return render(template, header, period, periodCode, range, summary, summary, facts,
                at, zone);
    }

    public static String render(String template, String header, String period, String periodCode,
                                String range, String conclusion, String summary, String facts,
                                Instant at, ZoneId zone) {
        if (template == null || template.isBlank()) {
            return null;
        }
        ZoneId effectiveZone = zone == null ? ZoneId.systemDefault() : zone;
        ZonedDateTime zoned = (at == null ? Instant.now() : at).atZone(effectiveZone);
        String time = TIME.format(zoned);
        String timeIso = ISO_TIME.format(zoned);
        Matcher m = TOKEN.matcher(template);
        StringBuilder out = new StringBuilder(template.length() + 64);
        while (m.find()) {
            String value = switch (m.group(1)) {
                case "header" -> safe(header);
                case "period" -> safe(period);
                case "periodCode" -> safe(periodCode);
                case "range" -> safe(range);
                case "conclusion" -> safe(conclusion);
                case "summary" -> safe(summary);
                case "facts" -> safe(facts);
                case "timeIso" -> timeIso;
                default -> time;
            };
            m.appendReplacement(out, Matcher.quoteReplacement(value));
        }
        m.appendTail(out);
        return out.toString();
    }

    private static String safe(String value) {
        return value == null ? "" : value;
    }
}
