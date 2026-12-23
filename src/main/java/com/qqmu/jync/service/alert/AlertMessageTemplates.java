package com.qqmu.jync.service.alert;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

/**
 * The optional user-authored alert text. Variables are plain {@code {name}} tokens; unknown
 * tokens are left untouched so a stray brace never silently swallows text. The default
 * formats (what users had before the template existed) live in the i18n bundles; a template
 * replaces BOTH the alert and the recovery line, which is why {@code {kind}} exists — it
 * renders the localized 告警/恢复 word.
 */
public final class AlertMessageTemplates {

    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT);
    private static final DateTimeFormatter ISO_TIME = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

    /** Known template variables; unknown braces stay untouched. */
    private static final java.util.regex.Pattern TOKEN = java.util.regex.Pattern.compile(
            "\\{(kind|kindCode|category|categoryCode|group|projectId|subject|object|detail|time|timeIso)\\}");

    private AlertMessageTemplates() {
    }

    /** Renders a template; null/blank input means "use the built-in default text". */
    public static String render(String template, String kind, String category, String subject,
                                String object, String detail, Instant at, ZoneId zone) {
        return render(template, kind, null, category, null, null, null, subject, object, detail,
                at, zone);
    }

    /**
     * Full renderer used by alerts, recoveries and completion notices. {@code kindCode} /
     * {@code categoryCode} / {@code group} / {@code projectId} are machine-friendly values
     * for webhook routing; callers pass blank when the concept does not apply.
     */
    public static String render(String template, String kind, String kindCode, String category,
                                String categoryCode, String group, String projectId,
                                String subject, String object, String detail, Instant at,
                                ZoneId zone) {
        if (template == null || template.isBlank()) {
            return null;
        }
        ZoneId effectiveZone = zone == null ? ZoneId.systemDefault() : zone;
        java.time.ZonedDateTime zoned = (at == null ? Instant.now() : at).atZone(effectiveZone);
        String time = TIME.format(zoned);
        String timeIso = ISO_TIME.format(zoned);
        // One pass, so a value containing "{time}" (say, a detail string) is never expanded
        // again — chained replace() made the result depend on token order.
        java.util.regex.Matcher m = TOKEN.matcher(template);
        StringBuilder out = new StringBuilder(template.length() + 32);
        while (m.find()) {
            String value = switch (m.group(1)) {
                case "kind" -> safe(kind);
                case "kindCode" -> safe(kindCode);
                case "category" -> safe(category);
                case "categoryCode" -> safe(categoryCode);
                case "group" -> safe(group);
                case "projectId" -> safe(projectId);
                case "subject" -> safe(subject);
                case "object" -> safe(object);
                case "detail" -> safe(detail);
                case "timeIso" -> timeIso;
                default -> time;
            };
            m.appendReplacement(out, java.util.regex.Matcher.quoteReplacement(value));
        }
        m.appendTail(out);
        return out.toString();
    }

    private static String safe(String value) {
        return value == null ? "" : value;
    }
}
