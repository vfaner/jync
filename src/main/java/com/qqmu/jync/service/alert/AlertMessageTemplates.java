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

    /** Known template variables; unknown braces stay untouched. */
    private static final java.util.regex.Pattern TOKEN =
            java.util.regex.Pattern.compile("\\{(kind|category|subject|object|detail|time)\\}");

    private AlertMessageTemplates() {
    }

    /** Renders a template; null/blank input means "use the built-in default text". */
    public static String render(String template, String kind, String category, String subject,
                                String object, String detail, Instant at, ZoneId zone) {
        if (template == null || template.isBlank()) {
            return null;
        }
        String time = TIME.format((at == null ? Instant.now() : at)
                .atZone(zone == null ? ZoneId.systemDefault() : zone));
        // One pass, so a value containing "{time}" (say, a detail string) is never expanded
        // again — chained replace() made the result depend on token order.
        java.util.regex.Matcher m = TOKEN.matcher(template);
        StringBuilder out = new StringBuilder(template.length() + 32);
        while (m.find()) {
            String value = switch (m.group(1)) {
                case "kind" -> safe(kind);
                case "category" -> safe(category);
                case "subject" -> safe(subject);
                case "object" -> safe(object);
                case "detail" -> safe(detail);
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
