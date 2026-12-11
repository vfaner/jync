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
        return template
                .replace("{kind}", safe(kind))
                .replace("{category}", safe(category))
                .replace("{subject}", safe(subject))
                .replace("{object}", safe(object))
                .replace("{detail}", safe(detail))
                .replace("{time}", time);
    }

    private static String safe(String value) {
        return value == null ? "" : value;
    }
}
