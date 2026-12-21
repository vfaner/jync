package com.qqmu.jync.service.etl;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Component;

import com.qqmu.jync.util.ErrorAdviceSuffixes;
import com.qqmu.jync.util.UniqueConflictMessages;

/**
 * Renders an ETL task's or batch's stored run summary in the page's language.
 *
 * <p>The runner stores a compact summary when a run ends:
 * {@code SUCCESS read=10 written=10}, {@code FAILED side=TARGET error=...}, or a batch's
 * {@code PARTIAL members=2 ok=1 failed=1 skipped=0 read=5 written=5}. Printing it raw made a
 * Chinese page show English labels; translating only the {@code error=} key also left the
 * success summary untranslated. This helper parses the known summary shape and translates its
 * labels, while leaving column names, driver messages and unknown formats exactly as stored.
 *
 * <p>A driver message on the error tail is deliberately not rewritten: the database's own
 * words are what an operator needs to diagnose it. For a program failure the tail is one of
 * our {@code error.etl.*} keys, optionally followed by {@code :column}; that key is translated
 * and the column remains visible.
 */
@Component("etlResultText")
public class EtlResultText {

    /** Returned by {@link MessageSource#getMessage} for a key a bundle does not define. */
    private static final String MISSING = "\u0000missing\u0000";

    /** Where the composers ({@code record}, {@code recordCrash}) put the run's message. */
    private static final String ERROR_MARK = " error=";

    private static final String SEP = " · ";

    private static final Set<String> SUCCESS_KEYS =
            Set.of("members", "read", "written", "skipped");
    private static final Set<String> PARTIAL_KEYS =
            Set.of("members", "ok", "failed", "skipped", "read", "written");
    private static final Set<String> FAILURE_KEYS =
            Set.of("side", "skipped", "members", "ok", "failed", "read", "written");

    private final MessageSource messageSource;

    public EtlResultText(MessageSource messageSource) {
        this.messageSource = messageSource;
    }

    /**
     * The column labels a task run had to skip, for badge rendering. Empty when the stored
     * summary carries none; a batch summary reports a member count in the same slot, so it is
     * deliberately not parsed as column names.
     */
    public List<String> skippedColumns(String raw) {
        if (raw == null) {
            return List.of();
        }
        int space = raw.indexOf(' ');
        if (space <= 0) {
            return List.of();
        }
        String kind = raw.substring(0, space);
        if (!"SUCCESS".equals(kind) && !"FAILED".equals(kind)
                && !"PARTIAL".equals(kind) && !"CANCELED".equals(kind)) {
            return List.of();
        }
        if (raw.contains(" members=")) {
            return List.of();
        }
        int at = raw.indexOf(" skipped=");
        if (at < 0) {
            return List.of();
        }
        int start = at + " skipped=".length();
        int end = raw.indexOf(' ', start);
        String value = (end < 0 ? raw.substring(start) : raw.substring(start, end)).trim();
        if (value.isEmpty() || "0".equals(value)) {
            return List.of();
        }
        return Arrays.stream(value.split(","))
                .map(String::trim).filter(column -> !column.isEmpty()).toList();
    }

    /** Display form for the request's language; {@code null} stays {@code null}. */
    public String display(String raw) {
        return display(raw, LocaleContextHolder.getLocale());
    }

    /** Explicit-locale variant used by the AI tools, which carry their own language. */
    public String display(String raw, Locale locale) {
        if (raw == null) {
            return null;
        }
        String summary = localizeSummary(raw, locale);
        if (summary != null) {
            return summary;
        }
        return translateErrorTail(raw, locale);
    }

    /**
     * Returns the localized summary for the three formats this application writes, or null
     * when the string is not one of them (a future format or a driver's legacy text): the
     * caller then falls back to the old error-tail translation instead of guessing.
     */
    private String localizeSummary(String raw, Locale locale) {
        int space = raw.indexOf(' ');
        if (space <= 0) {
            return null;
        }
        String kind = raw.substring(0, space);
        String rest = raw.substring(space + 1);
        Map<String, String> values;
        String error = null;

        if ("FAILED".equals(kind) || "CANCELED".equals(kind)) {
            int errorAt = rest.indexOf(ERROR_MARK);
            String head = errorAt < 0 ? rest : rest.substring(0, errorAt);
            if (errorAt >= 0) {
                error = rest.substring(errorAt + ERROR_MARK.length());
            } else if (rest.startsWith("error=")) {
                // recordCrash and failures without a side put the marker at the start.
                head = "";
                error = rest.substring("error=".length());
            }
            values = parsePairs(head, "FAILED".equals(kind) ? FAILURE_KEYS : PARTIAL_KEYS);
        } else if ("SUCCESS".equals(kind)) {
            values = parsePairs(rest, SUCCESS_KEYS);
        } else if ("PARTIAL".equals(kind)) {
            values = parsePairs(rest, PARTIAL_KEYS);
        } else {
            return null;
        }
        if (values == null) {
            return null;
        }

        List<String> parts = new ArrayList<>();
        parts.add(message("etl.result.status." + kind, locale));
        if ("SUCCESS".equals(kind) || "PARTIAL".equals(kind) || "CANCELED".equals(kind)) {
            boolean batch = values.containsKey("members");
            add(parts, values, "members", "etl.result.label.members", locale);
            if ("PARTIAL".equals(kind) || ("CANCELED".equals(kind) && batch)) {
                add(parts, values, "ok", "etl.result.label.ok", locale);
                add(parts, values, "failed", "etl.result.label.failed", locale);
                add(parts, values, "skipped", "etl.result.label.skipped", locale);
            }
            add(parts, values, "read", "etl.result.label.read", locale);
            add(parts, values, "written", "etl.result.label.written", locale);
            if ("SUCCESS".equals(kind) || ("CANCELED".equals(kind) && !batch)) {
                add(parts, values, "skipped", "etl.result.label.skippedColumns", locale);
            }
            if ("CANCELED".equals(kind) && error != null) {
                String errorText = localizeError(error, locale);
                if (errorText == null) {
                    return null;
                }
                parts.add(message("etl.result.error", locale, errorText));
            }
            return String.join(SEP, parts);
        }

        // A whole batch failed: show the member counts instead of the single-task side/columns.
        if (values.containsKey("members")) {
            add(parts, values, "members", "etl.result.label.members", locale);
            add(parts, values, "ok", "etl.result.label.ok", locale);
            add(parts, values, "failed", "etl.result.label.failed", locale);
            add(parts, values, "skipped", "etl.result.label.skipped", locale);
            add(parts, values, "read", "etl.result.label.read", locale);
            add(parts, values, "written", "etl.result.label.written", locale);
            if (error != null) {
                String errorText = localizeError(error, locale);
                if (errorText == null) {
                    return null;
                }
                parts.add(message("etl.result.error", locale, errorText));
            }
            return String.join(SEP, parts);
        }

        // FAILED: name the side first, then the skipped columns and the error. A crash before
        // the copy loop has no side; it is still a localizable failed summary.
        String side = values.get("side");
        if (side != null && !side.isBlank()) {
            String sideText = messageSource.getMessage(
                    "etl.result.side." + side, null, side, locale);
            parts.add(message("etl.result.label.side", locale, sideText));
        }
        add(parts, values, "skipped", "etl.result.label.skippedColumns", locale);
        if (error != null) {
            String errorText = localizeError(error, locale);
            if (errorText == null) {
                // An unknown program key must not be half-translated; keep the raw line.
                return null;
            }
            parts.add(message("etl.result.error", locale, errorText));
        }
        return String.join(SEP, parts);
    }

    private void add(List<String> parts, Map<String, String> values, String key,
                            String messageKey, Locale locale) {
        String value = values.get(key);
        if (value != null && !value.isBlank()) {
            parts.add(message(messageKey, locale, value));
        }
    }

    private String message(String key, Locale locale, Object... args) {
        return messageSource.getMessage(key, args.length == 0 ? null : args, key, locale);
    }

    private String localizeError(String error, Locale locale) {
        int colon = error.indexOf(':');
        String key = colon < 0 ? error : error.substring(0, colon);
        String suffix = colon < 0 ? "" : error.substring(colon + 1);
        String text = messageSource.getMessage(key, null, MISSING, locale);
        if (!MISSING.equals(text)) {
            if (!suffix.isEmpty() && text.contains("{0}")) {
                String formatted = messageSource.getMessage(key, new Object[]{suffix},
                        MISSING, locale);
                if (!MISSING.equals(formatted)) {
                    return localizeAdvice(formatted, locale);
                }
            }
            return localizeAdvice(suffix.isEmpty() ? text : text + " " + suffix, locale);
        }
        // A key-shaped tail is a program failure whose bundle entry is missing. Returning
        // null makes the caller preserve the original line instead of exposing a half merge.
        return key.startsWith("error.") ? null : localizeAdvice(error, locale);
    }

    /** Rewrites recognized unique conflicts, then translates the fixed remedy sentence. */
    private String localizeAdvice(String text, Locale locale) {
        String unique = UniqueConflictMessages.rewrite(text, locale, (key, loc, args) -> {
            String value = messageSource.getMessage(key, args, MISSING, loc);
            return MISSING.equals(value) ? null : value;
        });
        if (unique != null) {
            return unique;
        }
        return ErrorAdviceSuffixes.localize(text, locale, (key, loc) -> {
            String value = messageSource.getMessage(key, null, MISSING, loc);
            return MISSING.equals(value) ? null : value;
        });
    }

    private static Map<String, String> parsePairs(String text, Set<String> allowed) {
        if (text.isBlank()) {
            return Map.of();
        }
        Map<String, String> values = new LinkedHashMap<>();
        for (String token : text.trim().split("\\s+")) {
            int eq = token.indexOf('=');
            if (eq <= 0 || eq == token.length() - 1) {
                return null;
            }
            String key = token.substring(0, eq);
            if (!allowed.contains(key) || values.put(key, token.substring(eq + 1)) != null) {
                return null;
            }
        }
        return values;
    }

    /** Legacy fallback: translate only the program key after {@code error=}. */
    private String translateErrorTail(String raw, Locale locale) {
        int at = raw.indexOf(ERROR_MARK);
        if (at < 0) {
            return raw;
        }
        int start = at + ERROR_MARK.length();
        String error = raw.substring(start);
        int colon = error.indexOf(':');
        String key = colon < 0 ? error : error.substring(0, colon);
        String suffix = colon < 0 ? "" : error.substring(colon + 1);
        String text = messageSource.getMessage(key, null, MISSING, locale);
        if (MISSING.equals(text)) {
            return localizeAdvice(raw, locale);
        }
        String rendered = suffix.isEmpty() ? text : text + " " + suffix;
        if (!suffix.isEmpty() && text.contains("{0}")) {
            String formatted = messageSource.getMessage(key, new Object[]{suffix},
                    MISSING, locale);
            if (!MISSING.equals(formatted)) {
                rendered = formatted;
            }
        }
        return localizeAdvice(raw.substring(0, start) + rendered, locale);
    }
}
