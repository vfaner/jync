package com.qqmu.jync.service.ai.support.tools;

import java.util.Locale;

import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.diagnostics.DiagnosticRedactor;
import com.qqmu.jync.service.etl.EtlResultText;

/**
 * Free text leaving a support tool for the external model.
 *
 * <p>Tool results are sent verbatim to a third-party provider. A driver error or a change-log
 * detail can carry a {@code jdbc:} URL with credentials, a bearer token or a password
 * assignment; {@link DiagnosticRedactor} already masks those for the diagnostics bundle, and
 * the same text must pass through it here. Masking runs before the cap, so a value that would
 * have been truncated away is already replaced by {@code <redacted>}; cutting a marker in half
 * is harmless.
 */
final class ToolText {

    /** docs/security-data-boundary.md promises error summaries of at most 200 characters. */
    static final int MAX_SUMMARY = 200;

    private ToolText() {
    }

    /**
     * Renders a stored ETL summary in the conversation's language. Unknown formats fall back
     * to the raw text, and a rendering failure must never fail the tool.
     */
    static String localized(EtlResultText texts, String raw, ToolContext ctx) {
        if (texts == null || raw == null) {
            return raw;
        }
        Locale locale = ctx != null && ctx.language() != null
                && ctx.language().toLowerCase(Locale.ROOT).startsWith("en")
                ? Locale.ENGLISH : Locale.SIMPLIFIED_CHINESE;
        try {
            String rendered = texts.display(raw, locale);
            return rendered == null ? raw : rendered;
        } catch (RuntimeException e) {
            return raw;
        }
    }

    static String safe(String text, int max) {
        if (text == null) {
            return null;
        }
        String redacted = DiagnosticRedactor.redactText(text);
        return redacted.length() > max ? redacted.substring(0, max) : redacted;
    }
}
