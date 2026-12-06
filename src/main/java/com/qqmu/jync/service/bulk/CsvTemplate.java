package com.qqmu.jync.service.bulk;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Localized headers for the downloadable import templates.
 *
 * <p>The template follows the UI language, but the importer always speaks the canonical
 * (English) column names: {@link #canonical} maps a downloaded header back, so a template
 * fetched in Chinese imports unchanged. Unknown headers pass through untouched and are then
 * reported by each service's required-header check.
 */
public final class CsvTemplate {

    private CsvTemplate() {
    }

    /** True for Simplified Chinese; every other locale keeps the canonical names. */
    public static boolean chinese(Locale locale) {
        return locale != null && "zh".equalsIgnoreCase(locale.getLanguage());
    }

    public static String header(List<String> columns, Map<String, String> chineseNames,
                                Locale locale) {
        if (!chinese(locale)) {
            return String.join(",", columns);
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(chineseNames.getOrDefault(columns.get(i), columns.get(i)));
        }
        return sb.toString();
    }

    /**
     * Maps one header cell back to its canonical column name: a Chinese display name, or the
     * lower-cased cell itself (the parser already lower-cases headers).
     */
    public static String canonical(String header, Map<String, String> chineseNames) {
        String value = header == null ? "" : header.trim();
        for (Map.Entry<String, String> entry : chineseNames.entrySet()) {
            // The parser lower-cases every header, so display names carrying Latin letters
            // (取数SQL, 自定义URL, Cron) only match case-insensitively.
            if (entry.getValue().equalsIgnoreCase(value)) {
                // Canonical keys are compared lower-cased everywhere (the parser lower-cases
                // English headers), so the mapped form has to be lower-cased too.
                return entry.getKey().toLowerCase(Locale.ROOT);
            }
        }
        return value.toLowerCase(Locale.ROOT);
    }
}
