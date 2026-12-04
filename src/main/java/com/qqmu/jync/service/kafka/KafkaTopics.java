package com.qqmu.jync.service.kafka;

import java.util.Locale;

/**
 * Resolves a configured topic template into the concrete topic for one source table.
 *
 * <p>Supported placeholders are {@code {table}}, {@code {schema}} and {@code {projectId}}.
 * Values are sanitized to Kafka's legal topic alphabet instead of being rejected: source table
 * names routinely contain characters Kafka does not allow, and failing the whole project over
 * a punctuation mark would make the feature unusable. A template without placeholders keeps
 * every table in one topic.
 */
public final class KafkaTopics {

    public static final int MAX_LENGTH = 249;
    public static final String DEFAULT_TEMPLATE = "jync-changes";

    private KafkaTopics() {
    }

    public static String resolve(String template, Long projectId, String schema, String table) {
        String pattern = template == null || template.isBlank() ? DEFAULT_TEMPLATE : template;
        String value = pattern
                .replace("{projectId}", projectId == null ? "0" : projectId.toString())
                .replace("{schema}", sanitize(schema))
                .replace("{table}", sanitize(table));
        return check(value);
    }

    /** A safe concrete name for connectivity checks when the template still has placeholders. */
    public static boolean isLiteral(String template) {
        return template != null && !template.contains("{") && !template.contains("}");
    }

    public static String sample(String template) {
        // Validate against the longest values each placeholder can produce, not a short one:
        // otherwise a template that only overflows for a real 128-byte Oracle/DM identifier
        // or a 19-digit project id passes the form and fails on the first event.
        return resolve(template, Long.MAX_VALUE, "s".repeat(128), "t".repeat(128));
    }

    /** Validates a literal topic name (no placeholders) for a source subscription. */
    public static void validate(String value) {
        check(value);
    }

    static String check(String value) {
        String topic = value == null || value.isBlank() ? DEFAULT_TEMPLATE : value;
        if (".".equals(topic) || "..".equals(topic)) {
            throw new IllegalArgumentException("error.kafka.topic.invalid");
        }
        if (topic.length() > MAX_LENGTH) {
            throw new IllegalArgumentException("error.kafka.topic.tooLong");
        }
        for (int i = 0; i < topic.length(); i++) {
            char c = topic.charAt(i);
            boolean legal = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-';
            if (!legal) {
                throw new IllegalArgumentException("error.kafka.topic.invalid");
            }
        }
        return topic;
    }

    private static String sanitize(String value) {
        if (value == null || value.isBlank()) {
            return "unknown";
        }
        StringBuilder out = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean legal = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-';
            out.append(legal ? c : '_');
        }
        return out.toString().toLowerCase(Locale.ROOT);
    }
}
