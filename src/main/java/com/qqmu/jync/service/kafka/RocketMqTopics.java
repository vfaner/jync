package com.qqmu.jync.service.kafka;

import java.util.Locale;

/**
 * Resolves a configured topic template into a RocketMQ topic.
 *
 * <p>RocketMQ accepts a narrower alphabet than Kafka (no dots) and caps topic names at 127
 * characters, so a Kafka-valid template such as {@code jync.changes} would fail at send time.
 * Placeholder values are sanitized to the RocketMQ alphabet for the same reason
 * {@link KafkaTopics} sanitizes them for Kafka: a source table name routinely contains
 * characters the broker rejects.
 */
public final class RocketMqTopics {

    public static final int MAX_LENGTH = 127;

    private RocketMqTopics() {
    }

    public static String resolve(String template, Long projectId, String schema, String table) {
        String pattern = template == null || template.isBlank()
                ? KafkaTopics.DEFAULT_TEMPLATE : template;
        String value = pattern
                .replace("{projectId}", projectId == null ? "0" : projectId.toString())
                .replace("{schema}", sanitize(schema))
                .replace("{table}", sanitize(table));
        return check(value);
    }

    /**
     * A concrete name for validating the template's own characters and literal length.
     *
     * <p>Unlike Kafka's 249-character limit, 127 leaves no room for a prefix plus a maximum
     * 128-character table name, so a worst-case sample would reject every {@code {table}}
     * template. Validate a representative name here; {@link #resolve} still rejects a concrete
     * topic that overflows at event time.
     */
    public static String sample(String template) {
        return resolve(template, 1L, "schema", "orders");
    }

    /**
     * Validates a source subscription tag expression: blank or "*" selects everything;
     * otherwise tags are separated by "||", each made of letters/digits/underscore/dash and
     * the whole expression limited to 256 characters. Returns the trimmed value.
     */
    public static String validateTags(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.length() > 256) {
            throw new IllegalArgumentException("error.project.mqSource.tags.invalid");
        }
        if ("*".equals(trimmed)) {
            return trimmed;
        }
        String[] tags = trimmed.split("\\|\\|", -1);
        java.util.List<String> normalized = new java.util.ArrayList<>(tags.length);
        for (String tag : tags) {
            String clean = tag.trim();
            if (clean.isEmpty() || !clean.matches("[A-Za-z0-9_-]{1,256}")) {
                throw new IllegalArgumentException("error.project.mqSource.tags.invalid");
            }
            normalized.add(clean);
        }
        return String.join("||", normalized);
    }

    /** Validates a literal topic name (no placeholders) for a source subscription. */
    public static String validate(String value) {
        return check(value);
    }

    static String check(String value) {
        String topic = value == null || value.isBlank() ? KafkaTopics.DEFAULT_TEMPLATE : value;
        if (topic.length() > MAX_LENGTH) {
            throw new IllegalArgumentException("error.mq.rocketmq.topic.tooLong");
        }
        for (int i = 0; i < topic.length(); i++) {
            if (!isLegal(topic.charAt(i))) {
                throw new IllegalArgumentException("error.mq.rocketmq.topic.invalid");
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
            out.append(isLegal(c) ? c : '_');
        }
        return out.toString().toLowerCase(Locale.ROOT);
    }

    /** RocketMQ's documented topic alphabet: alphanumerics plus {@code _ - % |}. */
    private static boolean isLegal(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '%' || c == '|';
    }
}
