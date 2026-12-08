package com.qqmu.jync.service.etl;

import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Evaluates a CONDITION node's small numeric predicate.
 *
 * <p>Deliberately not a scripting engine: the expression is
 * {@code <metric> <op> <number>}, with the metrics aggregated from the node's direct
 * predecessors. No property access, calls or text concatenation means no expression can read
 * the JVM, the metadata store or an operator's credentials.
 */
public final class WorkflowCondition {

    /** Metrics a condition may reference; names are case-insensitive. */
    public static final Set<String> METRICS = Set.of(
            "rowsread", "rowswritten", "durationms",
            "nodessucceeded", "nodesfailed", "nodestotal");

    private static final Pattern EXPRESSION = Pattern.compile(
            "^\\s*([A-Za-z][A-Za-z0-9_]*)\\s*(>=|<=|==|!=|=|>|<)\\s*(-?\\d+)\\s*$");

    private WorkflowCondition() {
    }

    /**
     * @throws IllegalArgumentException with an i18n key when the expression is unusable
     */
    public static boolean evaluate(String expression, Map<String, Long> metrics) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("error.etl.workflow.condition.required");
        }
        Matcher matcher = EXPRESSION.matcher(expression);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
        }
        String metric = matcher.group(1).toLowerCase(Locale.ROOT);
        if (!METRICS.contains(metric)) {
            throw new IllegalArgumentException(
                    "error.etl.workflow.condition.metric:" + matcher.group(1));
        }
        long left = metrics == null ? 0L : metrics.getOrDefault(metric, 0L);
        long right;
        try {
            right = Long.parseLong(matcher.group(3));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
        }
        return switch (matcher.group(2)) {
            case ">" -> left > right;
            case ">=" -> left >= right;
            case "<" -> left < right;
            case "<=" -> left <= right;
            case "!=" -> left != right;
            default -> left == right; // "==" and "="
        };
    }

    /** Whether a saved expression is syntactically usable, for save-time validation. */
    public static void validate(String expression) {
        // Evaluate against empty metrics: parsing errors surface, the outcome is irrelevant.
        evaluate(expression, Map.of());
    }
}
