package com.qqmu.jync.service.etl;

import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Evaluates a CONDITION node's small numeric predicate.
 *
 * <p>Deliberately not a scripting engine: an atom is {@code <metric> <op> <number>}, atoms
 * combine with {@code AND} / {@code OR} (also {@code &&} / {@code ||}), and AND binds tighter
 * than OR. There are no parentheses, property accesses, calls or text concatenation, so no
 * expression can read the JVM, the metadata store or an operator's credentials. Metrics are
 * aggregated from the node's direct predecessors.
 *
 * <p>Evaluation never short-circuits: a malformed atom anywhere in the expression must be
 * reported by {@link #validate}, not hidden behind an earlier false branch.
 */
public final class WorkflowCondition {

    /** Metrics a condition may reference; names are case-insensitive. */
    public static final Set<String> METRICS = Set.of(
            "rowsread", "rowswritten", "durationms",
            "nodessucceeded", "nodesfailed", "nodestotal");

    private static final Pattern ATOM = Pattern.compile(
            "^\\s*([A-Za-z][A-Za-z0-9_]*)\\s*(>=|<=|==|!=|=|>|<)\\s*(-?\\d+)\\s*$");

    /** Keyword operators need surrounding spaces so they cannot clip a metric name. */
    private static final Pattern OR_SPLIT =
            Pattern.compile("\\s+OR\\s+|\\|\\|", Pattern.CASE_INSENSITIVE);
    private static final Pattern AND_SPLIT =
            Pattern.compile("\\s+AND\\s+|&&", Pattern.CASE_INSENSITIVE);

    private WorkflowCondition() {
    }

    /**
     * @throws IllegalArgumentException with an i18n key when the expression is unusable
     */
    public static boolean evaluate(String expression, Map<String, Long> metrics) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("error.etl.workflow.condition.required");
        }
        boolean result = false;
        // -1 keeps trailing empty parts, so "a > 1 OR" is an error instead of silently
        // losing its dangling operator.
        for (String orPart : OR_SPLIT.split(expression.trim(), -1)) {
            boolean group = true;
            for (String atom : AND_SPLIT.split(orPart, -1)) {
                // No short-circuit: every atom is parsed, so validate() reports a malformed
                // tail even when an earlier atom already decided the outcome.
                if (!evaluateAtom(atom, metrics)) {
                    group = false;
                }
            }
            if (group) {
                result = true;
            }
        }
        return result;
    }

    private static boolean evaluateAtom(String atom, Map<String, Long> metrics) {
        Matcher matcher = ATOM.matcher(atom);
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
