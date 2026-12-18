package com.qqmu.jync.service.etl;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Evaluates a CONDITION node's small predicate.
 *
 * <p>Deliberately not a scripting engine: atoms compare a metric or an extracted variable with
 * a number or a quoted string; atoms combine with {@code AND} / {@code OR} (also {@code &&} /
 * {@code ||}) and parentheses. AND binds tighter than OR, evaluation never short-circuits, and
 * there are no property accesses or method calls, so no expression can read the JVM, the
 * metadata store or credentials. Metrics are aggregated from the node's direct predecessors;
 * variables written by upstream HTTP/QUERY nodes are addressed as {@code var.name}.
 */
public final class WorkflowCondition {

    /** Numeric metrics a condition may reference; names are case-insensitive. */
    public static final Set<String> METRICS = Set.of(
            "rowsread", "rowswritten", "durationms",
            "nodessucceeded", "nodesfailed", "nodestotal",
            "httpstatus", "httpelapsedms", "scriptrows",
            "hour", "minute", "dayofweek", "dayofmonth", "month");

    private WorkflowCondition() {
    }

    /**
     * @throws IllegalArgumentException with an i18n key when the expression is unusable
     */
    public static boolean evaluate(String expression, Map<String, Long> metrics) {
        return evaluate(expression, metrics, Map.of());
    }

    public static boolean evaluate(String expression, Map<String, Long> metrics,
                                   Map<String, String> variables) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("error.etl.workflow.condition.required");
        }
        List<Token> tokens = tokenize(expression);
        if (tokens.isEmpty()) {
            throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
        }
        Parser parser = new Parser(tokens);
        Node root = parser.parseExpression();
        if (!parser.atEnd()) {
            throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
        }
        return root.eval(metrics == null ? Map.of() : metrics,
                variables == null ? Map.of() : variables);
    }

    /** Whether a saved expression is syntactically usable, for save-time validation. */
    public static void validate(String expression) {
        evaluate(expression, Map.of(), Map.of());
    }

    private record Token(Kind kind, String text) {
    }

    private enum Kind {
        LPAREN, RPAREN, AND, OR, COMPARE, IDENT, NUMBER, STRING, END
    }

    private static List<Token> tokenize(String text) {
        List<Token> tokens = new ArrayList<>();
        int i = 0;
        int n = text.length();
        while (i < n) {
            char c = text.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '(') {
                tokens.add(new Token(Kind.LPAREN, "("));
                i++;
                continue;
            }
            if (c == ')') {
                tokens.add(new Token(Kind.RPAREN, ")"));
                i++;
                continue;
            }
            if (c == '&' && i + 1 < n && text.charAt(i + 1) == '&') {
                tokens.add(new Token(Kind.AND, "&&"));
                i += 2;
                continue;
            }
            if (c == '|' && i + 1 < n && text.charAt(i + 1) == '|') {
                tokens.add(new Token(Kind.OR, "||"));
                i += 2;
                continue;
            }
            if (i + 1 < n && (text.substring(i, i + 2).equals(">=")
                    || text.substring(i, i + 2).equals("<=")
                    || text.substring(i, i + 2).equals("==")
                    || text.substring(i, i + 2).equals("!="))) {
                tokens.add(new Token(Kind.COMPARE, text.substring(i, i + 2)));
                i += 2;
                continue;
            }
            if (c == '>' || c == '<' || c == '=') {
                tokens.add(new Token(Kind.COMPARE, String.valueOf(c)));
                i++;
                continue;
            }
            if (c == '"' || c == '\'') {
                char quote = c;
                StringBuilder value = new StringBuilder();
                i++;
                boolean closed = false;
                while (i < n) {
                    char ch = text.charAt(i++);
                    if (ch == '\\' && i < n) {
                        char esc = text.charAt(i++);
                        value.append(switch (esc) {
                            case 'n' -> '\n';
                            case 'r' -> '\r';
                            case 't' -> '\t';
                            default -> esc;
                        });
                    } else if (ch == quote) {
                        closed = true;
                        break;
                    } else {
                        value.append(ch);
                    }
                }
                if (!closed) {
                    throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
                }
                tokens.add(new Token(Kind.STRING, value.toString()));
                continue;
            }
            if (Character.isDigit(c) || (c == '-' && i + 1 < n
                    && Character.isDigit(text.charAt(i + 1)))) {
                int start = i++;
                while (i < n && Character.isDigit(text.charAt(i))) {
                    i++;
                }
                tokens.add(new Token(Kind.NUMBER, text.substring(start, i)));
                continue;
            }
            if (Character.isLetter(c) || c == '_') {
                int start = i++;
                while (i < n && (Character.isLetterOrDigit(text.charAt(i))
                        || text.charAt(i) == '_' || text.charAt(i) == '.')) {
                    i++;
                }
                String word = text.substring(start, i);
                boolean standalone = (start == 0
                        || !isWordChar(text.charAt(start - 1)))
                        && (i >= n || !isWordChar(text.charAt(i)));
                if (standalone && "AND".equalsIgnoreCase(word)) {
                    tokens.add(new Token(Kind.AND, word));
                } else if (standalone && "OR".equalsIgnoreCase(word)) {
                    tokens.add(new Token(Kind.OR, word));
                } else {
                    tokens.add(new Token(Kind.IDENT, word));
                }
                continue;
            }
            throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
        }
        return tokens;
    }

    private static boolean isWordChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

    private interface Node {
        boolean eval(Map<String, Long> metrics, Map<String, String> vars);
    }

    private record And(Node left, Node right) implements Node {
        @Override
        public boolean eval(Map<String, Long> metrics, Map<String, String> vars) {
            boolean a = left.eval(metrics, vars);
            boolean b = right.eval(metrics, vars);
            return a && b;
        }
    }

    private record Or(Node left, Node right) implements Node {
        @Override
        public boolean eval(Map<String, Long> metrics, Map<String, String> vars) {
            boolean a = left.eval(metrics, vars);
            boolean b = right.eval(metrics, vars);
            return a || b;
        }
    }

    private record Atom(String metric, String op, String literal, boolean string, boolean variable)
            implements Node {
        @Override
        public boolean eval(Map<String, Long> metrics, Map<String, String> vars) {
            if (!variable) {
                long left = metrics.getOrDefault(metric, 0L);
                if (string) {
                    try {
                        rightLong(literal);
                    } catch (NumberFormatException e) {
                        throw new IllegalArgumentException(
                                "error.etl.workflow.condition.invalid");
                    }
                }
                long right = parseLong(literal);
                return switch (op) {
                    case ">" -> left > right;
                    case ">=" -> left >= right;
                    case "<" -> left < right;
                    case "<=" -> left <= right;
                    case "!=" -> left != right;
                    default -> left == right;
                };
            }
            String left = vars.getOrDefault(metric, "");
            if (!string) {
                try {
                    long l = parseLong(left);
                    long r = parseLong(literal);
                    return switch (op) {
                        case ">" -> l > r;
                        case ">=" -> l >= r;
                        case "<" -> l < r;
                        case "<=" -> l <= r;
                        case "!=" -> l != r;
                        default -> l == r;
                    };
                } catch (NumberFormatException ignored) {
                    // Fall through to text comparison; an empty/non-numeric value is text.
                }
            }
            int cmp = left.compareTo(literal);
            return switch (op) {
                case ">" -> cmp > 0;
                case ">=" -> cmp >= 0;
                case "<" -> cmp < 0;
                case "<=" -> cmp <= 0;
                case "!=" -> cmp != 0;
                default -> cmp == 0;
            };
        }
    }

    private static long parseLong(String text) {
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
        }
    }

    private static long rightLong(String text) {
        return Long.parseLong(text);
    }

    private static final class Parser {
        private final List<Token> tokens;
        private int pos = 0;

        Parser(List<Token> tokens) {
            this.tokens = tokens;
        }

        boolean atEnd() {
            return pos >= tokens.size();
        }

        private Token peek() {
            return pos < tokens.size() ? tokens.get(pos) : null;
        }

        private Token next() {
            if (pos >= tokens.size()) {
                throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
            }
            return tokens.get(pos++);
        }

        Node parseExpression() {
            Node left = parseAnd();
            while (peek() != null && peek().kind() == Kind.OR) {
                next();
                Node right = parseAnd();
                left = new Or(left, right);
            }
            return left;
        }

        private Node parseAnd() {
            Node left = parsePrimary();
            while (peek() != null && peek().kind() == Kind.AND) {
                next();
                Node right = parsePrimary();
                left = new And(left, right);
            }
            return left;
        }

        private Node parsePrimary() {
            Token token = peek();
            if (token == null) {
                throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
            }
            if (token.kind() == Kind.LPAREN) {
                next();
                Node inner = parseExpression();
                Token close = peek();
                if (close == null || close.kind() != Kind.RPAREN) {
                    throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
                }
                next();
                return inner;
            }
            return parseAtom();
        }

        private Node parseAtom() {
            Token ident = next();
            if (ident.kind() != Kind.IDENT) {
                throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
            }
            Token op = next();
            if (op.kind() != Kind.COMPARE) {
                throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
            }
            Token literal = next();
            if (literal.kind() != Kind.NUMBER && literal.kind() != Kind.STRING) {
                throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
            }
            String name = ident.text().toLowerCase(Locale.ROOT);
            boolean variable = name.startsWith("var.");
            if (variable && (name.length() <= 4 || name.endsWith("."))) {
                throw new IllegalArgumentException("error.etl.workflow.condition.invalid");
            }
            if (!variable && !METRICS.contains(name)) {
                throw new IllegalArgumentException(
                        "error.etl.workflow.condition.metric:" + ident.text());
            }
            return new Atom(name, op.text(), literal.text(),
                    literal.kind() == Kind.STRING, variable);
        }
    }
}
