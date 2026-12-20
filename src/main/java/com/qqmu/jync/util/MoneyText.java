package com.qqmu.jync.util;

import java.math.BigDecimal;

/**
 * Parses the localized text form of a {@code money} value.
 *
 * <p>PostgreSQL prints money according to {@code lc_monetary}: {@code $1,234.56} or
 * {@code 1.234,56 €}, with parentheses for negatives. The last {@code '.'} or {@code ','}
 * is the decimal point only when followed by 1-2 fraction digits; locales with zero
 * fraction digits ({@code ￥1,234}) therefore keep every separator as thousands grouping.
 * This resolves both conventions without consulting the JVM locale.
 *
 * <p>Shared by the CDC literal parser and the full-load reader: before this, the full load
 * asked {@code getBigDecimal} for a money column, and pgjdbc could not parse the grouped
 * text, so any value at or above 1000 failed the table.
 */
public final class MoneyText {

    private MoneyText() {
    }

    /**
     * @throws NumberFormatException when the text carries no digits or is not a number
     */
    public static BigDecimal parse(String raw) {
        String body = raw.trim();
        boolean negative = body.startsWith("(") && body.endsWith(")");
        if (negative) {
            body = body.substring(1, body.length() - 1);
        }

        int lastSeparator = -1;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '.' || c == ',') {
                lastSeparator = i;
            }
        }
        // A money value has at most 2 fraction digits in the usual locales, but some
        // locales (ja_JP, for example) emit 0 fraction digits: ￥1,234 is one thousand two
        // hundred thirty-four, not 1.234. Treat the last separator as the decimal point
        // only when 1-2 digits follow it; otherwise every separator is grouping.
        boolean decimalSeparator = false;
        if (lastSeparator >= 0) {
            int fractionDigits = 0;
            for (int i = lastSeparator + 1; i < body.length(); i++) {
                if (Character.isDigit(body.charAt(i))) {
                    fractionDigits++;
                }
            }
            decimalSeparator = fractionDigits >= 1 && fractionDigits <= 2;
        }

        StringBuilder numeric = new StringBuilder(body.length());
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c >= '0' && c <= '9') {
                numeric.append(c);
            } else if (c == '-') {
                negative = true;
            } else if (i == lastSeparator && decimalSeparator) {
                numeric.append('.');
            }
        }
        BigDecimal value = new BigDecimal(numeric.toString());
        return negative ? value.negate() : value;
    }
}
