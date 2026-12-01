package com.qqmu.jync.util;

/**
 * Elapsed time as a compact, human-readable label: {@code 99550 ms} reads as {@code 1m 39s}.
 *
 * <p>Unit letters are language-neutral on purpose. The same label feeds the change-log table
 * in both the Chinese and the English UI, and the task summary it also appears in is assembled
 * in the background where no request locale exists — Chinese unit words there would leak into
 * the English UI (exactly what {@code EnglishUiLeakTest} sweeps for).
 *
 * <p>Milliseconds survive only below one second: those are the "created table 8ms" rows, and
 * rendering them as {@code 0s} would lose the only signal they carry. {@link #format(long)}
 * truncates every larger unit: this is time already spent, so it must not report a value that
 * has not happened yet. {@link #formatAdaptive(long)} rounds to the precision it shows, but a
 * value just under a boundary carries into the next unit ({@code 59m59.999s} reads
 * {@code 1.00h}, never {@code 60.00m}).
 */
public final class DurationFormat {

    private DurationFormat() {
    }

    /**
     * Compact batch-latency label with a unit chosen for the magnitude:
     * {@code 557ms}, {@code 33.143s}, {@code 43.23m}, {@code 1.23h}.
     *
     * <p>Milliseconds stay below one second so short batches keep their native precision.
     * Seconds use three decimals (one millisecond); minutes and hours use two decimals
     * because their third decimal would be 60ms and 3.6s respectively — a misleading
     * precision for a batch that is already this slow.
     */
    public static String formatAdaptive(long millis) {
        if (millis < 0L) {
            return "—";
        }
        if (millis < 1_000L) {
            return millis + "ms";
        }
        if (millis < 60_000L) {
            // Integral milliseconds make the seconds value exact at three decimals, so
            // this branch can never round up to "60.000s".
            return String.format(java.util.Locale.ROOT, "%.3fs", millis / 1_000.0);
        }
        if (millis < 3_600_000L) {
            // 59m59.999s must not print "60.00m" — that unit no longer fits the value.
            // 3,599,700 ms is exactly 59.995 min, the first value that rounds up to 60.00;
            // comparing integers avoids a floating-point edge on the boundary itself.
            if (millis >= 3_599_700L) {
                return String.format(java.util.Locale.ROOT, "%.2fh", millis / 3_600_000.0);
            }
            return String.format(java.util.Locale.ROOT, "%.2fm", millis / 60_000.0);
        }
        return String.format(java.util.Locale.ROOT, "%.2fh", millis / 3_600_000.0);
    }

    /** @param millis elapsed milliseconds; zero or negative renders as {@code 0 ms} */
    public static String format(long millis) {
        if (millis < 1000) {
            return Math.max(millis, 0) + " ms";
        }
        long seconds = millis / 1000;
        long minutes = seconds / 60;
        long hours = minutes / 60;
        long days = hours / 24;
        if (days > 0) {
            return days + "d" + part(hours % 24, "h") + part(minutes % 60, "m");
        }
        if (hours > 0) {
            return hours + "h" + part(minutes % 60, "m");
        }
        if (minutes > 0) {
            return minutes + "m" + part(seconds % 60, "s");
        }
        return seconds + "s";
    }

    /** Zero parts are dropped: {@code 2h} beats {@code 2h 0m}. */
    private static String part(long value, String unit) {
        return value == 0 ? "" : " " + value + unit;
    }
}
