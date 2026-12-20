package com.qqmu.jync.service.cdc;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Parses and compares MySQL GTID sets, including MySQL 8.3+ tagged GTID intervals
 * ({@code uuid:tag:1-5} and the legacy tag-first spelling {@code tag:uuid:1-5}).
 *
 * <p>Shared by external-baseline adoption and the post-baseline retention check so both
 * answer the same two questions: is a requested set contained in what the source executed,
 * and does it still cover everything the source has already purged?
 */
final class MysqlGtidSet {

    private static final Pattern UUID_FORMAT = Pattern.compile(
            "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");
    private static final Pattern TAG_FORMAT = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    private MysqlGtidSet() {
    }

    /** Parses a GTID set; malformed input throws {@link IllegalArgumentException}. */
    static Map<String, List<long[]>> parse(String text) {
        Map<String, List<long[]>> out = new LinkedHashMap<>();
        if (text == null || text.isBlank()) {
            return out;
        }
        // MySQL prints long sets with embedded newlines after commas.
        for (String rawPart : text.split(",")) {
            String part = rawPart.trim();
            if (part.isEmpty()) {
                continue;
            }
            String[] pieces = part.split(":");
            int uuidIndex = 0;
            if (UUID_FORMAT.matcher(pieces[0]).matches()) {
                uuidIndex = 0;
            } else if (pieces.length >= 3 && UUID_FORMAT.matcher(pieces[1]).matches()) {
                // Legacy tag-first spelling accepted by the binlog connector.
                uuidIndex = 1;
            }
            if (pieces.length < uuidIndex + 2
                    || !UUID_FORMAT.matcher(pieces[uuidIndex]).matches()) {
                throw new IllegalArgumentException("invalid GTID set");
            }
            String uuid = pieces[uuidIndex].toLowerCase(Locale.ROOT);
            int intervalsStart = uuidIndex + 1;
            if (intervalsStart >= pieces.length) {
                throw new IllegalArgumentException("invalid GTID set");
            }
            // MySQL 8.3+ canonical text (and the connector's getGtidSet()) prints the UUID
            // once and chains every TSID as colon segments: uuid:1-3:tag_a:1-5:tag_b:4-6.
            // A non-interval segment switches the current tag; intervals attach to it.
            String tag = uuidIndex == 1 ? pieces[0] : null;
            if (uuidIndex == 1 && !TAG_FORMAT.matcher(tag).matches()) {
                throw new IllegalArgumentException("invalid GTID set");
            }
            boolean hasIntervalForCurrentTag = false;
            boolean anyInterval = false;
            for (int i = intervalsStart; i < pieces.length; i++) {
                String piece = pieces[i];
                if (isInterval(piece)) {
                    String[] range = piece.split("-", 2);
                    try {
                        long low = Long.parseLong(range[0]);
                        long high = range.length == 1 ? low : Long.parseLong(range[1]);
                        if (low < 1 || high < low) {
                            throw new NumberFormatException();
                        }
                        String key = tag == null ? uuid : uuid + ":" + tag;
                        out.computeIfAbsent(key, ignored -> new ArrayList<>())
                                .add(new long[] {low, high});
                        hasIntervalForCurrentTag = true;
                        anyInterval = true;
                    } catch (NumberFormatException e) {
                        throw new IllegalArgumentException("invalid GTID set");
                    }
                } else {
                    if (!TAG_FORMAT.matcher(piece).matches()) {
                        throw new IllegalArgumentException("invalid GTID set");
                    }
                    // uuid:tag_a:1-5 is valid (tag right after UUID), but a legacy
                    // tag-first part or two tags in a row are not.
                    if (uuidIndex == 1 && i == intervalsStart) {
                        throw new IllegalArgumentException("invalid GTID set");
                    }
                    if (!hasIntervalForCurrentTag && i != intervalsStart) {
                        throw new IllegalArgumentException("invalid GTID set");
                    }
                    tag = piece;
                    hasIntervalForCurrentTag = false;
                }
            }
            if (!anyInterval || !hasIntervalForCurrentTag) {
                throw new IllegalArgumentException("invalid GTID set");
            }
        }
        return out;
    }

    private static boolean isInterval(String text) {
        if (text == null || text.isEmpty()) {
            return false;
        }
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (!((c >= '0' && c <= '9') || c == '-')) {
                return false;
            }
        }
        return true;
    }

    /** True when every interval in {@code subset} is contained in {@code superset}. */
    static boolean containsAll(Map<String, List<long[]>> superset,
                               Map<String, List<long[]>> subset) {
        for (Map.Entry<String, List<long[]>> entry : subset.entrySet()) {
            List<long[]> available = superset.get(entry.getKey());
            if (available == null || available.isEmpty()) {
                return false;
            }
            List<long[]> merged = merge(available);
            for (long[] wanted : entry.getValue()) {
                if (!coveredBy(merged, wanted[0], wanted[1])) {
                    return false;
                }
            }
        }
        return true;
    }

    static boolean covers(String supersetText, String subsetText) {
        return containsAll(parse(supersetText), parse(subsetText));
    }

    private static List<long[]> merge(List<long[]> intervals) {
        List<long[]> sorted = new ArrayList<>(intervals);
        sorted.sort(Comparator.comparingLong(range -> range[0]));
        List<long[]> merged = new ArrayList<>();
        for (long[] range : sorted) {
            if (merged.isEmpty()) {
                merged.add(new long[] {range[0], range[1]});
                continue;
            }
            long[] last = merged.get(merged.size() - 1);
            if (range[0] <= last[1] || (last[1] != Long.MAX_VALUE
                    && range[0] == last[1] + 1)) {
                last[1] = Math.max(last[1], range[1]);
            } else {
                merged.add(new long[] {range[0], range[1]});
            }
        }
        return merged;
    }

    private static boolean coveredBy(List<long[]> merged, long low, long high) {
        for (long[] range : merged) {
            if (range[0] <= low && range[1] >= high) {
                return true;
            }
            if (range[0] > low) {
                return false;
            }
        }
        return false;
    }
}
