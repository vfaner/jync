package com.qqmu.jync.service.sync;

import java.util.List;
import java.util.Set;

import com.qqmu.jync.service.lob.LobReadPolicy;

/**
 * The per-column facts a row read needs, resolved once per table instead of per row.
 *
 * <p>Every column's LOB mode depends only on its name, JDBC type and declared size; whether
 * the vendor-type normalizer applies depends only on its type name. Resolving both inside
 * the row loop lower-cased a column name and a type name on every value — an allocation per
 * column per row that measured at roughly 9% of a single-worker Oracle full load.
 *
 * <p>Built by the caller that knows the table (and therefore the policy); {@link
 * JdbcRowMapper#readRowInto(java.sql.ResultSet, RowReadPlan, com.qqmu.jync.model.DatabaseType,
 * java.util.Map, com.qqmu.jync.service.lob.LobSpillSession)} does no per-row lookups.
 */
final class RowReadPlan {

    private final List<String> columns;
    private final int[] types;
    private final String[] typeNames;
    private final LobReadPolicy.Mode[] modes;
    /** Normalized type name for a column the vendor normalizer handles; null otherwise. */
    private final String[] vendorNames;
    /** Columns the target computes itself and the writer will not bind. */
    private final boolean[] skip;
    private final LobReadPolicy policy;

    private RowReadPlan(List<String> columns, int[] types, String[] typeNames,
                        LobReadPolicy.Mode[] modes, String[] vendorNames, boolean[] skip,
                        LobReadPolicy policy) {
        this.columns = columns;
        this.types = types;
        this.typeNames = typeNames;
        this.modes = modes;
        this.vendorNames = vendorNames;
        this.skip = skip;
        this.policy = policy;
    }

    /**
     * @param policy per-table read policy, or null for the disabled one
     * @throws com.qqmu.jync.service.lob.LobLimitExceededException when a force-inline column
     *         is declared above its ceiling — thrown once, before any row is read
     */
    static RowReadPlan of(List<String> columns, List<Integer> types, List<String> typeNames,
                          LobReadPolicy policy) {
        return of(columns, types, typeNames, policy, Set.of());
    }

    /**
     * As the 4-arg form, with {@code skipColumns} naming source columns the target computes
     * itself (target generated/computed columns). Their result-set positions are still
     * walked, so later columns keep their indexes, but no getter is called and the row map
     * does not carry them.
     */
    static RowReadPlan of(List<String> columns, List<Integer> types, List<String> typeNames,
                          LobReadPolicy policy, Set<String> skipColumns) {
        LobReadPolicy effective = policy == null ? LobReadPolicy.disabled() : policy;
        int size = columns.size();
        int[] jdbcTypes = new int[size];
        String[] names = new String[size];
        LobReadPolicy.Mode[] modes = new LobReadPolicy.Mode[size];
        String[] vendorNames = new String[size];
        boolean[] skip = new boolean[size];
        for (int i = 0; i < size; i++) {
            int type = types.get(i);
            String typeName = typeNames == null ? null : typeNames.get(i);
            jdbcTypes[i] = type;
            names[i] = typeName;
            modes[i] = effective.modeFor(columns.get(i), type);
            // Normalize once here: the per-cell path then skips trim+upper for every value.
            String normalized = JdbcValueNormalizer.normalizedTypeName(typeName);
            vendorNames[i] = JdbcValueNormalizer.handlesNormalized(normalized) ? normalized : null;
            skip[i] = isSkipped(columns.get(i), skipColumns);
        }
        return new RowReadPlan(columns, jdbcTypes, names, modes, vendorNames, skip, effective);
    }

    private static boolean isSkipped(String column, Set<String> skipColumns) {
        if (skipColumns == null || skipColumns.isEmpty()) {
            return false;
        }
        for (String skipped : skipColumns) {
            if (skipped != null && skipped.equalsIgnoreCase(column)) {
                return true;
            }
        }
        return false;
    }

    /** The policy the streamed branches consult for their inline threshold and spill mode. */
    LobReadPolicy policy() {
        return policy;
    }

    /**
     * Whether any column may come back as a streamed {@code LobValue} for a value above the
     * inline threshold. The bulk fast paths (COPY / SqlBulkCopy) render or hand off the raw
     * column values and cannot forward a stream, so they must stay off for such a table.
     * This is broader than the JDBC LOB types: a PG {@code varchar(n)} with a huge declared
     * width is a plain VARCHAR whose large values stream too.
     */
    boolean mayStreamLobValue() {
        for (int i = 0; i < modes.length; i++) {
            // A skipped generated column is never read, so its LOB mode cannot disqualify
            // the bulk fast paths.
            if (skip[i]) {
                continue;
            }
            LobReadPolicy.Mode mode = modes[i];
            if (mode != null && mode != LobReadPolicy.Mode.INLINE) {
                return true;
            }
        }
        return false;
    }

    int size() {
        return columns.size();
    }

    /** Whether the target computes this column and the writer must not read or bind it. */
    boolean skip(int index) {
        return skip[index];
    }

    String column(int index) {
        return columns.get(index);
    }

    int type(int index) {
        return types[index];
    }

    String typeName(int index) {
        return typeNames[index];
    }

    LobReadPolicy.Mode mode(int index) {
        return modes[index];
    }

    /** Normalized type name when the vendor normalizer applies; null otherwise. */
    String vendorName(int index) {
        return vendorNames[index];
    }
}
