package com.qqmu.jync.service.cdc;

import java.util.Arrays;

/**
 * Tiny direct-mapped, allocation-free cache for consecutive/interleaved (schema, table)
 * lookups on the CDC hot path. Callers pass a signature covering the selection state; a
 * different signature is a miss.
 */
final class CdcTableNameCache<V> {

    private static final int SIZE = 64;

    private final String[] schemas = new String[SIZE];
    private final String[] tables = new String[SIZE];
    private final Object[] values = new Object[SIZE];
    private final int[] signatures = new int[SIZE];

    @SuppressWarnings("unchecked")
    V get(String schema, String table, int signature) {
        int slot = slot(schema, table);
        Object value = values[slot];
        if (value == null || signatures[slot] != signature) {
            return null;
        }
        return same(schemas[slot], schema) && same(tables[slot], table)
                ? (V) value : null;
    }

    void put(String schema, String table, int signature, V value) {
        if (value == null) {
            return;
        }
        int slot = slot(schema, table);
        schemas[slot] = schema;
        tables[slot] = table;
        values[slot] = value;
        signatures[slot] = signature;
    }

    void clear() {
        Arrays.fill(values, null);
    }

    private static int slot(String schema, String table) {
        int hash = schema == null ? 0 : schema.hashCode();
        hash = hash * 31 + (table == null ? 0 : table.hashCode());
        hash ^= hash >>> 16;
        return hash & (SIZE - 1);
    }

    private static boolean same(String a, String b) {
        if (a == null) {
            return b == null;
        }
        return b != null && a.equalsIgnoreCase(b);
    }
}
