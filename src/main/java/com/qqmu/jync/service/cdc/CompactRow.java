package com.qqmu.jync.service.cdc;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * A CDC buffered row backed by a shared column schema and a dense {@code Object[]}.
 *
 * <p>A source transaction keeps every row image on the heap until commit. A
 * {@code LinkedHashMap} stores one entry node per column, so a wide table's transaction
 * spends most of its memory on map structure rather than values. {@code CompactRow}
 * keeps the same {@link Map} contract over an array indexed by the binding's cached
 * {@link RowSchema}; only the values array is allocated per row. Absent columns use an
 * {@link #ABSENT} sentinel so {@code containsKey} still distinguishes an omitted column
 * from a present SQL NULL (the applier relies on that distinction).
 *
 * <p>Keys outside the schema (rare: a parser producing a column the binding does not
 * know) fall back to a lazily created overflow map; iteration views cover both.
 */
final class CompactRow extends AbstractMap<String, Object> {

    /** Slot marker for a column not present in this row (distinct from a null value). */
    static final Object ABSENT = new Object();

    /** Immutable column order + name index shared by every row of one table/reader. */
    static final class RowSchema {
        final String[] names;
        final Map<String, Integer> index;

        RowSchema(Collection<String> columns) {
            this.names = columns.toArray(new String[0]);
            Map<String, Integer> built = new HashMap<>(
                    Math.max(4, (int) (names.length / 0.75f) + 1));
            for (int i = 0; i < names.length; i++) {
                if (names[i] != null) {
                    built.putIfAbsent(names[i], i);
                }
            }
            this.index = built;
        }

        CompactRow newRow() {
            return new CompactRow(this, false);
        }

        /**
         * A row whose caller is about to fill every schema slot through
         * {@link #putDirect(int, Object)} (a complete INSERT/UPDATE image): skips the
         * per-row {@code Arrays.fill} of the absent sentinel so decoding a wide table does
         * not write the array twice. Never call {@link #putAll(Map)} or leave slots
         * unwritten on the returned row.
         */
        CompactRow newDenseRow() {
            return new CompactRow(this, true);
        }

        CompactRow newRow(Map<String, Object> source) {
            if (source instanceof CompactRow other
                    && (other.schema == this || other.schema.sameColumns(this))) {
                return other.copy();
            }
            CompactRow row = newRow();
            row.putAll(source);
            return row;
        }

        /** True when both schemas carry the same ordered column names. */
        boolean sameColumns(RowSchema other) {
            return other != null && Arrays.equals(names, other.names);
        }
    }

    final RowSchema schema;
    final Object[] values;
    private LinkedHashMap<String, Object> overflow;
    private int present;

    CompactRow(RowSchema schema, boolean dense) {
        this.schema = schema;
        this.values = new Object[schema.names.length];
        if (dense) {
            this.present = schema.names.length;
        } else {
            Arrays.fill(this.values, ABSENT);
        }
    }

    /** Exact copy of this row without name lookups or per-slot map iteration. */
    CompactRow copy() {
        CompactRow copy = new CompactRow(schema, present == schema.names.length);
        System.arraycopy(values, 0, copy.values, 0, values.length);
        copy.present = present;
        if (overflow != null) {
            copy.overflow = new LinkedHashMap<>(overflow);
        }
        return copy;
    }

    private int schemaIndex(Object key) {
        if (!(key instanceof String text)) {
            return -1;
        }
        Integer idx = schema.index.get(text);
        return idx == null ? -1 : idx;
    }

    @Override
    public Object get(Object key) {
        int idx = schemaIndex(key);
        if (idx >= 0) {
            Object value = values[idx];
            return value == ABSENT ? null : value;
        }
        return overflow == null ? null : overflow.get(key);
    }

    @Override
    public boolean containsKey(Object key) {
        int idx = schemaIndex(key);
        if (idx >= 0) {
            return values[idx] != ABSENT;
        }
        return overflow != null && overflow.containsKey(key);
    }

    /** Value at a schema position without a name lookup; null for an absent slot. */
    Object valueAt(int index) {
        Object value = values[index];
        return value == ABSENT ? null : value;
    }

    /**
     * Stores a value at its known schema position without the per-cell name hash. The
     * caller must have built the value array from the same binding schema (CDC row
     * decoders do); absent slots are counted exactly like {@link #put(String, Object)}.
     */
    void putDirect(int index, Object value) {
        Object old = values[index];
        if (old == ABSENT) {
            present++;
        }
        values[index] = value;
    }

    @Override
    public void putAll(Map<? extends String, ?> source) {
        if (source == null) {
            throw new NullPointerException();
        }
        if (source.isEmpty() || source == this) {
            return;
        }
        if (source instanceof CompactRow other) {
            if (other.schema == schema || other.schema.sameColumns(schema)) {
                for (int i = 0; i < other.values.length; i++) {
                    Object value = other.values[i];
                    if (value != ABSENT) {
                        putDirect(i, value);
                    }
                }
            } else {
                String[] otherNames = other.schema.names;
                for (int i = 0; i < other.values.length; i++) {
                    Object value = other.values[i];
                    if (value == ABSENT) {
                        continue;
                    }
                    String name = otherNames[i];
                    int idx = schemaIndex(name);
                    if (idx >= 0) {
                        putDirect(idx, value);
                    } else {
                        put(name, value);
                    }
                }
            }
            if (other.overflow != null) {
                for (Map.Entry<String, Object> entry : other.overflow.entrySet()) {
                    put(entry.getKey(), entry.getValue());
                }
            }
            return;
        }
        for (Map.Entry<? extends String, ?> entry : source.entrySet()) {
            put(entry.getKey(), entry.getValue());
        }
    }

    @Override
    public Object put(String key, Object value) {
        int idx = schemaIndex(key);
        if (idx >= 0) {
            Object old = values[idx];
            if (old == ABSENT) {
                present++;
            }
            values[idx] = value;
            return old == ABSENT ? null : old;
        }
        if (overflow == null) {
            overflow = new LinkedHashMap<>(4);
        }
        return overflow.put(key, value);
    }

    @Override
    public Object remove(Object key) {
        int idx = schemaIndex(key);
        if (idx >= 0) {
            Object old = values[idx];
            if (old == ABSENT) {
                return null;
            }
            values[idx] = ABSENT;
            present--;
            return old;
        }
        return overflow == null ? null : overflow.remove(key);
    }

    @Override
    public void clear() {
        Arrays.fill(values, ABSENT);
        present = 0;
        overflow = null;
    }

    @Override
    public int size() {
        return present + (overflow == null ? 0 : overflow.size());
    }

    @Override
    public boolean isEmpty() {
        return present == 0 && (overflow == null || overflow.isEmpty());
    }

    @Override
    public void forEach(java.util.function.BiConsumer<? super String, ? super Object> action) {
        if (action == null) {
            throw new NullPointerException();
        }
        for (int i = 0; i < values.length; i++) {
            Object value = values[i];
            if (value != ABSENT) {
                action.accept(schema.names[i], value);
            }
        }
        if (overflow != null) {
            overflow.forEach(action);
        }
    }

    /** Overflow entries (columns outside the shared schema), or null. */
    Map<String, Object> overflowEntries() {
        return overflow;
    }

    /**
     * Direct array scan for {@link AbstractMap#containsValue(Object)}, which otherwise
     * iterates {@link #entrySet()} and allocates an entry object per column. Parsers call
     * this once per decoded row.
     */
    @Override
    public boolean containsValue(Object value) {
        for (int i = 0; i < values.length; i++) {
            Object candidate = values[i];
            if (candidate != ABSENT && java.util.Objects.equals(candidate, value)) {
                return true;
            }
        }
        if (overflow != null) {
            for (Object candidate : overflow.values()) {
                if (java.util.Objects.equals(candidate, value)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** True when every present column name belongs to {@code allowed}. No iterator alloc. */
    boolean hasOnlyKeysIn(Set<String> allowed) {
        if (allowed == null) {
            return size() == 0;
        }
        if (size() > allowed.size()) {
            return false;
        }
        for (int i = 0; i < values.length; i++) {
            if (values[i] != ABSENT && !allowed.contains(schema.names[i])) {
                return false;
            }
        }
        if (overflow != null) {
            for (String key : overflow.keySet()) {
                if (!allowed.contains(key)) {
                    return false;
                }
            }
        }
        return true;
    }

    /** True when this row carries exactly the column names in {@code expected}. */
    boolean hasSameKeysAs(Set<String> expected) {
        return expected != null && size() == expected.size() && hasOnlyKeysIn(expected);
    }

    @Override
    public Set<String> keySet() {
        return new KeySet();
    }

    @Override
    public Collection<Object> values() {
        return new ValueSet();
    }

    @Override
    public Set<Entry<String, Object>> entrySet() {
        return new EntrySet();
    }

    private Entry<String, Object> entryAt(int idx) {
        return new RowEntry(schema.names[idx], idx);
    }

    private Entry<String, Object> overflowEntry(String key) {
        return new RowEntry(key, -1);
    }

    private final class RowEntry implements Entry<String, Object> {
        private final String key;
        private final int idx;

        private RowEntry(String key, int idx) {
            this.key = key;
            this.idx = idx;
        }

        @Override
        public String getKey() {
            return key;
        }

        @Override
        public Object getValue() {
            if (idx >= 0) {
                Object value = values[idx];
                return value == ABSENT ? null : value;
            }
            return overflow == null ? null : overflow.get(key);
        }

        @Override
        public Object setValue(Object value) {
            if (idx >= 0) {
                Object old = values[idx];
                if (old == ABSENT) {
                    present++;
                }
                values[idx] = value;
                return old == ABSENT ? null : old;
            }
            Object old = overflow == null ? null : overflow.get(key);
            if (overflow != null) {
                overflow.put(key, value);
            }
            return old;
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof Entry<?, ?> e)) {
                return false;
            }
            return java.util.Objects.equals(key, e.getKey())
                    && java.util.Objects.equals(getValue(), e.getValue());
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(key) ^ java.util.Objects.hashCode(getValue());
        }
    }

    private final class KeySet extends AbstractSet<String> {
        @Override
        public int size() {
            return CompactRow.this.size();
        }

        @Override
        public boolean contains(Object o) {
            return containsKey(o);
        }

        @Override
        public boolean remove(Object o) {
            if (!containsKey(o)) {
                return false;
            }
            CompactRow.this.remove(o);
            return true;
        }

        @Override
        public void clear() {
            CompactRow.this.clear();
        }

        @Override
        public Iterator<String> iterator() {
            return new Iterator<>() {
                private int nextIdx = 0;
                private boolean nextReady;
                private String nextKey;
                private boolean nextOverflow;
                private Iterator<String> overflowIt;
                private int lastIdx = -1;
                private String lastOverflowKey;

                private void prepare() {
                    if (nextReady) {
                        return;
                    }
                    while (nextIdx < values.length) {
                        int i = nextIdx++;
                        if (values[i] != ABSENT) {
                            nextKey = schema.names[i];
                            nextOverflow = false;
                            nextReady = true;
                            return;
                        }
                    }
                    if (overflow == null || overflow.isEmpty()) {
                        return;
                    }
                    if (overflowIt == null) {
                        overflowIt = overflow.keySet().iterator();
                    }
                    if (overflowIt.hasNext()) {
                        nextKey = overflowIt.next();
                        nextOverflow = true;
                        nextReady = true;
                    }
                }

                @Override
                public boolean hasNext() {
                    prepare();
                    return nextReady;
                }

                @Override
                public String next() {
                    prepare();
                    if (!nextReady) {
                        throw new NoSuchElementException();
                    }
                    nextReady = false;
                    String key = nextKey;
                    if (nextOverflow) {
                        lastOverflowKey = key;
                        lastIdx = -1;
                    } else {
                        lastOverflowKey = null;
                        Integer idx = schema.index.get(key);
                        lastIdx = idx == null ? -1 : idx;
                    }
                    return key;
                }

                @Override
                public void remove() {
                    if (lastOverflowKey != null) {
                        if (overflowIt != null) {
                            overflowIt.remove();
                        } else if (overflow != null) {
                            overflow.remove(lastOverflowKey);
                        }
                        lastOverflowKey = null;
                    } else if (lastIdx >= 0) {
                        if (values[lastIdx] != ABSENT) {
                            values[lastIdx] = ABSENT;
                            present--;
                        }
                        lastIdx = -1;
                    } else {
                        throw new IllegalStateException();
                    }
                }
            };
        }
    }

    private final class ValueSet extends java.util.AbstractCollection<Object> {
        @Override
        public int size() {
            return CompactRow.this.size();
        }

        @Override
        public void clear() {
            CompactRow.this.clear();
        }

        @Override
        public Iterator<Object> iterator() {
            Iterator<Entry<String, Object>> entries = entrySet().iterator();
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return entries.hasNext();
                }

                @Override
                public Object next() {
                    return entries.next().getValue();
                }

                @Override
                public void remove() {
                    entries.remove();
                }
            };
        }
    }

    private final class EntrySet extends AbstractSet<Entry<String, Object>> {
        @Override
        public int size() {
            return CompactRow.this.size();
        }

        @Override
        public void clear() {
            CompactRow.this.clear();
        }

        @Override
        public boolean contains(Object o) {
            if (!(o instanceof Entry<?, ?> e)) {
                return false;
            }
            Object key = e.getKey();
            return containsKey(key)
                    && java.util.Objects.equals(get(key), e.getValue());
        }

        @Override
        public Iterator<Entry<String, Object>> iterator() {
            return new Iterator<>() {
                private int nextIdx = 0;
                private boolean nextReady;
                private String nextKey;
                private int nextSchemaIdx = -1;
                private boolean nextOverflow;
                private Iterator<Map.Entry<String, Object>> overflowIt;
                private String lastOverflowKey;
                private int lastIdx = -1;

                private void prepare() {
                    if (nextReady) {
                        return;
                    }
                    while (nextIdx < values.length) {
                        int i = nextIdx++;
                        if (values[i] != ABSENT) {
                            nextSchemaIdx = i;
                            nextKey = schema.names[i];
                            nextOverflow = false;
                            nextReady = true;
                            return;
                        }
                    }
                    if (overflow == null || overflow.isEmpty()) {
                        return;
                    }
                    if (overflowIt == null) {
                        overflowIt = overflow.entrySet().iterator();
                    }
                    if (overflowIt.hasNext()) {
                        nextKey = overflowIt.next().getKey();
                        nextOverflow = true;
                        nextReady = true;
                    }
                }

                @Override
                public boolean hasNext() {
                    prepare();
                    return nextReady;
                }

                @Override
                public Entry<String, Object> next() {
                    prepare();
                    if (!nextReady) {
                        throw new NoSuchElementException();
                    }
                    nextReady = false;
                    if (nextOverflow) {
                        lastOverflowKey = nextKey;
                        lastIdx = -1;
                        return overflowEntry(nextKey);
                    }
                    lastOverflowKey = null;
                    lastIdx = nextSchemaIdx;
                    return entryAt(nextSchemaIdx);
                }

                @Override
                public void remove() {
                    if (lastOverflowKey != null) {
                        if (overflowIt != null) {
                            overflowIt.remove();
                        }
                        lastOverflowKey = null;
                    } else if (lastIdx >= 0) {
                        if (values[lastIdx] != ABSENT) {
                            values[lastIdx] = ABSENT;
                            present--;
                        }
                        lastIdx = -1;
                    } else {
                        throw new IllegalStateException();
                    }
                }
            };
        }
    }
}
