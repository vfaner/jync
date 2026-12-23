package com.qqmu.jync.service.cdc;

import java.io.EOFException;
import java.io.IOException;
import java.io.Serializable;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.LRUCache;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.AbstractRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.BinlogCheckpointEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventHeaderV4Deserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.FormatDescriptionEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.GtidEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.GtidTaggedEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.IntVarEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.MariadbGtidEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.MariadbGtidListEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.NullEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.PreviousGtidSetDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.QueryEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.RotateEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.TableMapEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.TransactionPayloadEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.XAPrepareEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.XidEventDataDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.qqmu.jync.dto.SyncConfig;

/**
 * Builds the {@link EventDeserializer} every CDC binlog client uses, replacing the
 * client library's TIME2 wire decoding, which loses the sign of negative durations
 * (ruling R5 completion).
 *
 * <p>MySQL stores a TIME cell in the row image as offset-binary over
 * {@code 3 + fsp-bytes} big-endian bytes: {@code wire = bias + signed}, where
 * {@code bias = 0x800000 << (8 * fspBytes)} and {@code signed} packs the magnitude
 * as {@code ((hour << 12) | (minute << 6) | second) << fracBits + fractionUnits}
 * (hour max 838, fraction units are {@code 100^(3 - fspBytes)} microseconds).
 * The pinned 0.41.5 client ignores the sign entirely: it slices bits 12..21 of the
 * raw wire word as an unsigned hour. For {@code -10:30:00} (wire {@code 0x7F5880})
 * it hands the pipeline {@code +1013:34:00} (3,648,840,000,000 micros) — beyond
 * MySQL's TIME domain, so target writes fail loudly — while {@code -838:59:59}
 * decodes to a plausible {@code 185:04:05} and would corrupt silently.
 *
 * <p>No post-hoc repair is possible in {@link CdcRowMapper}: the sign bit is masked
 * away before the Long reaches the mapper, and the garbled (h, m, s) slice of a
 * negative value overlaps the legitimate positive range, so the corruption is not
 * injective. The wire decoding itself is replaced here instead; the mapper keeps
 * receiving signed duration micros under the {@code DATE_AND_TIME_AS_LONG_MICRO}
 * contract {@link BinlogClientFactory} pins.
 *
 * <p>The full registration map is replicated because the library's four-argument
 * {@link EventDeserializer} constructor — the only public seam for swapping the row
 * deserializers that share its internal table map by reference — requires the
 * COMPLETE map. The mirror is pinned against 0.41.5's
 * {@code registerDefaultEventDataDeserializers}; {@code CdcEventDeserializersTest}
 * fails loudly if it ever drifts from the library's own defaults.
 *
 * <p>Compressed transactions ({@code binlog_transaction_compression}) are unpacked by
 * `CdcEventStreamHandler` with {@link #newClientDeserializer()},
 * so the payload does not fall back to the stock, sign-dropping TIME2 decoder.
 */
final class CdcEventDeserializers {

    private CdcEventDeserializers() {
    }

    /**
     * The deserializer used for the live client and for the events inside a compressed
     * transaction payload (which the library would otherwise parse with the stock,
     * sign-dropping TIME2 decoder).
     */
    /**
     * Which tables' row images Jync actually consumes. The predicate is evaluated from the
     * binlog TABLE_MAP before a row event is decoded, so rows of unselected tables are
     * skipped at the wire level instead of becoming Serializable[] arrays and being thrown
     * away afterwards.
     */
    @FunctionalInterface
    interface TableFilter {
        boolean include(String database, String table);
    }

    /** The same schema + includesTable test the handler applies in onTableMap. */
    static TableFilter tableFilter(SyncConfig config, String sourceSchema) {
        return (database, table) -> {
            if (database == null || table == null) {
                return false;
            }
            // Same schema rule as CdcEventStreamHandler.onTableMap: a null/blank project
            // schema binds no database, so do not decode rows for tables the handler will
            // reject anyway.
            if (sourceSchema == null || sourceSchema.isBlank()
                    || !database.equalsIgnoreCase(sourceSchema)) {
                return false;
            }
            return config == null || config.includesTable(table);
        };
    }

    static EventDeserializer newClientDeserializer() {
        return newClientDeserializer(null);
    }

    static EventDeserializer newClientDeserializer(TableFilter filter) {
        return withClientCompatibility(newDeserializer(filter));
    }

    private static EventDeserializer withClientCompatibility(EventDeserializer deserializer) {
        deserializer.setCompatibilityMode(
                EventDeserializer.CompatibilityMode.DATE_AND_TIME_AS_LONG_MICRO,
                EventDeserializer.CompatibilityMode.INVALID_DATE_AND_TIME_AS_MIN_VALUE,
                EventDeserializer.CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY);
        return deserializer;
    }

    /**
     * A reusable client deserializer for compressed transaction payloads. Each payload is a
     * self-contained transaction event stream (with its own TABLE_MAP events); clearing the
     * table map before decoding prevents a table id from a previous transaction from being
     * reused if a malformed payload omits its TABLE_MAP. The deserializer itself carries no
     * per-transaction state beyond that map (payloads never contain FORMAT_DESCRIPTION).
     */
    static ReusableClientDeserializer newReusableClientDeserializer(TableFilter filter) {
        FilterState filterState = new FilterState();
        GenerationTableMap tableMap = new GenerationTableMap(filterState);
        EventDeserializer deserializer =
                buildDeserializer(filter, filterState, tableMap);
        return new ReusableClientDeserializer(withClientCompatibility(deserializer), tableMap);
    }

    static final class ReusableClientDeserializer {
        private final EventDeserializer deserializer;
        private final GenerationTableMap tableMap;

        ReusableClientDeserializer(EventDeserializer deserializer,
                                   GenerationTableMap tableMap) {
            this.deserializer = deserializer;
            this.tableMap = tableMap;
        }

        /** Clears stale table maps and returns the deserializer for the next payload. */
        EventDeserializer nextTransaction() {
            tableMap.clear();
            return deserializer;
        }
    }

    /** Event deserializer with signed TIME2 decoding; compatibility modes set by the caller. */
    static EventDeserializer newDeserializer() {
        return newDeserializer(null);
    }

    /**
     * As {@link #newDeserializer()}, with row events for tables rejected by {@code filter}
     * returned as empty typed events before their row payload is decoded. The rejected
     * event's remaining block bytes are consumed through a reusable buffer so the wire
     * cursor still advances to the next event without per-event skip allocations.
     */
    static EventDeserializer newDeserializer(TableFilter filter) {
        FilterState filterState = new FilterState();
        GenerationTableMap tableMapEventByTableId = new GenerationTableMap(filterState);
        return buildDeserializer(filter, filterState, tableMapEventByTableId);
    }

    private static EventDeserializer buildDeserializer(TableFilter filter, FilterState filterState,
                                                       GenerationTableMap tableMapEventByTableId) {
        Map<EventType, EventDataDeserializer> eventDataDeserializers = new IdentityHashMap<>();
        // Mirror of EventDeserializer#registerDefaultEventDataDeserializers (0.41.5),
        // with the six row-event deserializers swapped for signed-TIME-aware, filter-aware
        // subclasses. TABLE_MAP must stay the exact stock class: EventDeserializer wraps
        // any other class in an EventDataWrapper that copies the whole event and decodes
        // it twice (once just to populate its shared table map). The generation bump lives
        // in the shared map's put() instead.
        eventDataDeserializers.put(EventType.FORMAT_DESCRIPTION, new FormatDescriptionEventDataDeserializer());
        eventDataDeserializers.put(EventType.ROTATE, new RotateEventDataDeserializer());
        eventDataDeserializers.put(EventType.INTVAR, new IntVarEventDataDeserializer());
        eventDataDeserializers.put(EventType.QUERY, new QueryEventDataDeserializer());
        eventDataDeserializers.put(EventType.TABLE_MAP, new TableMapEventDataDeserializer());
        eventDataDeserializers.put(EventType.XID, new XidEventDataDeserializer());
        eventDataDeserializers.put(EventType.WRITE_ROWS,
                new SignedTimeV2WriteRows(tableMapEventByTableId, filter, filterState));
        eventDataDeserializers.put(EventType.UPDATE_ROWS,
                new SignedTimeV2UpdateRows(tableMapEventByTableId, filter, filterState));
        eventDataDeserializers.put(EventType.DELETE_ROWS,
                new SignedTimeV2DeleteRows(tableMapEventByTableId, filter, filterState));
        eventDataDeserializers.put(EventType.EXT_WRITE_ROWS,
                new SignedTimeV2WriteRows(tableMapEventByTableId, filter, filterState)
                        .setMayContainExtraInformation(true));
        eventDataDeserializers.put(EventType.EXT_UPDATE_ROWS,
                new SignedTimeV2UpdateRows(tableMapEventByTableId, filter, filterState)
                        .setMayContainExtraInformation(true));
        eventDataDeserializers.put(EventType.EXT_DELETE_ROWS,
                new SignedTimeV2DeleteRows(tableMapEventByTableId, filter, filterState)
                        .setMayContainExtraInformation(true));
        // ROWS_QUERY (binlog_rows_query_log_events=ON) carries the original SQL text
        // for each row statement. Neither the connector's position logic nor Jync reads it;
        // decoding it allocated a String per statement and decoded the whole payload. The
        // default NullEventDataDeserializer leaves EventDeserializer's block skip to
        // consume the bytes without allocation.
        eventDataDeserializers.put(EventType.ROWS_QUERY, new NullEventDataDeserializer());
        eventDataDeserializers.put(EventType.GTID, new GtidEventDataDeserializer());
        eventDataDeserializers.put(EventType.GTID_TAGGED, new GtidTaggedEventDataDeserializer());
        eventDataDeserializers.put(EventType.PREVIOUS_GTIDS, new PreviousGtidSetDeserializer());
        eventDataDeserializers.put(EventType.XA_PREPARE, new XAPrepareEventDataDeserializer());
        // MariaDB's ANNOTATE_ROWS carries the statement SQL for the following row
        // events, like MySQL's ROWS_QUERY; Jync never reads it. Skip the payload bytes
        // instead of allocating a String per statement on annotated MariaDB binlogs.
        eventDataDeserializers.put(EventType.ANNOTATE_ROWS, new NullEventDataDeserializer());
        eventDataDeserializers.put(EventType.MARIADB_GTID, new MariadbGtidEventDataDeserializer());
        eventDataDeserializers.put(EventType.BINLOG_CHECKPOINT, new BinlogCheckpointEventDataDeserializer());
        eventDataDeserializers.put(EventType.MARIADB_GTID_LIST, new MariadbGtidListEventDataDeserializer());
        eventDataDeserializers.put(EventType.TRANSACTION_PAYLOAD,
                new DeferredTransactionPayloadEventDataDeserializer());
        return new EventDeserializer(new EventHeaderV4Deserializer(), new NullEventDataDeserializer(),
                eventDataDeserializers, tableMapEventByTableId);
    }

    /**
     * Decodes the raw TIME2 wire bytes (3 + fraction bytes, big-endian) into SIGNED
     * duration microseconds — the DATE_AND_TIME_AS_LONG_MICRO contract, minus the
     * sign loss. Offset-binary: subtracting the bias restores the signed packed
     * value; the magnitude then splits into (hour:10, minute:6, second:6) bit
     * fields plus the fraction in {@code 100^(3 - fracBytes)} microsecond units.
     */
    /** 100^(3 - fractionLength) microsecond scaler for fractionLength 0..3. */
    private static final long[] FRACTION_MICROSECOND_SCALE =
            {1_000_000L, 10_000L, 100L, 1L};

    static long decodeTimeV2SignedMicros(int meta, byte[] wire) {
        long full = 0;
        for (byte b : wire) {
            full = (full << 8) | (b & 0xFFL);
        }
        return decodeTimeV2SignedFull(meta, full);
    }

    private static long decodeTimeV2SignedFull(int meta, long full) {
        int fractionLength = (meta + 1) / 2;
        int fractionBits = 8 * fractionLength;
        long signed = full - (0x800000L << fractionBits);
        long magnitude = Math.abs(signed);
        long hmsBits = magnitude >> fractionBits;
        long fractionScaled = magnitude & ((1L << fractionBits) - 1);
        long fractionMicros = fractionLength > 0
                && fractionLength < FRACTION_MICROSECOND_SCALE.length
                ? fractionScaled * FRACTION_MICROSECOND_SCALE[fractionLength]
                : 0L;
        long seconds = ((hmsBits >> 12) & 0x3FF) * 3600L
                + ((hmsBits >> 6) & 0x3F) * 60L
                + (hmsBits & 0x3F);
        long micros = seconds * 1_000_000L + fractionMicros;
        return signed < 0 ? -micros : micros;
    }

    /** Reads the 3 + fraction wire bytes and decodes them with sign (ruling R5). */
    private static Long readTimeV2Signed(int meta, ByteArrayInputStream inputStream) throws IOException {
        int length = 3 + (meta + 1) / 2;
        long full = 0;
        for (int i = 0; i < length; i++) {
            int b = inputStream.read();
            if (b < 0) {
                throw new EOFException("Unexpected end of TIME2 value");
            }
            full = (full << 8) | (b & 0xFFL);
        }
        return decodeTimeV2SignedFull(meta, full);
    }

    /**
     * Parses the TRANSACTION_PAYLOAD envelope but leaves the zstd payload compressed.
     * {@link CdcEventStreamHandler#onTransactionPayload} decompresses it with the signed-TIME
     * and table-filter-aware client deserializer; letting the stock library deserializer
     * eagerly unpack here decoded every inner event twice (and ignored the table filter).
     */
    static final class DeferredTransactionPayloadEventDataDeserializer
            extends TransactionPayloadEventDataDeserializer {

        @Override
        public TransactionPayloadEventData deserialize(ByteArrayInputStream inputStream)
                throws IOException {
            TransactionPayloadEventData data = new TransactionPayloadEventData();
            while (inputStream.available() > 0) {
                int fieldType = 0;
                if (inputStream.available() >= 1) {
                    fieldType = inputStream.readPackedInteger();
                }
                if (fieldType == 0) {
                    break;
                }
                int fieldSize = 0;
                if (inputStream.available() >= 1) {
                    fieldSize = inputStream.readPackedInteger();
                }
                switch (fieldType) {
                    case 1 -> data.setPayloadSize(inputStream.readPackedInteger());
                    case 2 -> data.setCompressionType(inputStream.readPackedInteger());
                    case 3 -> data.setUncompressedSize(inputStream.readPackedLong());
                    default -> inputStream.read(fieldSize);
                }
            }
            if (data.getUncompressedSize() == 0) {
                data.setUncompressedSize(data.getPayloadSize());
            }
            data.setPayload(inputStream.read(data.getPayloadSize()));
            // The library's outer EventDeserializer walks this list to copy inner TABLE_MAP
            // entries; the handler decodes the payload itself, so keep the list empty.
            data.setUncompressedEvents(new ArrayList<>());
            return data;
        }
    }

    /** Shared counter bumped on every TABLE_MAP event so row decoders invalidate their
     * last-table filter decision when MySQL reassigns or redefines a table id. */
    static final class FilterState {
        long tableMapGeneration;
    }

    /**
     * The shared LRU table map that notifies row decoders whenever MySQL publishes or
     * replaces a TABLE_MAP entry. Subclassing the stock decoder instead would make
     * EventDeserializer wrap it in EventDataWrapper and decode every TABLE_MAP twice.
     */
    static final class GenerationTableMap extends LRUCache<Long, TableMapEventData> {
        private final FilterState filterState;

        GenerationTableMap(FilterState filterState) {
            super(100, 0.75f, 10000);
            this.filterState = filterState;
        }

        @Override
        public TableMapEventData put(Long key, TableMapEventData value) {
            TableMapEventData previous = super.put(key, value);
            if (filterState != null) {
                filterState.tableMapGeneration++;
            }
            return previous;
        }

        @Override
        public void putAll(Map<? extends Long, ? extends TableMapEventData> map) {
            super.putAll(map);
            if (filterState != null) {
                filterState.tableMapGeneration++;
            }
        }

        @Override
        public void clear() {
            super.clear();
            if (filterState != null) {
                filterState.tableMapGeneration++;
            }
        }
    }

    /** Marker for row events rejected by the table filter before payload decoding. */
    interface FilteredRowsMarker {
    }

    static final class FilteredWriteRows extends WriteRowsEventData
            implements FilteredRowsMarker {
    }

    static final class FilteredUpdateRows extends UpdateRowsEventData
            implements FilteredRowsMarker {
    }

    static final class FilteredDeleteRows extends DeleteRowsEventData
            implements FilteredRowsMarker {
    }

    private static final BitSet EMPTY_INCLUDED_COLUMNS = new BitSet(0);
    private static final int DISCARD_BUFFER_SIZE = 8192;
    private static final ThreadLocal<byte[]> DISCARD_BUFFER =
            ThreadLocal.withInitial(() -> new byte[DISCARD_BUFFER_SIZE]);

    /**
     * Shared row-event decoding: read the common header, consult the shared TABLE_MAP and
     * the project's table filter, and only call the inherited row decoder for selected
     * tables. Filtered events consume the remaining payload through a reusable buffer and
     * return a typed empty event, so no row arrays or per-event byte arrays are allocated.
     */
    abstract static class FilteredRowsDeserializer<T extends EventData>
            extends AbstractRowsEventDataDeserializer<T> {

        private final Map<Long, TableMapEventData> tableMapEventByTableId;
        private final TableFilter filter;
        private final FilterState filterState;
        private long cachedGeneration = Long.MIN_VALUE;
        private long cachedTableId = -1L;
        private boolean cachedFiltered;
        boolean mayContainExtraInformation;

        FilteredRowsDeserializer(Map<Long, TableMapEventData> tableMapEventByTableId,
                                 TableFilter filter) {
            this(tableMapEventByTableId, filter, null);
        }

        FilteredRowsDeserializer(Map<Long, TableMapEventData> tableMapEventByTableId,
                                 TableFilter filter, FilterState filterState) {
            super(tableMapEventByTableId);
            this.tableMapEventByTableId = tableMapEventByTableId;
            this.filter = filter;
            this.filterState = filterState;
        }

        FilteredRowsDeserializer<T> setMayContainExtraInformation(boolean value) {
            this.mayContainExtraInformation = value;
            return this;
        }

        /** Reads table_id (6 bytes little-endian) and consumes the 2-byte flags. */
        protected final long readTableId(ByteArrayInputStream inputStream) throws IOException {
            long tableId = inputStream.readLong(6);
            inputStream.readInteger(2); // flags; avoid InputStream.skip's temporary array
            return tableId;
        }

        protected final boolean filteredOut(long tableId) {
            if (filter == null) {
                return false;
            }
            // A statement emits one TABLE_MAP followed by many row events for the same
            // table. Cache the decision per table id until the next TABLE_MAP so the hot
            // path avoids Long boxing, the LRU lookup and includesTable's lowercase string
            // allocation on every row event.
            if (filterState == null) {
                // No TABLE_MAP generation counter to invalidate the per-table cache: a reused
                // table id would keep the old table's decision forever. Evaluate directly.
                TableMapEventData map = tableMapEventByTableId.get(tableId);
                return map != null && !filter.include(map.getDatabase(), map.getTable());
            }
            long generation = filterState.tableMapGeneration;
            if (generation == cachedGeneration && tableId == cachedTableId) {
                return cachedFiltered;
            }
            TableMapEventData map = tableMapEventByTableId.get(tableId);
            boolean filtered = map != null && !filter.include(map.getDatabase(), map.getTable());
            cachedGeneration = generation;
            cachedTableId = tableId;
            cachedFiltered = filtered;
            return filtered;
        }

        protected final void skipExtraInformation(ByteArrayInputStream inputStream)
                throws IOException {
            if (mayContainExtraInformation) {
                int extraLength = inputStream.readInteger(2);
                if (extraLength > 2) {
                    discard(inputStream, extraLength - 2L);
                }
            }
        }

        /**
         * Consumes a fixed number of payload bytes without allocating a temporary skip array
         * (JDK InputStream.skip allocates one on every call). The buffer is per-thread and
         * reused across events; each client's deserializer is driven by one binlog thread.
         */
        protected final void discard(ByteArrayInputStream inputStream, long count)
                throws IOException {
            byte[] buffer = DISCARD_BUFFER.get();
            long remaining = count;
            while (remaining > 0) {
                int chunk = (int) Math.min(buffer.length, remaining);
                int read = inputStream.read(buffer, 0, chunk);
                if (read < 0) {
                    throw new EOFException("Unexpected end of binlog event while skipping "
                            + remaining + " byte(s)");
                }
                remaining -= read;
            }
        }

        @Override
        protected Serializable deserializeTimeV2(int meta, ByteArrayInputStream inputStream)
                throws IOException {
            return readTimeV2Signed(meta, inputStream);
        }
    }

    static final class SignedTimeV2WriteRows extends FilteredRowsDeserializer<WriteRowsEventData> {
        SignedTimeV2WriteRows(Map<Long, TableMapEventData> tableMapEventByTableId,
                              TableFilter filter) {
            this(tableMapEventByTableId, filter, null);
        }

        SignedTimeV2WriteRows(Map<Long, TableMapEventData> tableMapEventByTableId,
                              TableFilter filter, FilterState filterState) {
            super(tableMapEventByTableId, filter, filterState);
        }

        @Override
        public WriteRowsEventData deserialize(ByteArrayInputStream inputStream)
                throws IOException {
            long tableId = readTableId(inputStream);
            if (filteredOut(tableId)) {
                discard(inputStream, inputStream.available());
                FilteredWriteRows skipped = new FilteredWriteRows();
                skipped.setTableId(tableId);
                skipped.setIncludedColumns(EMPTY_INCLUDED_COLUMNS);
                skipped.setRows(List.of());
                return skipped;
            }
            WriteRowsEventData eventData = new WriteRowsEventData();
            eventData.setTableId(tableId);
            skipExtraInformation(inputStream);
            int includedColumns = inputStream.readPackedInteger();
            BitSet included = inputStream.readBitSet(includedColumns, true);
            eventData.setIncludedColumns(included);
            List<Serializable[]> rows = new ArrayList<>();
            while (inputStream.available() > 0) {
                rows.add(deserializeRow(tableId, included, inputStream));
            }
            eventData.setRows(rows);
            return eventData;
        }
    }

    static final class SignedTimeV2UpdateRows extends FilteredRowsDeserializer<UpdateRowsEventData> {
        SignedTimeV2UpdateRows(Map<Long, TableMapEventData> tableMapEventByTableId,
                               TableFilter filter) {
            this(tableMapEventByTableId, filter, null);
        }

        SignedTimeV2UpdateRows(Map<Long, TableMapEventData> tableMapEventByTableId,
                               TableFilter filter, FilterState filterState) {
            super(tableMapEventByTableId, filter, filterState);
        }

        @Override
        public UpdateRowsEventData deserialize(ByteArrayInputStream inputStream)
                throws IOException {
            long tableId = readTableId(inputStream);
            if (filteredOut(tableId)) {
                discard(inputStream, inputStream.available());
                FilteredUpdateRows skipped = new FilteredUpdateRows();
                skipped.setTableId(tableId);
                skipped.setIncludedColumnsBeforeUpdate(EMPTY_INCLUDED_COLUMNS);
                skipped.setIncludedColumns(EMPTY_INCLUDED_COLUMNS);
                skipped.setRows(List.of());
                return skipped;
            }
            UpdateRowsEventData eventData = new UpdateRowsEventData();
            eventData.setTableId(tableId);
            skipExtraInformation(inputStream);
            int includedColumns = inputStream.readPackedInteger();
            BitSet before = inputStream.readBitSet(includedColumns, true);
            BitSet after = inputStream.readBitSet(includedColumns, true);
            eventData.setIncludedColumnsBeforeUpdate(before);
            eventData.setIncludedColumns(after);
            List<Map.Entry<Serializable[], Serializable[]>> rows = new ArrayList<>();
            while (inputStream.available() > 0) {
                rows.add(new AbstractMap.SimpleEntry<>(
                        deserializeRow(tableId, before, inputStream),
                        deserializeRow(tableId, after, inputStream)));
            }
            eventData.setRows(rows);
            return eventData;
        }
    }

    static final class SignedTimeV2DeleteRows extends FilteredRowsDeserializer<DeleteRowsEventData> {
        SignedTimeV2DeleteRows(Map<Long, TableMapEventData> tableMapEventByTableId,
                               TableFilter filter) {
            this(tableMapEventByTableId, filter, null);
        }

        SignedTimeV2DeleteRows(Map<Long, TableMapEventData> tableMapEventByTableId,
                               TableFilter filter, FilterState filterState) {
            super(tableMapEventByTableId, filter, filterState);
        }

        @Override
        public DeleteRowsEventData deserialize(ByteArrayInputStream inputStream)
                throws IOException {
            long tableId = readTableId(inputStream);
            if (filteredOut(tableId)) {
                discard(inputStream, inputStream.available());
                FilteredDeleteRows skipped = new FilteredDeleteRows();
                skipped.setTableId(tableId);
                skipped.setIncludedColumns(EMPTY_INCLUDED_COLUMNS);
                skipped.setRows(List.of());
                return skipped;
            }
            DeleteRowsEventData eventData = new DeleteRowsEventData();
            eventData.setTableId(tableId);
            skipExtraInformation(inputStream);
            int includedColumns = inputStream.readPackedInteger();
            BitSet included = inputStream.readBitSet(includedColumns, true);
            eventData.setIncludedColumns(included);
            List<Serializable[]> rows = new ArrayList<>();
            while (inputStream.available() > 0) {
                rows.add(deserializeRow(tableId, included, inputStream));
            }
            eventData.setRows(rows);
            return eventData;
        }
    }
}
