package com.qqmu.jync.service.cdc;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.qqmu.jync.service.fanout.ChangeEvent;
import com.qqmu.jync.service.fanout.EventTransport;
import com.qqmu.jync.service.lob.LobValue;

import lombok.extern.slf4j.Slf4j;

/**
 * Capture-side {@link CdcEventStreamHandler.TransactionSink} for a fan-out project: turns
 * one decoded source transaction into normalized events and publishes them, without writing
 * any target itself.
 *
 * <p>This is the seam that lets one source capture feed N target workers. Position ownership
 * moves to the target workers (each acknowledges after its own commit); the capture must not
 * advance a single shared position past the slowest target.
 */
@Slf4j
public final class CdcFanoutSink implements CdcEventStreamHandler.TransactionSink {

    private static final long PARTIAL_ROW_WARN_INTERVAL_MS = 300_000L;

    private final EventTransport transport;
    /** Optional: lets partial-row skips show up on the CDC panel like other missing-LOB skips. */
    private final CdcRuntimeStats stats;
    private final long warnIntervalMs;

    public CdcFanoutSink(EventTransport transport) {
        this(transport, null, PARTIAL_ROW_WARN_INTERVAL_MS);
    }

    public CdcFanoutSink(EventTransport transport, CdcRuntimeStats stats, long warnIntervalMs) {
        this.transport = transport;
        this.stats = stats;
        this.warnIntervalMs = Math.max(0L, warnIntervalMs);
    }

    @Override
    public void apply(List<CdcEventStreamHandler.TableChange> changes, CdcPositionMark mark)
            throws SQLException {
        String position = positionOf(mark);
        // A mark identifies the commit; it is unique enough as the transaction id and lets a
        // replayed transaction be recognised by its position.
        String transactionId = position;
        long now = System.currentTimeMillis();
        List<ChangeEvent> batch = new ArrayList<>(512);
        try {
            for (CdcEventStreamHandler.TableChange change : changes) {
                CdcTableBinding binding = change.binding;
                if (change.isTruncate()) {
                    batch.add(ChangeEvent.truncate(position, transactionId,
                            binding.getDatabase(), binding.getTable(),
                            change.truncateRestartIdentity(), now));
                    if (batch.size() >= 500) {
                        EventTransport.publishAll(transport, batch);
                        batch.clear();
                    }
                    continue;
                }
                // Fan-out events carry complete rows: a partial image cannot be applied via
                // the UPSERT event contract (workers bind every target column, so an omitted
                // column would be overwritten with NULL). Skip and count like PG fan-out.
                boolean trackBefore = change.tracksBefore();
                if (trackBefore) {
                    // The folded map already owns each row's canonical PK key; read the
                    // matching before image through it instead of rebuilding the key per row.
                    for (Map.Entry<List<Object>, Map<String, Object>> entry
                            : change.fullUpsertEntries().entrySet()) {
                        Map<String, Object> row = entry.getValue();
                        Map<String, Object> before = change.beforeForKey(entry.getKey());
                        batch.add(ChangeEvent.row(position, transactionId,
                                binding.getDatabase(), binding.getTable(),
                                ChangeEvent.ChangeOperation.UPSERT, wireRow(row),
                                before == null ? null : wireRow(before), now));
                        if (batch.size() >= 500) {
                            EventTransport.publishAll(transport, batch);
                            batch.clear();
                        }
                    }
                } else {
                    for (Map<String, Object> row : change.fullUpserts()) {
                        batch.add(ChangeEvent.row(position, transactionId,
                                binding.getDatabase(), binding.getTable(),
                                ChangeEvent.ChangeOperation.UPSERT, wireRow(row),
                                null, now));
                        if (batch.size() >= 500) {
                            EventTransport.publishAll(transport, batch);
                            batch.clear();
                        }
                    }
                }
                List<Map<String, Object>> partial = change.partialUpserts();
                if (!partial.isEmpty()) {
                    recordPartialSkip(binding, partial.size());
                }
                for (Map<String, Object> row : change.deletes()) {
                    batch.add(ChangeEvent.row(position, transactionId,
                            binding.getDatabase(), binding.getTable(),
                            ChangeEvent.ChangeOperation.DELETE, null, wireRow(row), now));
                    if (batch.size() >= 500) {
                        EventTransport.publishAll(transport, batch);
                        batch.clear();
                    }
                }
            }
            batch.add(ChangeEvent.commit(position, transactionId, now));
            EventTransport.publishAll(transport, batch);
            batch.clear();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("fan-out publish interrupted for transaction "
                    + transactionId, e);
        }
    }

    private void recordPartialSkip(CdcTableBinding binding, int count) {
        String tableKey = CdcTargetCapabilities.tableKey(binding);
        CdcRuntimeStats.MissingLobHit hit = null;
        if (stats != null) {
            hit = stats.recordMissingLob(tableKey, count, warnIntervalMs);
            stats.addSkippedUnsupported(count);
        }
        if (hit == null || hit.warnDue()) {
            log.warn("{} partial row change(s) on {} skipped: fan-out targets need complete"
                    + " row images; run a full sync of the table to catch up.", count, tableKey);
        }
    }

    /**
     * The transport serializes events, and a spilled LOB is a file handle, not a value:
     * Java serialization would reject it and the transaction could never be published.
     * Materialize the (already spilled or in-memory) value into a String/byte[] exactly
     * once, here on the capture side. The spiller still owns cleanup of its temp file.
     */
    static Map<String, Object> wireRow(Map<String, Object> row) throws SQLException {
        if (row == null || row.isEmpty()) {
            return row;
        }
        if (row instanceof CompactRow compact) {
            // The fan-out transports use Java serialization with a strict class allow-list;
            // CompactRow is an internal buffer representation, not a wire type. Build the
            // wire map in one direct array pass instead of two entrySet passes allocating a
            // RowEntry per column.
            Map<String, Object> copy = new LinkedHashMap<>(
                    Math.max(4, compact.size() + 2));
            String[] names = compact.schema.names;
            for (int i = 0; i < compact.values.length; i++) {
                Object value = compact.values[i];
                if (value == CompactRow.ABSENT) {
                    continue;
                }
                copy.put(names[i], value instanceof LobValue lob
                        ? materialize(names[i], lob) : value);
            }
            Map<String, Object> overflow = compact.overflowEntries();
            if (overflow != null) {
                for (Map.Entry<String, Object> entry : overflow.entrySet()) {
                    Object value = entry.getValue();
                    copy.put(entry.getKey(), value instanceof LobValue lob
                            ? materialize(entry.getKey(), lob) : value);
                }
            }
            return copy;
        }
        Map<String, Object> copy = null;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (!(entry.getValue() instanceof LobValue lob)) {
                continue;
            }
            if (copy == null) {
                copy = new LinkedHashMap<>(row);
            }
            copy.put(entry.getKey(), materialize(entry.getKey(), lob));
        }
        return copy == null ? row : copy;
    }

    private static Object materialize(String column, LobValue lob) throws SQLException {
        try {
            if (lob.kind() == LobValue.Kind.TEXT) {
                try (Reader reader = lob.openReader()) {
                    StringBuilder text = new StringBuilder();
                    char[] buffer = new char[8192];
                    int read;
                    while ((read = reader.read(buffer)) >= 0) {
                        text.append(buffer, 0, read);
                    }
                    return text.toString();
                }
            }
            try (InputStream in = lob.openStream()) {
                return in.readAllBytes();
            }
        } catch (IOException e) {
            throw new SQLException("could not materialize LOB column '" + column
                    + "' for the fan-out transport", e);
        }
    }

    static String positionOf(CdcPositionMark mark) {
        if (mark == null) {
            return "unknown";
        }
        if (mark.getScn() != null) {
            return "scn:" + mark.getScn();
        }
        return mark.getFile() + ":" + mark.getPos();
    }
}
