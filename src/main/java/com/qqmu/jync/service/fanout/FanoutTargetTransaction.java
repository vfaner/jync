package com.qqmu.jync.service.fanout;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;

/**
 * A fan-out "target transaction" that writes nothing: it publishes the transaction's rows to
 * the shared {@link EventTransport} and lets one worker per target apply them.
 *
 * <p>This is what lets every JDBC capture engine serve a fan-out project without a second
 * stream implementation: the engines already funnel each source transaction through
 * {@link CdcTargetTransaction}, and this handle keeps that contract (buffer, then one commit
 * boundary). The engines' own source position advance is unchanged; the per-target positions
 * come from the commit event, whose token is supplied by the engine through
 * {@link CdcTargetTransaction#notePosition(String)}.
 */
public final class FanoutTargetTransaction implements CdcTargetTransaction {

    private final EventTransport transport;
    /** Used only when the engine supplied no position (tests / hand-built handles). */
    private final String fallbackTransactionId = UUID.randomUUID().toString();
    /** Pending rows are materialized at commit, after the position token is known. */
    private final List<Pending> buffer = new ArrayList<>();

    private record Pending(ChangeEvent.ChangeOperation operation,
                           com.qqmu.jync.service.cdc.CdcTableBinding binding,
                           Map<String, Object> row, Map<String, Object> before) {
    }
    /** Set by the engine right before commit; the commit event carries it to every target. */
    private String position;
    private boolean closed;

    public FanoutTargetTransaction(EventTransport transport) {
        this.transport = transport;
    }

    @Override
    public void applyUpserts(CdcTableBinding binding, List<Map<String, Object>> rows) {
        for (Map<String, Object> row : rows) {
            buffer.add(new Pending(ChangeEvent.ChangeOperation.UPSERT, binding,
                    new LinkedHashMap<>(row), null));
        }
    }

    @Override
    public void applyUpsertsWithBefore(CdcTableBinding binding,
                                       List<Map<String, Object>> rows,
                                       List<Map<String, Object>> beforeRows) {
        for (int index = 0; index < rows.size(); index++) {
            Map<String, Object> before = beforeRows != null && index < beforeRows.size()
                    ? beforeRows.get(index) : null;
            buffer.add(new Pending(ChangeEvent.ChangeOperation.UPSERT, binding,
                    new LinkedHashMap<>(rows.get(index)),
                    before == null ? null : new LinkedHashMap<>(before)));
        }
    }

    @Override
    public void applyDeletes(CdcTableBinding binding, List<Map<String, Object>> rows) {
        for (Map<String, Object> row : rows) {
            buffer.add(new Pending(ChangeEvent.ChangeOperation.DELETE, binding,
                    new LinkedHashMap<>(row), null));
        }
    }

    @Override
    public void applyTruncate(CdcTableBinding binding, boolean restartIdentity) {
        if (binding == null) {
            return;
        }
        // The event contract carries table-level TRUNCATE without a restart-identity flag;
        // JDBC fan-out targets clear the table and keep their own sequence state.
        buffer.add(new Pending(ChangeEvent.ChangeOperation.TRUNCATE, binding, Map.of(), null));
    }

    @Override
    public void commit() throws SQLException {
        try {
            // Deterministic id: a publish that dies midway leaves the first rows in the
            // queue, the engine retries, and the replay must reuse the SAME id or the
            // worker sees "transaction X ended without a COMMIT" and never recovers.
            String transactionId = position == null || position.isBlank()
                    ? fallbackTransactionId : "tx:" + position;
            long now = System.currentTimeMillis();
            // Publish rows first, commit marker last: the marker is what makes a worker apply
            // the buffered transaction, so it must never be visible before its rows.
            List<ChangeEvent> batch = new ArrayList<>(256);
            for (Pending pending : buffer) {
                ChangeEvent event;
                if (pending.operation() == ChangeEvent.ChangeOperation.DELETE) {
                    event = ChangeEvent.row(position, transactionId,
                            pending.binding().getDatabase(), pending.binding().getTable(),
                            ChangeEvent.ChangeOperation.DELETE, null, pending.row(), now);
                } else if (pending.operation() == ChangeEvent.ChangeOperation.TRUNCATE) {
                    event = ChangeEvent.row(position, transactionId,
                            pending.binding().getDatabase(), pending.binding().getTable(),
                            ChangeEvent.ChangeOperation.TRUNCATE, Map.of(), null, now);
                } else {
                    event = ChangeEvent.row(position, transactionId,
                            pending.binding().getDatabase(), pending.binding().getTable(),
                            ChangeEvent.ChangeOperation.UPSERT, pending.row(),
                            pending.before(), now);
                }
                batch.add(event);
                if (batch.size() >= 256) {
                    EventTransport.publishAll(transport, batch);
                    batch.clear();
                }
            }
            batch.add(ChangeEvent.commit(position, transactionId, now));
            EventTransport.publishAll(transport, batch);
            buffer.clear();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("fan-out publish interrupted: " + e.getMessage(), e);
        } catch (Exception e) {
            // The transport's failures are IO failures; report them through the engines'
            // existing target-write channel (SQLException) so they retry/park the same way a
            // failing target write does.
            throw new SQLException("fan-out publish failed: " + e.getMessage(), e);
        }
    }

    @Override
    public void notePosition(String token) {
        this.position = token;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        // A transaction that never committed is discarded on the transport: only the commit
        // marker releases it to the workers, exactly like an aborted target transaction.
        buffer.clear();
    }
}
