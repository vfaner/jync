package com.qqmu.jync.service.cdc;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/**
 * One CDC transaction's write handle on the target. The position may not advance until
 * {@link #commit()} has returned.
 *
 * <p>The seam exists so a cache target can be served without touching the five consumers'
 * stream logic: they apply the same upsert-then-delete order and commit once, and only the
 * handle behind this interface differs.
 *
 * <p>Failures are reported as {@link SQLException} (or unchecked exceptions), the channel
 * every consumer already funnels target-write failures through. Keeping the signature
 * narrower than the design's {@code Exception} leaves {@code YStreamCdcConsumer.handle}
 * and the binlog {@code TransactionSink} signatures untouched.
 */
public interface CdcTargetTransaction extends AutoCloseable {

    void applyUpserts(CdcTableBinding binding, List<Map<String, Object>> rows) throws SQLException;

    /**
     * Upserts with an aligned (nullable per row) complete pre-update image. Only MQ live
     * sinks (and the fan-out transaction forwarding to them) consume it; JDBC, Redis and
     * other targets keep their old path untouched.
     */
    default void applyUpsertsWithBefore(CdcTableBinding binding,
                                        List<Map<String, Object>> rows,
                                        List<Map<String, Object>> beforeRows)
            throws SQLException {
        applyUpserts(binding, rows);
    }

    void applyDeletes(CdcTableBinding binding, List<Map<String, Object>> rows) throws SQLException;

    /**
     * Truncates the target table inside this transaction. Applied before upserts/deletes so
     * rows the source inserted after the truncate land on an empty table. Targets that
     * cannot mirror TRUNCATE (MQ/cache destinations) throw instead of silently continuing
     * with stale rows; the consumer parks with this message so an operator can act.
     */
    default void applyTruncate(CdcTableBinding binding, boolean restartIdentity)
            throws SQLException {
        throw new SQLException("cdc truncate not supported: target does not support CDC"
                + " TRUNCATE for table " + (binding == null ? "(unknown)"
                        : binding.getTargetTable())
                + " — apply the truncate manually and rebuild the baseline, or use a JDBC"
                + " target");
    }

    /**
     * Rows an UPDATE changed except for large columns the source stream could not reproduce
     * (PostgreSQL's unchanged TOAST values). Only a direct JDBC target can apply these —
     * a row event forwarded to a fan-out/Redis/Kafka/RocketMQ target must be complete.
     *
     * <p>The consumer normally never sends such rows to those handles (it checks the target
     * before buffering). If one arrives anyway — a fan-out runtime registered after the
     * consumer started, say — reporting every row as unmatched makes the consumer count
     * them as missing-LOB skips, the behaviour those targets had before this path existed;
     * throwing instead would park the whole project over a row it cannot apply.
     *
     * @return how many rows matched no target row (they need a reload; the caller counts
     *         them as missing-LOB skips)
     */
    default int applyPartialUpdates(CdcTableBinding binding,
                                    List<Map<String, Object>> rows) throws SQLException {
        return rows.size();
    }

    /**
     * Tells the handle which source position this transaction commits at. The direct JDBC
     * target ignores it (the engine persists the position itself); a fan-out publishing
     * transaction forwards it to every target worker so per-target resume points stay real.
     */
    default void notePosition(String token) {
        // Default: nothing to do.
    }

    /**
     * JDBC: commits the target transaction. Redis: executes the buffered pipeline once and
     * checks every reply. Throwing means this transaction did not land — the caller must
     * not advance the position.
     */
    void commit() throws SQLException;

    /** Best-effort rollback on the failure path; always returns the resource it holds. */
    @Override
    void close();
}
