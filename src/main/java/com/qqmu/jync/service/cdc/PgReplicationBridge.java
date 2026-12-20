package com.qqmu.jync.service.cdc;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

import com.qqmu.jync.model.DatabaseType;

/**
 * Reflection bridge to pgjdbc's logical replication stream
 * ({@code org.postgresql.PGConnection#getReplicationAPI} → {@code START_REPLICATION}). The
 * PostgreSQL driver is bundled at {@code runtime} scope, so its replication types must not
 * appear on the compile classpath; every call goes through reflection, exactly like
 * {@code PgCopyBridge} does for COPY.
 *
 * <p>Streaming is the alternative to polling {@code pg_logical_slot_peek_changes}: the
 * server pushes decoded WAL as it commits instead of being asked for it, removing the
 * poll interval from the end-to-end latency and the repeated peek queries from the source.
 * Only native pgjdbc is bridged; KingbaseES/openGauss and other forks keep polling.
 *
 * <p>The caller opens the connection in replication mode (pgjdbc requires the
 * {@code replication=database} startup property; see
 * {@code DataSourceManager#openReplicationConnection}) and owns its lifetime. This class
 * only wraps the stream.
 */
public final class PgReplicationBridge {

    private static final String PG_CONNECTION = "org.postgresql.PGConnection";
    private static final String STREAM = "org.postgresql.replication.PGReplicationStream";
    private static final String LSN = "org.postgresql.replication.LogSequenceNumber";

    /** Resolved once; a null handle means the driver does not expose the API. */
    private static volatile Handles handles;
    private static volatile boolean handlesResolved;

    private PgReplicationBridge() {
    }

    /** Whether this source supports the streaming transport (native pgjdbc only). */
    public static boolean available(Connection conn, DatabaseType type) {
        if (conn == null || type != DatabaseType.POSTGRESQL) {
            return false;
        }
        Handles h = handles();
        if (h == null) {
            return false;
        }
        try {
            return conn.isWrapperFor(h.pgConnection);
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    /**
     * Starts a logical replication stream for {@code slotName}. The start position is the
     * slot's own {@code confirmed_flush_lsn}; callers that need a specific position supply
     * a slot already restored to it (the consumer's baseline does).
     *
     * <p>{@code publication} and protocol version are pgoutput options. The caller must
     * have created the slot with the pgoutput plugin and ensured the publication exists.
     */
    public static Stream open(Connection conn, String slotName, String publication,
                              int statusIntervalSeconds) throws SQLException {
        if (slotName == null || slotName.isBlank()) {
            throw new SQLException("A logical replication slot name is required");
        }
        if (publication == null || publication.isBlank()) {
            throw new SQLException("pgoutput streaming requires a publication name");
        }
        Handles h = handles();
        if (h == null) {
            throw new SQLException("Logical replication streaming needs the PostgreSQL"
                    + " JDBC driver (org.postgresql), which this connection does not use");
        }
        try {
            Object pg = conn.unwrap(h.pgConnection);
            Object api = h.getReplicationApi.invoke(pg);
            Object chained = h.replicationStream.invoke(api);
            Object builder = h.logical.invoke(chained);
            builder = h.withSlotName.invoke(builder, slotName);
            builder = h.withSlotOptionInt.invoke(builder, "proto_version", 1);
            builder = h.withSlotOptionString.invoke(builder, "publication_names",
                    PgLogicalCdcConsumer.publicationOptionName(publication));
            int interval = Math.max(1, statusIntervalSeconds);
            builder = h.withStatusInterval.invoke(builder, interval, TimeUnit.SECONDS);
            // pgjdbc's automatic flush rewrites lastFlushedLSN to the server's WAL end on a
            // keepalive once the explicitly flushed LSN reaches the last message boundary.
            // That would acknowledge WAL the target has not applied yet (and bypass the
            // durable-position gate). Only the explicit applied(lsn) after commit + durable
            // position may move the slot's confirmed_flush_lsn.
            builder = h.withAutomaticFlush.invoke(builder, false);
            Object stream = h.start.invoke(builder);
            return new Stream(stream, h);
        } catch (InvocationTargetException e) {
            throw asSqlException(e.getCause());
        } catch (ReflectiveOperationException | RuntimeException e) {
            // Reflect failures mean this pgjdbc build/connection cannot use the replication
            // API at all; phrase it so the consumer's streaming detector falls back to the
            // pull path instead of retrying an unsupported transport forever.
            throw new SQLException("Logical replication streaming is not supported by this"
                    + " PostgreSQL JDBC driver: " + e.getMessage(), e);
        }
    }

    /** One open logical replication stream; close it to end {@code START_REPLICATION}. */
    public static final class Stream implements AutoCloseable {
        private final Object delegate;
        private final Handles handles;

        private Stream(Object delegate, Handles handles) {
            this.delegate = delegate;
            this.handles = handles;
        }

        /**
         * Blocks until the next plugin message, a keepalive, or the socket timeout.
         * Returns null when the stream produced no data (the driver handles keepalives
         * internally) or was closed.
         */
        public byte[] read() throws SQLException {
            try {
                ByteBuffer buffer = (ByteBuffer) handles.read.invoke(delegate);
                return copy(buffer);
            } catch (InvocationTargetException e) {
                throw asSqlException(e.getCause());
            } catch (ReflectiveOperationException | RuntimeException e) {
                throw new SQLException("Logical replication read failed: " + e.getMessage(), e);
            }
        }

        /**
         * Non-blocking variant used by the consumer's stop/lease checks: null when no
         * message is immediately available.
         */
        public byte[] readPending() throws SQLException {
            return copy(readPendingBuffer());
        }

        /**
         * Zero-copy pending read for the parser: pgjdbc returns a fresh message view whose
         * backing array is valid until the next read, and parsing consumes it immediately.
         */
        public ByteBuffer readPendingBuffer() throws SQLException {
            try {
                return (ByteBuffer) handles.readPending.invoke(delegate);
            } catch (InvocationTargetException e) {
                throw asSqlException(e.getCause());
            } catch (ReflectiveOperationException | RuntimeException e) {
                throw new SQLException("Logical replication read failed: " + e.getMessage(), e);
            }
        }

        /** LSN the driver received last; the slot feedback position after a commit. */
        public String lastReceiveLsn() {
            try {
                Object lsn = handles.getLastReceiveLsn.invoke(delegate);
                return lsn == null ? null : (String) handles.asString.invoke(lsn);
            } catch (ReflectiveOperationException | RuntimeException e) {
                return null;
            }
        }

        /**
         * Marks {@code lsn} as applied and flushed. Automatic flush is disabled on the
         * stream, so the slot's confirmed_flush only moves when the caller feeds this LSN
         * after the target commit and durable local position; {@link #forceStatus()} sends
         * the standby status update immediately.
         */
        public void applied(String lsn) throws SQLException {
            if (lsn == null || lsn.isBlank()) {
                return;
            }
            try {
                Object value = handles.lsnValueOf.invoke(null, lsn);
                handles.setAppliedLsn.invoke(delegate, value);
                handles.setFlushedLsn.invoke(delegate, value);
            } catch (InvocationTargetException e) {
                throw asSqlException(e.getCause());
            } catch (ReflectiveOperationException | RuntimeException e) {
                throw new SQLException("Could not acknowledge LSN " + lsn + ": "
                        + e.getMessage(), e);
            }
        }

        /** Sends the standby status update now instead of waiting for the interval. */
        public void forceStatus() throws SQLException {
            try {
                handles.forceUpdateStatus.invoke(delegate);
            } catch (InvocationTargetException e) {
                throw asSqlException(e.getCause());
            } catch (ReflectiveOperationException | RuntimeException e) {
                throw new SQLException("Could not send replication feedback: "
                        + e.getMessage(), e);
            }
        }

        @Override
        public void close() {
            try {
                handles.close.invoke(delegate);
            } catch (ReflectiveOperationException | RuntimeException ignored) {
                // Closing is best-effort: the caller is tearing the connection down anyway.
            }
        }
    }

    private static byte[] copy(ByteBuffer buffer) {
        if (buffer == null) {
            return null;
        }
        byte[] out = new byte[buffer.remaining()];
        buffer.get(out);
        return out;
    }

    private static SQLException asSqlException(Throwable cause) {
        return cause instanceof SQLException sql ? sql
                : new SQLException("Logical replication failed: " + cause, cause);
    }

    private static Handles handles() {
        if (!handlesResolved) {
            synchronized (PgReplicationBridge.class) {
                if (!handlesResolved) {
                    try {
                        handles = new Handles();
                    } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
                        handles = null;
                    } finally {
                        handlesResolved = true;
                    }
                }
            }
        }
        return handles;
    }

    private static final class Handles {
        final Class<?> pgConnection;
        final Method getReplicationApi;
        final Method replicationStream;
        final Method logical;
        final Method withSlotName;
        final Method withSlotOptionInt;
        final Method withSlotOptionString;
        final Method withStatusInterval;
        final Method withAutomaticFlush;
        final Method start;
        final Method read;
        final Method readPending;
        final Method getLastReceiveLsn;
        final Method asString;
        final Method setAppliedLsn;
        final Method setFlushedLsn;
        final Method forceUpdateStatus;
        final Method close;
        final Method lsnValueOf;

        Handles() throws ReflectiveOperationException {
            pgConnection = Class.forName(PG_CONNECTION);
            Class<?> replicationConnection =
                    Class.forName("org.postgresql.replication.PGReplicationConnection");
            Class<?> chained =
                    Class.forName("org.postgresql.replication.fluent.ChainedStreamBuilder");
            Class<?> common = Class.forName(
                    "org.postgresql.replication.fluent.ChainedCommonStreamBuilder");
            Class<?> logical = Class.forName(
                    "org.postgresql.replication.fluent.logical.ChainedLogicalStreamBuilder");
            Class<?> streamType = Class.forName(STREAM);
            Class<?> lsnType = Class.forName(LSN);

            getReplicationApi = pgConnection.getMethod("getReplicationAPI");
            replicationStream = replicationConnection.getMethod("replicationStream");
            this.logical = chained.getMethod("logical");
            withSlotName = common.getMethod("withSlotName", String.class);
            withStatusInterval = common.getMethod("withStatusInterval", int.class,
                    TimeUnit.class);
            withAutomaticFlush = common.getMethod("withAutomaticFlush", boolean.class);
            withSlotOptionInt = logical.getMethod("withSlotOption", String.class, int.class);
            withSlotOptionString = logical.getMethod("withSlotOption", String.class,
                    String.class);
            start = logical.getMethod("start");
            read = streamType.getMethod("read");
            readPending = streamType.getMethod("readPending");
            getLastReceiveLsn = streamType.getMethod("getLastReceiveLSN");
            setAppliedLsn = streamType.getMethod("setAppliedLSN", lsnType);
            setFlushedLsn = streamType.getMethod("setFlushedLSN", lsnType);
            forceUpdateStatus = streamType.getMethod("forceUpdateStatus");
            close = streamType.getMethod("close");
            lsnValueOf = lsnType.getMethod("valueOf", String.class);
            asString = lsnType.getMethod("asString");
        }
    }
}
