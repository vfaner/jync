package com.qqmu.jync.service.cdc;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

import com.qqmu.jync.model.DatabaseType;

/**
 * Reflection bridge to the logical replication streaming APIs of the bundled PostgreSQL and
 * KingbaseES JDBC drivers:
 * <ul>
 *   <li>pgjdbc ({@code org.postgresql.PGConnection#getReplicationAPI} →
 *       {@code START_REPLICATION});</li>
 *   <li>KingbaseES ({@code com.kingbase8.jdbc.KbConnection#getReplicationAPI} →
 *       {@code com.kingbase8.replication.KBReplicationConnection}).</li>
 * </ul>
 * Both drivers are bundled at {@code runtime} scope, so their replication types must not
 * appear on the compile classpath; every call goes through reflection, exactly like
 * {@code PgCopyBridge} does for COPY.
 *
 * <p>Streaming is the alternative to polling {@code pg_logical_slot_peek_changes}: the
 * server pushes decoded WAL as it commits instead of being asked for it, removing the
 * poll interval from the end-to-end latency and the repeated peek queries from the source.
 * KingbaseES support is controlled by {@code sync.cdc.pg.kingbase-streaming} (default on);
 * the caller falls back to polling on an unsupported endpoint, driver or vendor kernel.
 *
 * <p>The caller opens the connection in replication mode (the driver requires the
 * {@code replication=database} startup property; see
 * {@code DataSourceManager#openReplicationConnection}) and owns its lifetime. This class
 * only wraps the stream.
 */
public final class PgReplicationBridge {

    private static final String PG_CONNECTION = "org.postgresql.PGConnection";
    private static final String STREAM = "org.postgresql.replication.PGReplicationStream";
    private static final String LSN = "org.postgresql.replication.LogSequenceNumber";

    private static final String KB_CONNECTION = "com.kingbase8.jdbc.KbConnection";
    private static final String KB_REPLICATION_CONNECTION =
            "com.kingbase8.replication.KBReplicationConnection";
    private static final String KB_STREAM = "com.kingbase8.replication.KBReplicationStream";
    private static final String KB_LSN = "com.kingbase8.replication.LogSequenceNumber";

    /** Resolved once; a null handle means the driver does not expose the API. */
    private static volatile PgHandles pgHandles;
    private static volatile boolean pgHandlesResolved;
    private static volatile KbHandles kbHandles;
    private static volatile boolean kbHandlesResolved;

    private PgReplicationBridge() {
    }

    /** Whether this source supports the streaming transport for its driver family. */
    public static boolean available(Connection conn, DatabaseType type) {
        if (conn == null) {
            return false;
        }
        if (type == DatabaseType.KINGBASE) {
            KbHandles h = kbHandles();
            return h != null && h.matches(conn);
        }
        if (type != DatabaseType.POSTGRESQL && type != DatabaseType.CUSTOM) {
            return false;
        }
        PgHandles h = pgHandles();
        return h != null && h.matches(conn);
    }

    /**
     * Starts a logical replication stream for {@code slotName}. The start position is the
     * slot's own {@code confirmed_flush_lsn}; callers that need a specific position supply
     * a slot already restored to it (the consumer's baseline does).
     *
     * <p>{@code publication} and protocol version are pgoutput/syslogical_output options.
     * The caller must have created the slot with the matching plugin and ensured the
     * publication exists.
     */
    public static Stream open(Connection conn, String slotName, String publication,
                              int statusIntervalSeconds) throws SQLException {
        if (slotName == null || slotName.isBlank()) {
            throw new SQLException("A logical replication slot name is required");
        }
        if (publication == null || publication.isBlank()) {
            throw new SQLException("pgoutput streaming requires a publication name");
        }
        if (conn != null && isKingbaseConnection(conn)) {
            return openKingbase(conn, slotName, publication, statusIntervalSeconds);
        }
        return openPostgres(conn, slotName, publication, statusIntervalSeconds);
    }

    private static Stream openPostgres(Connection conn, String slotName, String publication,
                                       int statusIntervalSeconds) throws SQLException {
        PgHandles h = pgHandles();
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
            return new Stream(stream, h.streamMethods());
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

    private static Stream openKingbase(Connection conn, String slotName, String publication,
                                       int statusIntervalSeconds) throws SQLException {
        KbHandles h = kbHandles();
        if (h == null) {
            throw new SQLException("Logical replication streaming needs the KingbaseES"
                    + " JDBC driver (com.kingbase8), which this connection does not use");
        }
        try {
            Object api = h.replicationApi(conn);
            Object chained = h.replicationStream.invoke(api);
            Object builder = h.logical.invoke(chained);
            builder = h.withSlotName.invoke(builder, slotName);
            builder = h.withSlotOptionInt.invoke(builder, "proto_version", 1);
            builder = h.withSlotOptionString.invoke(builder, "publication_names",
                    PgLogicalCdcConsumer.publicationOptionName(publication));
            int interval = Math.max(1, statusIntervalSeconds);
            builder = h.withStatusInterval.invoke(builder, interval, TimeUnit.SECONDS);
            // KingbaseES's KBReplicationStream has no automatic-flush switch; its
            // V3KBReplicationStream sends exactly the applied/flushed LSNs set below (unlike
            // pgjdbc's auto flush it does not promote lastFlushed to the server WAL end).
            Object stream = h.start.invoke(builder);
            return new Stream(stream, h.streamMethods());
        } catch (InvocationTargetException e) {
            throw asSqlException(e.getCause());
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new SQLException("Logical replication streaming is not supported by this"
                    + " KingbaseES JDBC driver: " + e.getMessage(), e);
        }
    }

    /** One open logical replication stream; close it to end {@code START_REPLICATION}. */
    public static final class Stream implements AutoCloseable {
        private final Object delegate;
        private final StreamMethods methods;
        /** Last LSN object/text pair: applied() reuses the object instead of parsing text back. */
        private Object lastLsnObject;
        private String lastLsnText;

        private Stream(Object delegate, StreamMethods methods) {
            this.delegate = delegate;
            this.methods = methods;
        }

        /**
         * Blocks until the next plugin message, a keepalive, or the socket timeout.
         * Returns null when the stream produced no data (the driver handles keepalives
         * internally) or was closed.
         */
        public byte[] read() throws SQLException {
            try {
                ByteBuffer buffer = (ByteBuffer) methods.read.invoke(delegate);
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
                return methods.readPendingHandle != null
                        ? (ByteBuffer) methods.readPendingHandle.invoke(delegate)
                        : (ByteBuffer) methods.readPending.invoke(delegate);
            } catch (InvocationTargetException e) {
                throw asSqlException(e.getCause());
            } catch (Throwable e) {
                if (e instanceof RuntimeException re && methods.readPendingHandle == null) {
                    throw new SQLException("Logical replication read failed: " + re.getMessage(), re);
                }
                throw asSqlException(e);
            }
        }

        /** LSN the driver received last; the slot feedback position after a commit. */
        public String lastReceiveLsn() {
            try {
                Object lsn = methods.getLastReceiveLsnHandle != null
                        ? methods.getLastReceiveLsnHandle.invoke(delegate)
                        : methods.getLastReceiveLsn.invoke(delegate);
                if (lsn == null) {
                    return null;
                }
                String text = methods.asStringHandle != null
                        ? (String) methods.asStringHandle.invoke(lsn)
                        : (String) methods.asString.invoke(lsn);
                lastLsnObject = lsn;
                lastLsnText = text;
                return text;
            } catch (Throwable e) {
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
                // flushStreamingBatch passes the exact string lastReceiveLsn() returned;
                // keeping the driver's LSN object avoids parsing that text back every group.
                Object value = lsn.equals(lastLsnText) && lastLsnObject != null
                        ? lastLsnObject
                        : methods.lsnValueOfHandle != null
                                ? methods.lsnValueOfHandle.invoke(lsn)
                                : methods.lsnValueOf.invoke(null, lsn);
                if (methods.setAppliedLsnHandle != null) {
                    methods.setAppliedLsnHandle.invoke(delegate, value);
                } else {
                    methods.setAppliedLsn.invoke(delegate, value);
                }
                if (methods.setFlushedLsnHandle != null) {
                    methods.setFlushedLsnHandle.invoke(delegate, value);
                } else {
                    methods.setFlushedLsn.invoke(delegate, value);
                }
            } catch (InvocationTargetException e) {
                throw asSqlException(e.getCause());
            } catch (Throwable e) {
                throw new SQLException("Could not acknowledge LSN " + lsn + ": "
                        + e.getMessage(), e);
            }
        }

        /** Sends the standby status update now instead of waiting for the interval. */
        public void forceStatus() throws SQLException {
            try {
                if (methods.forceUpdateStatusHandle != null) {
                    methods.forceUpdateStatusHandle.invoke(delegate);
                } else {
                    methods.forceUpdateStatus.invoke(delegate);
                }
            } catch (InvocationTargetException e) {
                throw asSqlException(e.getCause());
            } catch (Throwable e) {
                throw new SQLException("Could not send replication feedback: "
                        + e.getMessage(), e);
            }
        }

        @Override
        public void close() {
            try {
                if (methods.closeHandle != null) {
                    methods.closeHandle.invoke(delegate);
                } else {
                    methods.close.invoke(delegate);
                }
            } catch (Throwable ignored) {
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

    private static boolean isKingbaseConnection(Connection conn) {
        String name = conn.getClass().getName();
        if (name.startsWith("com.kingbase8.")) {
            return true;
        }
        if (name.startsWith("org.postgresql.")) {
            return false;
        }
        try {
            return conn.isWrapperFor(Class.forName(KB_CONNECTION));
        } catch (SQLException | ClassNotFoundException | RuntimeException e) {
            return false;
        }
    }

    private static PgHandles pgHandles() {
        if (!pgHandlesResolved) {
            synchronized (PgReplicationBridge.class) {
                if (!pgHandlesResolved) {
                    try {
                        pgHandles = new PgHandles();
                    } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
                        pgHandles = null;
                    } finally {
                        pgHandlesResolved = true;
                    }
                }
            }
        }
        return pgHandles;
    }

    private static KbHandles kbHandles() {
        if (!kbHandlesResolved) {
            synchronized (PgReplicationBridge.class) {
                if (!kbHandlesResolved) {
                    try {
                        kbHandles = new KbHandles();
                    } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
                        kbHandles = null;
                    } finally {
                        kbHandlesResolved = true;
                    }
                }
            }
        }
        return kbHandles;
    }

    /** Reflective handles shared by both drivers' stream objects (method names match). */
    private record StreamMethods(Method read, Method readPending, Method getLastReceiveLsn,
                                 Method setAppliedLsn, Method setFlushedLsn,
                                 Method forceUpdateStatus, Method close,
                                 Method lsnValueOf, Method asString,
                                 MethodHandle readPendingHandle,
                                 MethodHandle getLastReceiveLsnHandle,
                                 MethodHandle setAppliedLsnHandle,
                                 MethodHandle setFlushedLsnHandle,
                                 MethodHandle forceUpdateStatusHandle,
                                 MethodHandle closeHandle,
                                 MethodHandle lsnValueOfHandle,
                                 MethodHandle asStringHandle) {
        static StreamMethods of(Class<?> streamType, Class<?> lsnType)
                throws ReflectiveOperationException {
            Method read = streamType.getMethod("read");
            Method readPending = streamType.getMethod("readPending");
            Method getLastReceiveLsn = streamType.getMethod("getLastReceiveLSN");
            Method setAppliedLsn = streamType.getMethod("setAppliedLSN", lsnType);
            Method setFlushedLsn = streamType.getMethod("setFlushedLSN", lsnType);
            Method forceUpdateStatus = streamType.getMethod("forceUpdateStatus");
            Method close = streamType.getMethod("close");
            Method lsnValueOf = lsnType.getMethod("valueOf", String.class);
            Method asString = lsnType.getMethod("asString");
            return new StreamMethods(read, readPending, getLastReceiveLsn, setAppliedLsn,
                    setFlushedLsn, forceUpdateStatus, close, lsnValueOf, asString,
                    handle(readPending), handle(getLastReceiveLsn), handle(setAppliedLsn),
                    handle(setFlushedLsn), handle(forceUpdateStatus), handle(close),
                    handle(lsnValueOf), handle(asString));
        }

        private static MethodHandle handle(Method method) {
            try {
                return MethodHandles.publicLookup().unreflect(method);
            } catch (IllegalAccessException | RuntimeException e) {
                // Fall back to Method.invoke when the driver class is not publicly reachable.
                return null;
            }
        }
    }

    private static final class PgHandles {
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
        final StreamMethods streamMethods;

        PgHandles() throws ReflectiveOperationException {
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
            streamMethods = StreamMethods.of(streamType, lsnType);
        }

        boolean matches(Connection conn) {
            try {
                return conn.isWrapperFor(pgConnection);
            } catch (SQLException | RuntimeException e) {
                return false;
            }
        }

        StreamMethods streamMethods() {
            return streamMethods;
        }
    }

    private static final class KbHandles {
        final Method getReplicationApi;
        final Method replicationStream;
        final Method logical;
        final Method withSlotName;
        final Method withSlotOptionInt;
        final Method withSlotOptionString;
        final Method withStatusInterval;
        final Method start;
        final StreamMethods streamMethods;

        KbHandles() throws ReflectiveOperationException {
            Class<?> kbConnection = Class.forName(KB_CONNECTION);
            Class<?> replicationConnection = Class.forName(KB_REPLICATION_CONNECTION);
            Class<?> chained = Class.forName(
                    "com.kingbase8.replication.fluent.ChainedStreamBuilder");
            Class<?> common = Class.forName(
                    "com.kingbase8.replication.fluent.ChainedCommonStreamBuilder");
            Class<?> logical = Class.forName(
                    "com.kingbase8.replication.fluent.logical.ChainedLogicalStreamBuilder");
            Class<?> streamType = Class.forName(KB_STREAM);
            Class<?> lsnType = Class.forName(KB_LSN);

            getReplicationApi = kbConnection.getMethod("getReplicationAPI");
            replicationStream = replicationConnection.getMethod("replicationStream");
            this.logical = chained.getMethod("logical");
            withSlotName = common.getMethod("withSlotName", String.class);
            withStatusInterval = common.getMethod("withStatusInterval", int.class,
                    TimeUnit.class);
            withSlotOptionInt = logical.getMethod("withSlotOption", String.class, int.class);
            withSlotOptionString = logical.getMethod("withSlotOption", String.class,
                    String.class);
            start = logical.getMethod("start");
            streamMethods = StreamMethods.of(streamType, lsnType);
        }

        Object replicationApi(Connection conn) throws ReflectiveOperationException,
                SQLException {
            if (getReplicationApi.getDeclaringClass().isInstance(conn)) {
                return getReplicationApi.invoke(conn);
            }
            // Unwrap to KbConnection (the class declaring getReplicationAPI), never to
            // KBReplicationConnection: that is only the interface returned by
            // getReplicationAPI, and KbConnection does not implement it.
            Object kb = conn.unwrap(Class.forName(KB_CONNECTION));
            return getReplicationApi.invoke(kb);
        }

        boolean matches(Connection conn) {
            if (conn == null) {
                return false;
            }
            try {
                if (getReplicationApi.getDeclaringClass().isInstance(conn)) {
                    return true;
                }
                return conn.isWrapperFor(Class.forName(KB_CONNECTION));
            } catch (SQLException | ReflectiveOperationException | RuntimeException e) {
                return false;
            }
        }

        StreamMethods streamMethods() {
            return streamMethods;
        }
    }
}
