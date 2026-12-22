package com.qqmu.jync.service.sync;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.connection.DriverShim;

/**
 * Reflection bridge to the PostgreSQL COPY API: every bundled driver ships in {@code runtime}
 * scope, so the fast path must not put any of their packages on the compile classpath.
 *
 * <p>COPY is the bulk-load wire protocol: one parse, no per-row protocol round trips, no
 * per-row index maintenance statements — baselines land several times faster than batched
 * INSERTs. Native pgjdbc is bridged; KingbaseES V9 (its driver exposes the same
 * {@code copy.CopyManager} / {@code CopyIn} API under {@code com.kingbase8}) is bridged too,
 * verified against a live V9R1C1B25 instance (NULL vs empty string, quotes, embedded newline,
 * decimal).
 *
 * <p>HighGo 6.0.1, Vastbase G100, openGauss 5.0 and Huawei GaussDB 9.2 are bridged.
 * Vastbase passed the COPY CSV probe with its bundled driver. openGauss and GaussDB
 * PG-compatibility databases preserve NULL and empty strings through CSV COPY; their
 * default A-compatibility databases collapse them on CSV input (openGauss keeps real empty
 * strings in JDBC; GaussDB does too when they arrive through binary COPY), so
 * {@link #available(Connection, DatabaseType)} gates CSV COPY on the live database
 * compatibility mode. The BINARY COPY path is safe in both modes and is used by the
 * incremental/full-load fast paths whenever CSV is not. RaseSQL and SeaboxSQL declare the
 * bundled PostgreSQL driver and PG protocol; their presets use the same pgjdbc COPY API and
 * were validated against a PostgreSQL-compatible endpoint (the vendor servers are not
 * publicly distributable).
 *
 * <p>Everything here is discovery, not proof for a future fork: the writer keeps its
 * per-segment fallback, and after two consecutive COPY failures disables COPY for the rest
 * of the pass — correctness never depends on a fork implementing the protocol exactly like
 * pgjdbc.
 */
public final class PgCopyBridge {

    /** Daemon scheduler cancelling COPY streams whose per-task deadline expires. */
    private static final java.util.concurrent.ScheduledExecutorService COPY_TIMEOUTS =
            java.util.concurrent.Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "jync-pg-copy-timeout");
                thread.setDaemon(true);
                return thread;
            });


    /** Driver prefixes whose {@code core.BaseConnection} / {@code copy.CopyManager} we bridge. */
    private static final List<String> DRIVER_PREFIXES = List.of(
            "org.postgresql", "com.kingbase8", "com.highgo.jdbc",
            "com.huawei.gaussdb.jdbc", "cn.com.vastbase", "org.opengauss");

    /** Sentinel for "this driver package exists but does not expose a usable COPY API". */
    private static final Object UNUSABLE = new Object();

    /**
     * CopyData write granularity. Larger than the old 64 KiB slice: each writeToCopy crosses
     * reflection and protocol framing, while the server's COPY parser is boundary-agnostic.
     */
    private static final int COPY_CHUNK_BYTES = 256 * 1024;

    private static final Map<HandleKey, Object> HANDLES = new ConcurrentHashMap<>();

    /** Per-connection database compatibility mode, keyed by the base connection. */
    private static final Map<Object, String> COMPATIBILITY_MODE =
            Collections.synchronizedMap(new WeakHashMap<>());

    private PgCopyBridge() {
    }

    /**
     * Whether this target product is allowed to take the COPY path at all. Only the presets
     * whose driver instance was verified to parse the renderer's CSV exactly like PostgreSQL
     * are listed (see the class comment for the openGauss counter-example). RaseSQL/SeaboxSQL
     * and a CUSTOM connection with {@code jdbc:postgresql:} resolve to the native driver but
     * are not validated for COPY, so they keep the batch path (the runtime probe alone cannot
     * tell them apart from PostgreSQL).
     */
    public static boolean familySupported(DatabaseType type) {
        if (type == null) {
            return false;
        }
        return switch (type) {
            case POSTGRESQL, KINGBASE, HIGHGO, OPENGAUSS, VASTBASE, GAUSSDB,
                    RASESQL, SEABOXSQL -> true;
            default -> false;
        };
    }

    /** True only when the live connection really exposes the COPY API of its driver. */
    public static boolean available(Connection conn) {
        for (String prefix : DRIVER_PREFIXES) {
            if (handlesFor(conn, prefix) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the declared product AND the live driver agree: a PostgreSQL preset whose
     * "vendor driver" override actually opened openGauss (or any other fork) must not take
     * this preset's COPY path, because only the driver named by the preset was verified to
     * parse the CSV faithfully. {@link #available(Connection)} alone would match any fork
     * present on the classpath.
     */
    public static boolean available(Connection conn, DatabaseType declaredType) {
        String expected = driverPrefix(declaredType);
        if (expected == null) {
            return false;
        }
        Handles handles = handlesFor(conn, expected);
        return handles != null && copySemanticsSafe(conn, declaredType, handles);
    }

    /**
     * openGauss/GaussDB A-compatibility databases collapse real empty strings to NULL on
     * CSV COPY input; only PG-compatibility databases preserve NULL vs empty through CSV.
     * Probe the live database mode once per base connection and keep A-mode databases on
     * the batch path (binary COPY remains available through {@link #availableForBinaryCopy}).
     */
    private static boolean copySemanticsSafe(Connection conn, DatabaseType declaredType,
                                             Handles handles) {
        if (declaredType != DatabaseType.OPENGAUSS && declaredType != DatabaseType.GAUSSDB) {
            return true;
        }
        String mode = compatibilityMode(conn, handles);
        return mode != null && mode.equalsIgnoreCase("PG");
    }

    private static String compatibilityMode(Connection conn, Handles handles) {
        Object key = conn;
        try {
            Object base = conn.unwrap(handles.baseConnection);
            if (base != null) {
                key = base;
            }
        } catch (Exception ignored) {
            // Fall back to the JDBC wrapper as the cache key.
        }
        String cached = COMPATIBILITY_MODE.get(key);
        if (cached != null) {
            return cached.isEmpty() ? null : cached;
        }
        String mode = null;
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT datcompatibility FROM pg_database"
                     + " WHERE datname = current_database()")) {
            if (rs.next()) {
                mode = rs.getString(1);
                if (mode != null) {
                    mode = mode.trim();
                }
            }
        } catch (Exception e) {
            mode = null;
        }
        COMPATIBILITY_MODE.put(key, mode == null ? "" : mode);
        return mode;
    }

    /**
     * openGauss A-compatibility COPY BINARY preserves NULL vs empty string (verified on
     * 5.0.0), so the incremental passthrough may use binary COPY there even though CSV is
     * unsafe. Only the openGauss driver with both COPY-IN and COPY-OUT handles qualifies.
     */
    public static boolean availableForBinaryCopy(Connection conn, DatabaseType declaredType) {
        if (!familySupported(declaredType)) {
            return false;
        }
        String expected = driverPrefix(declaredType);
        if (expected == null) {
            return false;
        }
        Handles handles = handlesFor(conn, expected);
        return handles != null && handles.copyIn != null && handles.copyOut != null
                && handles.readFromCopy != null;
    }

    /** Converts a PostgreSQL-family {@code COPY ... FROM STDIN CSV} to the BINARY variant. */
    public static String copyInSqlWithFormat(String copyInSql, boolean binary) {
        if (!binary || copyInSql == null || !copyInSql.endsWith(" CSV")) {
            return copyInSql;
        }
        return copyInSql.substring(0, copyInSql.length() - 4) + " BINARY";
    }

    private static String driverPrefix(DatabaseType type) {
        if (type == null) {
            return null;
        }
        return switch (type) {
            case POSTGRESQL, RASESQL, SEABOXSQL -> "org.postgresql";
            case KINGBASE -> "com.kingbase8";
            case HIGHGO -> "com.highgo.jdbc";
            case OPENGAUSS -> "org.opengauss";
            case VASTBASE -> "cn.com.vastbase";
            case GAUSSDB -> "com.huawei.gaussdb.jdbc";
            default -> null;
        };
    }

    private static Class<?> loadClass(String name, ClassLoader loader) {
        if (loader == null) {
            return null;
        }
        try {
            return Class.forName(name, false, loader);
        } catch (ClassNotFoundException | LinkageError e) {
            return null;
        }
    }

    private static boolean isWrapper(Connection conn, Class<?> base) {
        if (base == null) {
            return false;
        }
        try {
            return conn.isWrapperFor(base);
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    /** Candidate class loaders that may own the live driver (external jars live in a child). */
    private static List<ClassLoader> candidateLoaders(Connection conn) {
        List<ClassLoader> loaders = new ArrayList<>(4);
        addLoader(loaders, conn.getClass().getClassLoader());
        addLoader(loaders, Thread.currentThread().getContextClassLoader());
        addLoader(loaders, PgCopyBridge.class.getClassLoader());
        // Drivers loaded from a user-supplied jar live in a child URLClassLoader that a
        // connection wrapper (Hikari's ProxyConnection) hides from conn.getMetaData().
        // Our DriverShim is on the application classloader and exposes that delegate.
        try {
            Enumeration<Driver> drivers = DriverManager.getDrivers();
            while (drivers.hasMoreElements()) {
                Driver driver = drivers.nextElement();
                addLoader(loaders, driver.getClass().getClassLoader());
                if (driver instanceof DriverShim shim) {
                    addLoader(loaders, shim.getDelegate().getClass().getClassLoader());
                }
            }
        } catch (RuntimeException ignored) {
            // Driver enumeration is best effort; the wrapper loaders above still run.
        }
        return loaders;
    }

    private static void addLoader(List<ClassLoader> loaders, ClassLoader loader) {
        if (loader == null) {
            return;
        }
        for (ClassLoader existing : loaders) {
            if (existing == loader) {
                return;
            }
        }
        loaders.add(loader);
    }

    private record HandleKey(String prefix, ClassLoader loader) {
    }

    /** Resolved once per driver package: reflection lookups per segment would be overhead. */
    private static Handles handlesFor(String prefix, ClassLoader loader) {
        HandleKey key = new HandleKey(prefix, loader);
        Object cached = HANDLES.get(key);
        if (cached == UNUSABLE) {
            return null;
        }
        if (cached instanceof Handles handles) {
            return handles;
        }
        try {
            Handles handles = new Handles(prefix, loader);
            Object prior = HANDLES.putIfAbsent(key, handles);
            return prior instanceof Handles existing ? existing : handles;
        } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
            HANDLES.put(key, UNUSABLE);
            return null;
        }
    }

    private static Handles handlesFor(Connection conn, String prefix) {
        for (ClassLoader loader : candidateLoaders(conn)) {
            Class<?> base = loadClass(prefix + ".core.BaseConnection", loader);
            if (isWrapper(conn, base)) {
                return handlesFor(prefix, loader);
            }
        }
        // Last resort for a child-loaded driver that is neither on the application
        // classpath nor registered through our DriverShim: metadata is owned by the driver.
        try {
            java.sql.DatabaseMetaData metadata = conn.getMetaData();
            if (metadata != null) {
                ClassLoader loader = metadata.getClass().getClassLoader();
                Class<?> base = loadClass(prefix + ".core.BaseConnection", loader);
                if (isWrapper(conn, base)) {
                    return handlesFor(prefix, loader);
                }
            }
        } catch (SQLException | RuntimeException ignored) {
            // Some wrappers reject metadata; the candidate loaders above still run.
        }
        return null;
    }

    private static Handles handlesFor(Connection conn) {
        for (String prefix : DRIVER_PREFIXES) {
            Handles handles = handlesFor(conn, prefix);
            if (handles != null) {
                return handles;
            }
        }
        return null;
    }

    private static final class Handles {
        final Class<?> baseConnection;
        final Constructor<?> newManager;
        final Method copyIn;
        final Method writeToCopy;
        final Method endCopy;
        final Method cancelCopy;
        final Method isActive;
        /** Optional COPY-out side (same PG/Kingbase driver family); null on a fork without it. */
        final Method copyOut;
        final Method readFromCopy;
        final Method copyOutCancel;
        final Method copyOutIsActive;

        Handles(String prefix, ClassLoader loader) throws ReflectiveOperationException {
            baseConnection = Class.forName(prefix + ".core.BaseConnection", false, loader);
            Class<?> managerType = Class.forName(prefix + ".copy.CopyManager", false, loader);
            newManager = managerType.getConstructor(baseConnection);
            copyIn = managerType.getMethod("copyIn", String.class);
            Class<?> copyInType = Class.forName(prefix + ".copy.CopyIn", false, loader);
            // writeToCopy, not write: the CopyIn interface has no single-argument write, and
            // a NoSuchMethodException here would leave the server in COPY-in state.
            writeToCopy = copyInType.getMethod("writeToCopy", byte[].class, int.class, int.class);
            endCopy = copyInType.getMethod("endCopy");
            cancelCopy = copyInType.getMethod("cancelCopy");
            isActive = copyInType.getMethod("isActive");
            Method out = null;
            Method read = null;
            Method outCancel = null;
            Method outActive = null;
            try {
                out = managerType.getMethod("copyOut", String.class);
                Class<?> copyOutType = Class.forName(prefix + ".copy.CopyOut", false, loader);
                read = copyOutType.getMethod("readFromCopy");
                outCancel = copyOutType.getMethod("cancelCopy");
                outActive = copyOutType.getMethod("isActive");
            } catch (ReflectiveOperationException | LinkageError ignored) {
                // Copy-in is the baseline capability; COPY-out support is probed separately
                // by availableForCopyOut so a fork with only copyIn keeps its existing path.
                out = null;
                read = null;
                outCancel = null;
                outActive = null;
            }
            copyOut = out;
            readFromCopy = read;
            copyOutCancel = outCancel;
            copyOutIsActive = outActive;
        }
    }

    /**
     * True when the source connection exposes the PG/Kingbase {@code CopyManager.copyOut}
     * API and the declared product matches the live driver. Used by the same-family
     * passthrough that streams source COPY bytes straight into a target COPY.
     */
    public static boolean availableForCopyOut(Connection conn, DatabaseType declaredType) {
        String expected = driverPrefix(declaredType);
        if (expected == null) {
            return false;
        }
        Handles handles = handlesFor(conn, expected);
        return handles != null && handles.copyOut != null && handles.readFromCopy != null
                && copySemanticsSafe(conn, declaredType, handles);
    }

    /** An open COPY-out stream from the source; read chunks until {@code read()} returns null. */
    public static final class CopyOutStream implements AutoCloseable {
        private final Handles handles;
        private final Object copyOut;
        private boolean ended;

        private CopyOutStream(Handles handles, Object copyOut) {
            this.handles = handles;
            this.copyOut = copyOut;
        }

        public byte[] read() throws Exception {
            byte[] chunk = (byte[]) invoke(handles.readFromCopy, copyOut);
            if (chunk == null) {
                ended = true;
            }
            return chunk;
        }

        @Override
        public void close() {
            if (ended) {
                return;
            }
            try {
                if (Boolean.TRUE.equals(invoke(handles.copyOutIsActive, copyOut))) {
                    invoke(handles.copyOutCancel, copyOut);
                }
            } catch (Exception ignored) {
                // The connection is already failed or copying is not active.
            }
        }
    }

    /** Opens {@code COPY (query) TO STDOUT CSV} on a PostgreSQL/Kingbase source. */
    public static CopyOutStream copyOutCsv(Connection conn, String sql) throws Exception {
        Handles h = handlesFor(conn);
        if (h == null || h.copyOut == null) {
            throw new SQLException("COPY OUT is not supported by this source driver");
        }
        Object pgConn = conn.unwrap(h.baseConnection);
        Object manager = construct(h.newManager, pgConn);
        Object copyOut = invoke(h.copyOut, manager, sql);
        return new CopyOutStream(h, copyOut);
    }

    /** COPY renders values into CSV text; streamed LOBs cannot be materialised that way. */
    public static boolean hasStreamLobType(Collection<Integer> types) {
        for (int type : types) {
            if (type == java.sql.Types.BLOB || type == java.sql.Types.CLOB
                    || type == java.sql.Types.NCLOB || type == java.sql.Types.LONGVARCHAR
                    || type == java.sql.Types.LONGNVARCHAR
                    || type == java.sql.Types.LONGVARBINARY) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether any column is a fixed/variable binary type. Native PostgreSQL takes bytea as
     * {@code \x} hex in CSV; the forks usually do too, but openGauss's A-compatibility
     * {@code blob} has its own parser. Non-native targets therefore skip COPY for a table
     * with a binary column rather than gambling on that parser (the batch path binds bytes).
     */
    public static boolean hasBinaryType(Collection<Integer> types) {
        for (int type : types) {
            if (type == java.sql.Types.BINARY || type == java.sql.Types.VARBINARY
                    || type == java.sql.Types.LONGVARBINARY || type == java.sql.Types.BLOB) {
                return true;
            }
        }
        return false;
    }

    /**
     * Streams one already-rendered CSV segment. Writing 256 KiB slices avoids one reflective
     * call per row while keeping the server's stream parser happy (it is boundary-agnostic).
     */
    public static long copyInCsv(Connection conn, String sql, byte[] data) throws Exception {
        return copyInCsv(conn, sql, data, data.length);
    }

    /**
     * Streams the first {@code length} bytes of {@code data}. The caller may pass its
     * reusable segment buffer directly (length = current fill), avoiding a full-size copy
     * on every segment.
     */
    public static long copyInCsv(Connection conn, String sql, byte[] data, int length)
            throws Exception {
        Handles h = handlesFor(conn);
        if (h == null) {
            throw new SQLException("COPY is not supported by this target driver");
        }
        Object pgConn = conn.unwrap(h.baseConnection);
        Object manager = construct(h.newManager, pgConn);
        Object copyIn = invoke(h.copyIn, manager, sql);
        try {
            int chunk = COPY_CHUNK_BYTES;
            for (int offset = 0; offset < length; offset += chunk) {
                invoke(h.writeToCopy, copyIn, data, offset,
                        Math.min(chunk, length - offset));
            }
            return (Long) invoke(h.endCopy, copyIn);
        } catch (Exception e) {
            try {
                if (Boolean.TRUE.equals(invoke(h.isActive, copyIn))) {
                    invoke(h.cancelCopy, copyIn);
                }
            } catch (Exception suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    /**
     * Reflection invocation that surfaces the target's own exception (SQLException etc.)
     * instead of {@code InvocationTargetException}; callers classify/log the SQL error.
     */
    private static Object invoke(Method method, Object target, Object... args) throws Exception {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getTargetException();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new SQLException(String.valueOf(cause), cause);
        }
    }

    private static Object construct(Constructor<?> constructor, Object... args) throws Exception {
        try {
            return constructor.newInstance(args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getTargetException();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new SQLException(String.valueOf(cause), cause);
        }
    }


    /**
     * An open CSV COPY session that streams chunks straight into the target. Lets a caller
     * render rows lazily at flush time instead of retaining a rendered byte[] per row beside
     * the fallback row buffer.
     */
    public static final class CopyStream implements AutoCloseable {
        private final Handles handles;
        private final Object copyIn;
        private final byte[] chunk = new byte[COPY_CHUNK_BYTES];
        private int used;
        private boolean ended;
        private volatile boolean timedOut;
        private volatile java.util.concurrent.ScheduledFuture<?> timeoutTask;

        private CopyStream(Handles handles, Object copyIn) {
            this.handles = handles;
            this.copyIn = copyIn;
        }

        private void armTimeout(int timeoutSeconds) {
            if (timeoutSeconds <= 0) {
                return;
            }
            timeoutTask = COPY_TIMEOUTS.schedule(() -> {
                timedOut = true;
                cancelActive();
            }, timeoutSeconds, java.util.concurrent.TimeUnit.SECONDS);
        }

        private void cancelTimeout() {
            java.util.concurrent.ScheduledFuture<?> task = timeoutTask;
            timeoutTask = null;
            if (task != null) {
                task.cancel(false);
            }
        }

        private void cancelActive() {
            try {
                if (Boolean.TRUE.equals(invoke(handles.isActive, copyIn))) {
                    invoke(handles.cancelCopy, copyIn);
                }
            } catch (Exception ignored) {
                // The copy already ended or the connection is broken.
            }
        }

        private void checkTimeout() throws Exception {
            if (timedOut) {
                throw new java.sql.SQLTimeoutException("COPY timed out");
            }
        }

        public void write(byte[] data, int offset, int length) throws Exception {
            checkTimeout();
            if (length >= chunk.length) {
                flushChunk();
                // Honour the same 256 KiB slice bound on the direct path: one huge
                // writeToCopy would hold the driver's full frame and bypass the stated
                // chunking contract callers rely on for backpressure.
                int end = offset + length;
                for (int position = offset; position < end; ) {
                    int part = Math.min(chunk.length, end - position);
                    invoke(handles.writeToCopy, copyIn, data, position, part);
                    position += part;
                }
                return;
            }
            if (used + length > chunk.length) {
                flushChunk();
            }
            System.arraycopy(data, offset, chunk, used, length);
            used += length;
        }

        private void flushChunk() throws Exception {
            if (used > 0) {
                checkTimeout();
                invoke(handles.writeToCopy, copyIn, chunk, 0, used);
                used = 0;
            }
        }

        /** Finishes the COPY and returns the server-reported row count. */
        public long end() throws Exception {
            cancelTimeout();
            flushChunk();
            checkTimeout();
            long rows = (Long) invoke(handles.endCopy, copyIn);
            ended = true;
            return rows;
        }

        @Override
        public void close() {
            cancelTimeout();
            if (ended) {
                return;
            }
            cancelActive();
        }
    }

    /** Opens a CSV COPY stream for incremental writes; always finish with end() or close(). */
    public static CopyStream openCsv(Connection conn, String sql) throws Exception {
        return openCsv(conn, sql, 0);
    }

    public static CopyStream openCsv(Connection conn, String sql, int timeoutSeconds)
            throws Exception {
        Handles h = handlesFor(conn);
        if (h == null) {
            throw new SQLException("COPY is not supported by this target driver");
        }
        Object pgConn = conn.unwrap(h.baseConnection);
        Object manager = construct(h.newManager, pgConn);
        Object copyIn = invoke(h.copyIn, manager, sql);
        CopyStream stream = new CopyStream(h, copyIn);
        stream.armTimeout(timeoutSeconds);
        return stream;
    }
    /** Streams CSV lines through {@code COPY ... FROM STDIN CSV}; returns the row count. */
    public static long copyInCsv(Connection conn, String sql, Iterable<byte[]> lines) throws Exception {
        Handles h = handlesFor(conn);
        if (h == null) {
            throw new SQLException("COPY is not supported by this target driver");
        }
        Object pgConn = conn.unwrap(h.baseConnection);
        Object manager = construct(h.newManager, pgConn);
        Object copyIn = invoke(h.copyIn, manager, sql);
        try {
            // Batch lines into ~256 KiB chunks: the server parses the COPY stream as a
            // whole, so one reflective writeToCopy per chunk instead of one per row
            // removes the per-row reflection + array copy on the hot path.
            byte[] chunk = new byte[COPY_CHUNK_BYTES];
            int used = 0;
            for (byte[] line : lines) {
                if (line.length >= chunk.length) {
                    if (used > 0) {
                        invoke(h.writeToCopy, copyIn, chunk, 0, used);
                        used = 0;
                    }
                    invoke(h.writeToCopy, copyIn, line, 0, line.length);
                    continue;
                }
                if (used + line.length > chunk.length) {
                    invoke(h.writeToCopy, copyIn, chunk, 0, used);
                    used = 0;
                }
                System.arraycopy(line, 0, chunk, used, line.length);
                used += line.length;
            }
            if (used > 0) {
                invoke(h.writeToCopy, copyIn, chunk, 0, used);
            }
            return (Long) invoke(h.endCopy, copyIn);
        } catch (Exception e) {
            // cancelCopy on an ACTIVE copy aborts it and leaves the connection usable
            // (probe-verified); on an already-failed copy it throws "not active", which is
            // exactly the state where endCopy already consumed the server error.
            try {
                if (Boolean.TRUE.equals(invoke(h.isActive, copyIn))) {
                    invoke(h.cancelCopy, copyIn);
                }
            } catch (Exception suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }
}
