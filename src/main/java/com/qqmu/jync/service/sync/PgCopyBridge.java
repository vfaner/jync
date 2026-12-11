package com.qqmu.jync.service.sync;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.sql.Connection;

/**
 * Reflection bridge to pgjdbc's {@code CopyManager}: the PostgreSQL driver ships in
 * {@code runtime} scope (it is a bundled driver, not a compile dependency), so the COPY
 * fast path must not put {@code org.postgresql} on the compile classpath.
 *
 * <p>COPY is the bulk-load wire protocol: one parse, no per-row protocol round trips, no
 * per-row index maintenance statements — baselines land several times faster than batched
 * INSERTs. Only native PostgreSQL presets are bridged; every other PG-family product fails
 * {@link #available} and keeps the batch path.
 */
public final class PgCopyBridge {

    private PgCopyBridge() {
    }

    /** True only when the live connection really is pgjdbc and exposes the copy API. */
    public static boolean available(Connection conn) {
        try {
            Class<?> pgConnection = Class.forName("org.postgresql.core.BaseConnection");
            return conn.isWrapperFor(pgConnection);
        } catch (ClassNotFoundException | RuntimeException | java.sql.SQLException e) {
            return false;
        }
    }

    /** Resolved once per JVM: reflection lookups per segment would be pure overhead. */
    private static volatile Handles HANDLES;

    private static final class Handles {
        final Class<?> baseConnection;
        final Constructor<?> newManager;
        final Method copyIn;
        final Method writeToCopy;
        final Method endCopy;
        final Method cancelCopy;
        final Method isActive;

        Handles() throws Exception {
            baseConnection = Class.forName("org.postgresql.core.BaseConnection");
            Class<?> managerType = Class.forName("org.postgresql.copy.CopyManager");
            newManager = managerType.getConstructor(baseConnection);
            copyIn = managerType.getMethod("copyIn", String.class);
            Class<?> copyInType = Class.forName("org.postgresql.copy.CopyIn");
            // writeToCopy, not write: the CopyIn interface has no single-argument write, and
            // a NoSuchMethodException here would leave the server in COPY-in state.
            writeToCopy = copyInType.getMethod("writeToCopy", byte[].class, int.class, int.class);
            endCopy = copyInType.getMethod("endCopy");
            cancelCopy = copyInType.getMethod("cancelCopy");
            isActive = copyInType.getMethod("isActive");
        }
    }

    private static Handles handles() throws Exception {
        Handles current = HANDLES;
        if (current == null) {
            synchronized (PgCopyBridge.class) {
                current = HANDLES;
                if (current == null) {
                    HANDLES = current = new Handles();
                }
            }
        }
        return current;
    }

    /** COPY renders values into CSV text; streamed LOBs cannot be materialised that way. */
    public static boolean hasStreamLobType(java.util.Collection<Integer> types) {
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

    /** Streams CSV lines through {@code COPY ... FROM STDIN CSV}; returns the row count. */
    public static long copyInCsv(Connection conn, String sql, Iterable<byte[]> lines) throws Exception {
        Handles h = handles();
        Object pgConn = conn.unwrap(h.baseConnection);
        Object manager = h.newManager.newInstance(pgConn);
        Object copyIn = h.copyIn.invoke(manager, sql);
        try {
            for (byte[] line : lines) {
                h.writeToCopy.invoke(copyIn, line, 0, line.length);
            }
            return (Long) h.endCopy.invoke(copyIn);
        } catch (Exception e) {
            // cancelCopy on an ACTIVE copy aborts it and leaves the connection usable
            // (probe-verified); on an already-failed copy it throws "not active", which is
            // exactly the state where endCopy already consumed the server error.
            try {
                if (Boolean.TRUE.equals(h.isActive.invoke(copyIn))) {
                    h.cancelCopy.invoke(copyIn);
                }
            } catch (Exception suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }
}
