package com.qqmu.jync.service.sync;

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
final class PgCopyBridge {

    private PgCopyBridge() {
    }

    /** True only when the live connection really is pgjdbc and exposes the copy API. */
    static boolean available(Connection conn) {
        try {
            Class<?> pgConnection = Class.forName("org.postgresql.core.BaseConnection");
            return conn.isWrapperFor(pgConnection);
        } catch (ClassNotFoundException | RuntimeException | java.sql.SQLException e) {
            return false;
        }
    }

    /** Streams CSV lines through {@code COPY ... FROM STDIN CSV}; returns the row count. */
    static long copyInCsv(Connection conn, String sql, Iterable<byte[]> lines) throws Exception {
        Class<?> pgConnection = Class.forName("org.postgresql.core.BaseConnection");
        Object pgConn = conn.unwrap(pgConnection);
        Class<?> managerType = Class.forName("org.postgresql.copy.CopyManager");
        Object manager = managerType.getConstructor(pgConnection).newInstance(pgConn);
        Object copyIn = managerType.getMethod("copyIn", String.class).invoke(manager, sql);
        Class<?> copyInType = Class.forName("org.postgresql.copy.CopyIn");
        // writeToCopy, not write: the CopyIn interface has no single-argument write, and a
        // NoSuchMethodException here would leave the server in COPY-in state.
        Method write = copyInType.getMethod("writeToCopy", byte[].class, int.class, int.class);
        Method endCopy = copyInType.getMethod("endCopy");
        Method cancel = copyInType.getMethod("cancelCopy");
        Method isActive = copyInType.getMethod("isActive");
        try {
            for (byte[] line : lines) {
                write.invoke(copyIn, line, 0, line.length);
            }
            return (Long) endCopy.invoke(copyIn);
        } catch (Exception e) {
            // cancelCopy on an ACTIVE copy aborts it and leaves the connection usable
            // (probe-verified); on an already-failed copy it throws "not active", which is
            // exactly the state where endCopy already consumed the server error.
            try {
                if (Boolean.TRUE.equals(isActive.invoke(copyIn))) {
                    cancel.invoke(copyIn);
                }
            } catch (Exception suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }
}
