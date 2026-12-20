package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;

/**
 * Detects idle run-scoped target connections that the server or a middlebox has already
 * closed. The JDBC pool cannot help here: scoped CDC apply borrows one connection for the
 * whole consumer run, so a source that is idle for minutes (or a proxy/server idle timeout
 * shorter than the run) leaves that handle looking open while the next write fails with
 * {@code CommunicationsException} and is logged as a failed CDC transaction. Probing only
 * after a meaningful idle gap keeps the busy hot path free of extra round trips while
 * replacing a dead handle before it can fail a transaction.
 */
final class CdcConnectionLiveness {

    /** Idle threshold before a lightweight liveness probe; transiently overridden by tests. */
    static final long DEFAULT_IDLE_PROBE_MS = 10_000L;

    private static final int PROBE_TIMEOUT_SECONDS = 2;
    private static final long OVERRIDE_UNSET = Long.MIN_VALUE;
    private static volatile long idleProbeOverrideMs = OVERRIDE_UNSET;

    private CdcConnectionLiveness() {
    }

    /** Test seam: 0 probes on every reuse; a negative value disables probing. */
    static void setIdleProbeMsForTest(long milliseconds) {
        idleProbeOverrideMs = milliseconds;
    }

    static void clearIdleProbeForTest() {
        idleProbeOverrideMs = OVERRIDE_UNSET;
    }

    static long idleProbeMs() {
        long override = idleProbeOverrideMs;
        if (override != OVERRIDE_UNSET) {
            return override;
        }
        return DEFAULT_IDLE_PROBE_MS;
    }

    /**
     * Whether a retained connection can be reused now. A connection touched within the
     * idle threshold is assumed live (the hot path performs no probe). After a longer idle
     * gap {@link Connection#isValid(int)} runs; drivers that do not implement it are kept
     * rather than reopening a healthy connection on every use.
     */
    static boolean isUsable(Connection connection, long lastUsedNanos, long nowNanos) {
        if (connection == null) {
            return false;
        }
        try {
            if (connection.isClosed()) {
                return false;
            }
        } catch (SQLException | RuntimeException e) {
            return false;
        }
        long idleMs = idleProbeMs();
        if (idleMs < 0) {
            return true;
        }
        if (nowNanos - lastUsedNanos < idleMs * 1_000_000L) {
            return true;
        }
        try {
            return connection.isValid(PROBE_TIMEOUT_SECONDS);
        } catch (SQLFeatureNotSupportedException | AbstractMethodError
                 | UnsupportedOperationException e) {
            // The driver/forwarder does not implement validation; keep the old behavior.
            return true;
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }
}
