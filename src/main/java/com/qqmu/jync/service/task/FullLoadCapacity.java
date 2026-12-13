package com.qqmu.jync.service.task;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseConfig;

/**
 * How many full-load workers the connection pools can actually seat.
 *
 * <p>Shared by the engine, which clamps the configured value, and the project page, which
 * shows the resulting number — the field's "实际值受连接池上限约束" says a cap exists but not
 * what it is, so without the number a saved 8 looks like it runs as 8. One rule in one place
 * keeps the page and the engine from disagreeing about what the cap is.
 */
public final class FullLoadCapacity {

    /** Hard ceiling on full-load parallelism, matching the capacity plan. */
    public static final int MAX_PARALLELISM = 8;

    private FullLoadCapacity() {
    }

    /**
     * The pool size this connection will actually open with: its own override when set,
     * otherwise the global {@code sync.max-pool-size}. One rule for the engine, the
     * connection form and the project page.
     */
    public static int poolSize(SyncProperties properties, DatabaseConfig config) {
        if (config != null && config.getPoolSize() != null && config.getPoolSize() > 0) {
            return Math.max(2, Math.min(100, config.getPoolSize()));
        }
        return Math.max(2, properties.getMaxPoolSize());
    }

    /**
     * Workers the pools can seat next to the main cycle's connections.
     *
     * <p>Distinct endpoints give each side its own pool (possibly with its own override):
     * the main cycle holds one connection per side for the whole load, so each pool of
     * {@code P} seats {@code P-1} workers and the narrower side wins. When both sides point
     * at the same {@link DatabaseConfig} they share one pool, the main cycle holds two
     * connections, and every worker borrows one of each — {@code (P-2)/2} workers.
     */
    public static int poolBound(SyncProperties properties, DatabaseConfig source,
                                DatabaseConfig target) {
        boolean sameDatabase = sameDatabase(source, target);
        int sourcePool = poolSize(properties, source);
        int targetPool = poolSize(properties, target);
        if (sameDatabase) {
            return Math.max(1, (sourcePool - 2) / 2);
        }
        return Math.max(1, Math.min(sourcePool - 1, targetPool - 1));
    }

    /** The largest parallelism any project can reach: the hard ceiling and the pools' seats. */
    public static int effectiveCap(SyncProperties properties, DatabaseConfig source,
                                   DatabaseConfig target) {
        return Math.max(1, Math.min(MAX_PARALLELISM, poolBound(properties, source, target)));
    }

    /**
     * The same ceiling, with the seats other cycles already hold on each configuration.
     *
     * <p>A cycle holds one seat per side (two on a shared configuration), and every worker
     * borrows one seat per side, so {@code seats} cycles leave {@code pool - seats} seats
     * for the workers of all of them combined. A cycle that ignores its neighbours asks for
     * four workers on a pool that has room for one and loses the rest to waiting.
     *
     * <p>Both numbers are in seats, not cycles: the shared-configuration case passes two.
     * Zero (a configuration nobody tracks) counts as one.
     */
    public static int effectiveCap(SyncProperties properties, DatabaseConfig source,
                                   DatabaseConfig target, int sourceSeats, int targetSeats) {
        boolean sameDatabase = sameDatabase(source, target);
        int sourcePool = poolSize(properties, source);
        int targetPool = poolSize(properties, target);
        if (sameDatabase) {
            // A shared configuration seats this cycle twice even when nobody is tracking it
            // (0 seats means "unknown"), so the floor there is 2, not 1.
            int seats = Math.max(2, Math.max(sourceSeats, targetSeats));
            return Math.max(1, Math.min(MAX_PARALLELISM, (sourcePool - seats) / seats));
        }
        int sourceHeld = Math.max(1, sourceSeats);
        int targetHeld = Math.max(1, targetSeats);
        int perConfiguration = Math.min((sourcePool - sourceHeld) / sourceHeld,
                (targetPool - targetHeld) / targetHeld);
        return Math.max(1, Math.min(MAX_PARALLELISM, perConfiguration));
    }

    private static boolean sameDatabase(DatabaseConfig source, DatabaseConfig target) {
        return source != null && target != null && source.getId() != null
                && source.getId().equals(target.getId());
    }
}
