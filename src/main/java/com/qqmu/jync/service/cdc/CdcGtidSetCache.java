package com.qqmu.jync.service.cdc;

import java.util.function.Supplier;

/**
 * Throttles GTID-set serialization. {@code BinaryLogClient.getGtidSet()} takes a lock and
 * rebuilds the whole set string; the handler asks for it on every source transaction, while
 * the position itself is persisted at most once per second. A cache older than that window
 * is safe: a restart from an older GTID set can only replay idempotent transactions, never
 * skip one.
 */
final class CdcGtidSetCache implements Supplier<String> {
    private static final long TTL_MS = 1_000L;
    private final Supplier<String> source;
    private String value;
    private long at;

    CdcGtidSetCache(Supplier<String> source) {
        this.source = source;
    }

    @Override
    public String get() {
        long now = System.currentTimeMillis();
        if (value == null || now - at >= TTL_MS) {
            value = source.get();
            at = now;
        }
        return value;
    }
}
