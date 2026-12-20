package com.qqmu.jync.service.fanout;

import com.qqmu.jync.service.cdc.CdcPositionLayoutGuard;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTableMetaSupplier;

/**
 * Adapts the shared binding resolver to the binlog handler's supplier contract, including the
 * same positional-layout guard the single-target MySQL capture uses.
 */
public final class FanoutMetaSupplier implements CdcTableMetaSupplier {

    private final FanoutBindingResolver resolver;
    private final CdcPositionLayoutGuard layoutGuard = new CdcPositionLayoutGuard();

    public FanoutMetaSupplier(FanoutBindingResolver resolver) {
        this.resolver = resolver;
    }

    @Override
    public void beginStream(String persistedLayoutSignatures) {
        layoutGuard.beginStream(persistedLayoutSignatures);
    }

    @Override
    public CdcTableBinding binding(String database, String table) {
        CdcTableBinding binding = resolver.resolve(database, table);
        layoutGuard.verify(binding);
        return binding;
    }

    @Override
    public void invalidate(String database, String table) {
        // Binlog DDL identifies no table; over-invalidation is safe and cheap.
        layoutGuard.markDdl();
        resolver.invalidateAll();
    }

    /** Whether a DDL ran since the last position advance on this connection. */
    public boolean peekDdlSeen() {
        return layoutGuard.peekDdlSeen();
    }

    /** Consumes the DDL flag so the next position write replaces stale layouts. */
    public boolean consumeDdlSeen() {
        return layoutGuard.consumeDdlSeen();
    }
}
