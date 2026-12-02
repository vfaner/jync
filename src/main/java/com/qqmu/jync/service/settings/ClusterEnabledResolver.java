package com.qqmu.jync.service.settings;

import java.util.concurrent.atomic.AtomicLong;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;


import lombok.extern.slf4j.Slf4j;

/**
 * Decides whether this node registers itself in the cluster and writes heartbeats.
 *
 * <p>Only the visibility layer is gated: execution is always arbitrated by the database
 * leases, so turning the registry off never lets two instances run the same project. The
 * switch is stored in {@code system_setting}, which lives in the shared metadata store
 * whenever clustering is meaningful, so a save on 集群管理 reaches every node within the
 * resolver's TTL. The node that made the save applies it immediately (its write bumps the
 * revision counter).
 *
 * <p>Priority, highest first:
 *
 * <ol>
 *   <li>an explicit {@code sync.cluster.enabled} in the configuration (environment variable
 *       or yml) — pins the switch and makes the page read-only;</li>
 *   <li>the value saved on 集群管理;</li>
 *   <li>{@code false} — a single node needs no registry row.</li>
 * </ol>
 *
 * <p>The database lookup is cached for a few seconds because the reconcile tick asks
 * periodically. On a metadata-store failure the last decision is kept (or the documented
 * default), so a transient outage does not stop a running heartbeat; the next successful
 * read applies whatever the shared store says.
 */
@Component
@Slf4j
public class ClusterEnabledResolver {

    public enum Source { CONFIG, DATABASE, DEFAULT }

    public record Effective(boolean enabled, Source source) {
    }

    private static final long DEFAULT_TTL_MILLIS = 5_000L;

    private final SystemSettingService settings;
    private final Boolean configured;
    private final long ttlMillis;

    private volatile Effective cached;
    private volatile long cachedAtMillis;
    private volatile long cachedRevision;
    private final AtomicLong lastFailureLogAt = new AtomicLong();

    @Autowired
    public ClusterEnabledResolver(SystemSettingService settings,
                                  @Value("${sync.cluster.enabled:}") String configured) {
        this(settings, configured, DEFAULT_TTL_MILLIS);
    }

    ClusterEnabledResolver(SystemSettingService settings, String configured, long ttlMillis) {
        this.settings = settings;
        this.configured = SystemSettingService.parseExplicit(configured, "sync.cluster.enabled");
        this.ttlMillis = ttlMillis;
    }

    public Effective effective() {
        if (configured != null) {
            return new Effective(configured, Source.CONFIG);
        }
        try {
            long revision = settings.revision();
            long now = System.currentTimeMillis();
            Effective current = cached;
            if (current != null && revision == cachedRevision
                    && now - cachedAtMillis < ttlMillis) {
                return current;
            }
            Effective resolved = settings.findBoolean(SystemSettingKey.CLUSTER_ENABLED)
                    .map(value -> new Effective(value, Source.DATABASE))
                    .orElseGet(() -> new Effective(false, Source.DEFAULT));
            cached = resolved;
            cachedAtMillis = now;
            cachedRevision = revision;
            return resolved;
        } catch (RuntimeException e) {
            warnFailure(e);
            Effective current = cached;
            return current != null ? current : new Effective(false, Source.DEFAULT);
        }
    }

    public boolean isEnabled() {
        return effective().enabled();
    }

    /** True when an explicit configuration value pins the switch, so the page is read-only. */
    public boolean isConfigControlled() {
        return configured != null;
    }

    private void warnFailure(RuntimeException failure) {
        long now = System.currentTimeMillis();
        long previous = lastFailureLogAt.get();
        if (now - previous >= 60_000L && lastFailureLogAt.compareAndSet(previous, now)) {
            log.warn("Could not read the cluster registry setting; using the last value/default:"
                    + " {}", failure.toString());
        }
    }
}
