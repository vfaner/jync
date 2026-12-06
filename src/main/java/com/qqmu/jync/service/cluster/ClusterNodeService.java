package com.qqmu.jync.service.cluster;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import jakarta.annotation.PreDestroy;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.ClusterNode;
import com.qqmu.jync.repository.ClusterNodeRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.etl.EtlScheduler;
import com.qqmu.jync.service.settings.ClusterEnabledResolver;

import lombok.extern.slf4j.Slf4j;

/**
 * The cluster registry and this node's lifecycle.
 *
 * <p>Visibility, not authority: execution is still arbitrated by the existing database leases.
 * When the registry is on (turned on from 集群管理, or pinned by {@code sync.cluster.enabled}),
 * each process writes one row (node id, version, heartbeat) so an administrator can see which
 * instances are alive; when it is off the registry stays empty and the rest of the application
 * behaves exactly as before. The switch can change at runtime, so the heartbeat executor is
 * started and stopped by {@link #reconcile()} rather than at construction.
 *
 * <p>{@link #drain()} is the graceful-exit path: the node stops accepting new work (the lease
 * guards consult {@link NodeState}), stops its CDC consumers and ETL triggers, then stays up
 * for inspection or is terminated by the platform. Cycles already running finish at their own
 * batch boundaries and release their leases.
 */
@Service
@Slf4j
public class ClusterNodeService {

    /** Rows older than this are noise; the page shows real outages well before it. */
    private static final long PRUNE_AFTER_MS = 7L * 24 * 3600 * 1000;
    /** How often a long-lived process re-runs the registry prune (startup already runs it). */
    private static final long PRUNE_INTERVAL_MS = 24L * 3600 * 1000;

    /** How often a node re-reads the shared switch; a save on another node lands within this. */
    private static final long RECONCILE_INTERVAL_MS = 10_000L;

    private final ClusterNodeRepository repository;
    private final NodeIdentity identity;
    private final NodeState state;
    private final ClusterEnabledResolver enabledResolver;
    private final SyncProperties properties;
    private final CdcConsumerManager cdcConsumers;
    private final EtlScheduler etlScheduler;
    /** Optional so service unit tests keep the constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaSourceManager kafkaSources;
    /** Optional for the same reason; a RocketMQ source holds its lease the same way. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.RocketMqSourceManager rocketMqSources;

    private ScheduledExecutorService heartbeat;

    /** Serializes a heartbeat save against the delete that stops the registry. */
    private final Object heartbeatLock = new Object();
    /** True after stopHeartbeat; an in-flight heartbeat must not recreate the deleted row. */
    private boolean registrationStopped;

    /** Set once the context is closing; a late reconcile tick must not restart the heartbeat. */
    private volatile boolean closed;

    /** Last registry prune; startup prunes, and a long-lived process repeats it daily. */
    private volatile long lastPruneAt;

    public ClusterNodeService(ClusterNodeRepository repository, NodeIdentity identity,
                              NodeState state, ClusterEnabledResolver enabledResolver,
                              SyncProperties properties,
                              CdcConsumerManager cdcConsumers, EtlScheduler etlScheduler) {
        this.repository = repository;
        this.identity = identity;
        this.state = state;
        this.enabledResolver = enabledResolver;
        this.properties = properties;
        this.cdcConsumers = cdcConsumers;
        this.etlScheduler = etlScheduler;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        reconcile();
    }

    /**
     * Applies the shared switch to this node's heartbeat: starts the executor and writes the
     * first row when enabled, stops the executor and removes the row when not. The scheduled
     * tick makes every node converge within one interval of a save made on another node.
     */
    @Scheduled(fixedDelay = RECONCILE_INTERVAL_MS)
    public void reconcileTick() {
        reconcile();
    }

    public synchronized void reconcile() {
        if (closed) {
            return;
        }
        boolean wanted = enabled();
        if (wanted) {
            if (heartbeat == null) {
                startHeartbeat();
            } else if (System.currentTimeMillis() - lastPruneAt >= PRUNE_INTERVAL_MS) {
                pruneRegistry();
            }
        } else if (heartbeat != null) {
            stopHeartbeat();
        }
    }

    private void startHeartbeat() {
        synchronized (heartbeatLock) {
            registrationStopped = false;
        }
        try {
            // Remove this host's stopped/expired predecessor rows once, so a restart does
            // not leave a duplicate per previous process. A live cloned peer has a fresh
            // heartbeat and is deliberately not touched.
            repository.deleteStaleRows(identity.host(), identity.registryId(),
                    Instant.now().minusMillis(heartbeatIntervalMs() * 3));
            heartbeatOnce();
        } catch (RuntimeException e) {
            // A registry write must never keep Jync from starting; the next heartbeat retries.
            log.warn("Cluster registry unavailable at startup: {}", e.toString());
        }
        // Pruning is maintenance, not registration: a failed DELETE must not keep this node
        // out of the registry. Stale rows from crashed peers would otherwise live until the
        // next restart, which a long-lived cluster may not have for months.
        pruneRegistry();
        long interval = heartbeatIntervalMs();
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "jync-cluster-heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(() -> {
            try {
                heartbeatOnce();
            } catch (RuntimeException e) {
                log.warn("Cluster heartbeat failed: {}", e.toString());
            }
        }, interval, interval, TimeUnit.MILLISECONDS);
        heartbeat = executor;
        log.info("Cluster registry enabled on {}: heartbeat every {} ms",
                identity.registryId(), interval);
    }

    private void stopHeartbeat() {
        ScheduledExecutorService executor;
        synchronized (heartbeatLock) {
            // A heartbeat task that already passed the enabled() check could otherwise
            // save() after deleteById(), recreating a row that nothing will ever prune.
            registrationStopped = true;
            executor = heartbeat;
            heartbeat = null;
            try {
                // The row described a registration that no longer exists; leaving it behind
                // would show this node as offline for a week until the pruning window passed.
                repository.deleteById(identity.registryId());
            } catch (RuntimeException e) {
                log.warn("Could not remove the cluster row for {}: {}",
                        identity.registryId(), e.toString());
            }
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        log.info("Cluster registry disabled on {}: heartbeat stopped", identity.registryId());
    }

    /** Drops rows whose owner stopped heartbeating long ago; best effort, never fatal. */
    private void pruneRegistry() {
        lastPruneAt = System.currentTimeMillis();
        try {
            repository.deleteByHeartbeatAtBefore(Instant.now().minusMillis(PRUNE_AFTER_MS));
        } catch (RuntimeException e) {
            log.debug("Cluster registry prune failed: {}", e.toString());
        }
    }

    /** One heartbeat write; public for tests and the drain path. */
    public void heartbeatOnce() {
        synchronized (heartbeatLock) {
            if (registrationStopped || !enabled()) {
                return;
            }
            Instant now = Instant.now();
            ClusterNode node = repository.findById(identity.registryId())
                    .orElseGet(ClusterNode::new);
            node.setNodeId(identity.registryId());
            node.setHost(identity.host());
            node.setPort(identity.port());
            node.setVersion(identity.version());
            // The row represents this process; startup removed the predecessor's rows.
            node.setStartedAt(identity.startedAt());
            node.setHeartbeatAt(now);
            node.setState(state.state().name());
            repository.save(node);
        }
    }

    /**
     * Takes this node out of service: refuse new leases, stop the daemons and triggers, keep the
     * registry row alive as DRAINING until the process actually stops. Running cycles are not
     * interrupted; they finish and release their own leases.
     */
    public void drain() {
        state.drain();
        if (enabled()) {
            try {
                heartbeatOnce();
            } catch (RuntimeException e) {
                log.warn("Cluster heartbeat failed while draining: {}", e.toString());
            }
        }
        try {
            cdcConsumers.stopAll();
        } catch (RuntimeException e) {
            log.warn("Stopping CDC consumers during drain failed: {}", e.toString());
        }
        if (kafkaSources != null) {
            try {
                kafkaSources.drain();
            } catch (RuntimeException e) {
                log.warn("Stopping Kafka source consumers during drain failed: {}", e.toString());
            }
        }
        if (rocketMqSources != null) {
            try {
                rocketMqSources.drain();
            } catch (RuntimeException e) {
                log.warn("Stopping RocketMQ source consumers during drain failed: {}",
                        e.toString());
            }
        }
        try {
            etlScheduler.shutdown();
        } catch (RuntimeException e) {
            log.warn("Stopping the ETL scheduler during drain failed: {}", e.toString());
        }
        log.warn("Node {} is draining: no new sync/CDC/ETL work starts here; running work"
                + " finishes and releases its leases", identity.id());
    }

    @PreDestroy
    public synchronized void onShutdown() {
        closed = true;
        if (heartbeat != null) {
            heartbeat.shutdownNow();
            heartbeat = null;
        }
        state.stop();
        if (enabled()) {
            try {
                heartbeatOnce();
            } catch (RuntimeException e) {
                log.debug("Could not mark node {} stopped: {}", identity.id(), e.toString());
            }
        }
    }

    /** Registry rows, oldest first. The page computes online/offline from the heartbeat. */
    public List<ClusterNode> nodes() {
        return repository.findAllByOrderByStartedAtAsc();
    }

    public boolean enabled() {
        return enabledResolver.isEnabled();
    }

    public long heartbeatIntervalMs() {
        return Math.max(1_000L, properties.getCluster().getHeartbeatMs());
    }

    /** A row is online while its heartbeat is inside three intervals and it is not stopped. */
    public boolean online(ClusterNode node) {
        if (node.getHeartbeatAt() == null) {
            return false;
        }
        if (NodeState.State.STOPPED.name().equals(node.getState())
                || NodeState.State.DRAINING.name().equals(node.getState())) {
            return false;
        }
        return node.getHeartbeatAt().isAfter(
                Instant.now().minusMillis(heartbeatIntervalMs() * 3));
    }

    public NodeIdentity identity() {
        return identity;
    }
}
