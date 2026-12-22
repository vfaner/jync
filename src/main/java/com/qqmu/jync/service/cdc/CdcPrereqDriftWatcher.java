package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.service.connection.DataSourceManager;

import lombok.extern.slf4j.Slf4j;

/**
 * Re-probes the sources of THIS node's running CDC projects for prerequisite drift: a DBA
 * flipping {@code binlog_format}, {@code wal_level}, ARCHIVELOG or supplemental logging
 * usually surfaces only later — at the next rotation, purge or restart — as a parked stream
 * with a purged/permission verdict. The connection-page probe already answers "can this
 * source serve CDC today"; running it again on a slow cadence against running projects turns
 * that answer into an early warning (alert category {@code CDC_PREREQ_DRIFT}; a failed
 * binlog-retention check is split into {@code CDC_LOG_RETENTION} by the collector).
 *
 * <p>Cost is one pooled connection plus the probe's catalog queries per project per
 * {@code sync.cdc.prereq-drift-ms} (default 10 minutes, 0 disables). The probe that opens a
 * live replication stream ({@code BINLOG_EVENT_READABLE}) is excluded: it is a startup-time
 * capability proof, not a drift signal, and re-opening streams on a cadence would be noise
 * on the source. A probe that throws (source unreachable, metadata hiccup) is skipped for
 * this round — the reachability story belongs to the existing unhealthy-connection alert.
 *
 * <p>Only failures count as drift: a check that was already failing when the consumer
 * started would have stopped the start or the stream itself, so "failing now" is the signal.
 */
@Component
@Slf4j
public class CdcPrereqDriftWatcher {

    /** One running project whose source currently fails at least one prerequisite check. */
    public record Drift(long projectId, String projectName, List<String> failedChecks,
                        Map<String, String> failedDetails) {
        public Drift {
            failedChecks = failedChecks == null ? List.of() : List.copyOf(failedChecks);
            failedDetails = failedDetails == null ? Map.of() : Map.copyOf(failedDetails);
        }

        public Drift(long projectId, String projectName, List<String> failedChecks) {
            this(projectId, projectName, failedChecks, Map.of());
        }
    }

    private static final Set<String> EXCLUDED = Set.of(CdcProbeResult.BINLOG_EVENT_READABLE);

    private final CdcConsumerManager manager;
    private final DataSourceManager dataSourceManager;
    private final BinlogCdcProbe binlogProbe;
    private final LogMinerCdcProbe logMinerProbe;
    private final PgLogicalReplicationCdcProbe pgProbe;
    private final SqlServerCdcProbe sqlServerProbe;
    private final YStreamCdcProbe yStreamProbe;
    private final SyncProperties properties;

    private final Map<Long, Drift> drift = new ConcurrentHashMap<>();
    private final Map<Long, Long> lastScanMs = new ConcurrentHashMap<>();

    public CdcPrereqDriftWatcher(CdcConsumerManager manager,
                                 DataSourceManager dataSourceManager,
                                 BinlogCdcProbe binlogProbe,
                                 LogMinerCdcProbe logMinerProbe,
                                 PgLogicalReplicationCdcProbe pgProbe,
                                 SqlServerCdcProbe sqlServerProbe,
                                 YStreamCdcProbe yStreamProbe,
                                 SyncProperties properties) {
        this.manager = manager;
        this.dataSourceManager = dataSourceManager;
        this.binlogProbe = binlogProbe;
        this.logMinerProbe = logMinerProbe;
        this.pgProbe = pgProbe;
        this.sqlServerProbe = sqlServerProbe;
        this.yStreamProbe = yStreamProbe;
        this.properties = properties;
    }

    /**
     * Probes run here, never on the shared scheduler thread: one unreachable source can hold
     * a connection attempt for the driver's connect timeout, and the scheduler is otherwise a
     * single thread that also supervises CDC consumers, samples metrics and writes cluster
     * heartbeats. The flag collapses overlapping triggers — a scan that outlives its 60-second
     * tick is simply not queued twice.
     */
    private final java.util.concurrent.ExecutorService probeExecutor =
            java.util.concurrent.Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "jync-prereq-drift");
                thread.setDaemon(true);
                return thread;
            });
    private final java.util.concurrent.atomic.AtomicBoolean running =
            new java.util.concurrent.atomic.AtomicBoolean();

    /** Projects currently drifting; the alert collector renders one event per entry. */
    public Map<Long, Drift> currentDrift() {
        return drift;
    }

    @Scheduled(fixedDelay = 60_000L)
    void tick() {
        if (running.compareAndSet(false, true)) {
            probeExecutor.submit(() -> {
                try {
                    scan();
                } catch (RuntimeException e) {
                    log.warn("Prerequisite drift scan failed; retrying next interval", e);
                } finally {
                    running.set(false);
                }
            });
        }
    }

    @jakarta.annotation.PreDestroy
    void shutdown() {
        probeExecutor.shutdownNow();
    }

    void scan() {
        long intervalMs = properties.getCdc().getPrereqDriftMs();
        Map<Long, CdcConsumerManager.DriftSubject> subjects = manager.driftSubjects();
        if (intervalMs <= 0) {
            drift.clear();
            lastScanMs.clear();
            return;
        }
        // A stopped consumer must not keep its alert alive: the collector only clears a
        // state whose signal disappeared, and a vanished subject emits no signal.
        drift.keySet().retainAll(subjects.keySet());
        lastScanMs.keySet().retainAll(subjects.keySet());
        long now = System.currentTimeMillis();
        for (Map.Entry<Long, CdcConsumerManager.DriftSubject> entry : subjects.entrySet()) {
            long projectId = entry.getKey();
            Long last = lastScanMs.get(projectId);
            if (last != null && now - last < intervalMs) {
                continue;
            }
            lastScanMs.put(projectId, now);
            CdcConsumerManager.DriftSubject subject = entry.getValue();
            try (Connection conn = dataSourceManager.getConnection(subject.source())) {
                List<CdcProbeResult.Check> checks = probe(subject, conn);
                if (checks == null) {
                    continue;
                }
                List<CdcProbeResult.Check> failedChecks = checks.stream()
                        .filter(check -> !check.isPassed())
                        .filter(check -> !EXCLUDED.contains(check.getName()))
                        .toList();
                if (failedChecks.isEmpty()) {
                    drift.remove(projectId);
                } else {
                    List<String> failed = failedChecks.stream()
                            .map(CdcProbeResult.Check::getName)
                            .toList();
                    Map<String, String> details = new java.util.LinkedHashMap<>();
                    for (CdcProbeResult.Check check : failedChecks) {
                        details.putIfAbsent(check.getName(),
                                check.getDetail() == null ? "" : check.getDetail());
                    }
                    drift.put(projectId, new Drift(projectId, subject.projectName(), failed,
                            details));
                }
            } catch (Exception e) {
                // Unreachable source or a probe that cannot answer: not a drift verdict.
                // The unhealthy-connection alert owns reachability; retry next interval.
                log.debug("Prerequisite drift probe skipped for project {}: {}",
                        projectId, e.toString());
            }
        }
    }

    /** The same probes the connection test runs, picked by capture strategy. */
    private List<CdcProbeResult.Check> probe(CdcConsumerManager.DriftSubject subject,
                                             Connection conn) {
        CaptureStrategy strategy = subject.strategy();
        if (strategy == null) {
            return null;
        }
        // Per-table prerequisite checks (supplemental logging, replica identity, capture
        // instances) only run with the project's selected tables; an empty list would make
        // the watcher blind to exactly the table-level drift it exists to catch.
        java.util.List<String[]> ownerTables = CdcOperationsService.ownerTables(
                configWithTables(subject.selectedTables()), subject.source(), conn);
        return switch (strategy) {
            // decodeEvents=false: opening a throwaway replication stream on the drift
            // cadence is source noise, and the decode verdict cannot drift on its own.
            case BINLOG_CDC -> binlogProbe.probe(conn, subject.source(), 0L, false).failures();
            case LOGMINER_CDC -> logMinerProbe.probe(conn, ownerTables, subject.source())
                    .failures();
            case PG_LOGICAL_CDC -> pgProbe.probeForDrift(conn, ownerTables,
                    subject.source(), dataSourceManager).failures();
            case SQLSERVER_CDC -> sqlServerProbe.probe(conn, ownerTables).failures();
            case YSTREAM_CDC -> yStreamProbe.probe(conn, ownerTables,
                    subject.projectId()).failures();
            default -> null;
        };
    }

    private static com.qqmu.jync.dto.SyncConfig configWithTables(java.util.Set<String> tables) {
        com.qqmu.jync.dto.SyncConfig config = new com.qqmu.jync.dto.SyncConfig();
        config.setTables(tables == null
                ? new java.util.LinkedHashSet<>() : new java.util.LinkedHashSet<>(tables));
        return config;
    }
}
