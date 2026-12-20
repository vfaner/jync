package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.annotation.PreDestroy;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.CaptureStrategyParser;
import com.qqmu.jync.service.connection.DataSourceManager;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Hourly housekeeping for PostgreSQL logical replication slots.
 *
 * <p>Two jobs:
 * <ol>
 *   <li>When {@code sync.cdc.pg.release-disabled-slot-hours} is set (&gt; 0), a PG-logical
 *       project that has stayed disabled for that many hours has its source slot released
 *       (and its baseline reset, so the next start rebuilds it). Disabled by default:
 *       stopping a task deliberately keeps the slot for a cheap resume.</li>
 *   <li>Slots named {@code <prefix><projectId>} whose project no longer exists (or is no
 *       longer PG logical CDC) are dropped only when inactive, only for the current
 *       database, and only after {@code orphan-slot-grace-hours} have elapsed. A slot whose
 *       project still runs PG logical CDC on another source config is never auto-dropped:
 *       multiple source configs on one cluster see each other's slots.</li>
 * </ol>
 *
 * <p>Never throws out of the scheduled method: one unreachable source must not stop the
 * sweep for the others.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class PgSlotMaintenanceService {

    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final DataSourceManager dataSourceManager;
    private final CdcOperationsService operationsService;
    private final SyncProperties properties;

    /** First sweep time a disabled PG project was seen; value 0 means the slot was released. */
    private final Map<Long, Long> disabledSince = new ConcurrentHashMap<>();
    /** Projects whose release API already ran; successful ones are never processed again. */
    private final Set<Long> released = ConcurrentHashMap.newKeySet();
    /** Release ran locally but the source slot could not be confirmed dropped. */
    private record PendingDrop(Long sourceDbId, String slotName, String publicationName) { }
    private final Map<Long, PendingDrop> pendingDrops = new ConcurrentHashMap<>();
    /** First sweep time a slot was seen orphaned (key: sourceDbId:slotName). */
    private final Map<String, Long> orphanSince = new ConcurrentHashMap<>();

    /** Sweep opens source connections one by one; run it off the shared scheduler threads. */
    private final ExecutorService sweepExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "jync-pg-slot-maintenance");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean sweepRunning = new AtomicBoolean();

    @Scheduled(initialDelay = 5 * 60_000L, fixedDelay = 60 * 60_000L)
    public void sweepScheduled() {
        if (!sweepRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            sweepExecutor.execute(() -> {
                try {
                    sweep();
                } catch (RuntimeException e) {
                    log.warn("PG slot maintenance sweep failed: {}", e.getMessage());
                } finally {
                    sweepRunning.set(false);
                }
            });
        } catch (RejectedExecutionException e) {
            sweepRunning.set(false);
        }
    }

    @PreDestroy
    void shutdownSweepExecutor() {
        sweepExecutor.shutdownNow();
    }

    public void sweep() {
        try {
            releaseDisabledSlots();
        } catch (RuntimeException e) {
            log.warn("PG slot auto-release sweep failed: {}", e.getMessage());
        }
        try {
            cleanupOrphanSlots();
        } catch (RuntimeException e) {
            log.warn("PG orphan slot cleanup sweep failed: {}", e.getMessage());
        }
    }

    private void releaseDisabledSlots() {
        int hours = properties.getCdc().getPg().getReleaseDisabledSlotHours();
        if (hours <= 0) {
            return;
        }
        long now = System.currentTimeMillis();
        long thresholdMs = hours * 3_600_000L;
        List<ProjectRepository.IdAndConfig> disabled = projectRepository.findDisabledIdAndConfig();
        Set<Long> stillDisabledPg = new HashSet<>();
        for (ProjectRepository.IdAndConfig row : disabled) {
            if (row.getId() == null
                    || CaptureStrategyParser.parse(row.getSyncConfig())
                            != CaptureStrategy.PG_LOGICAL_CDC) {
                continue;
            }
            stillDisabledPg.add(row.getId());
            if (released.contains(row.getId())) {
                retryPendingDrop(row.getId());
                continue;
            }
            long first = disabledSince.computeIfAbsent(row.getId(), k -> now);
            if (now - first < thresholdMs) {
                continue;
            }
            try {
                CdcOperationsService.PgSlotRelease outcome =
                        operationsService.releaseSlot(row.getId());
                released.add(row.getId());
                if (outcome != null && !outcome.released()
                        && outcome.sourceDbId() != null
                        && outcome.slotName() != null && !outcome.slotName().isBlank()) {
                    pendingDrops.put(row.getId(),
                            new PendingDrop(outcome.sourceDbId(), outcome.slotName(),
                                    outcome.publicationName()));
                }
                log.info("Auto-released the PG replication slot of project {} after it stayed"
                        + " disabled for {} hour(s); the next start rebuilds its baseline",
                        row.getId(), hours);
            } catch (RuntimeException e) {
                // Enabled again between the query and the call, draining, another node owns
                // the lease, etc. Log at debug: the next sweep retries.
                log.debug("Auto-release of the PG slot of project {} skipped: {}",
                        row.getId(), e.getMessage());
            }
        }
        disabledSince.keySet().retainAll(stillDisabledPg);
        released.retainAll(stillDisabledPg);
        pendingDrops.keySet().retainAll(stillDisabledPg);
    }

    /**
     * Retries only releases whose source slot could not be confirmed dropped on the first
     * attempt, against the exact source database and recorded slot name captured then.
     * Successful releases stay in {@link #released} and are never touched again (the old
     * retry dropped the publication and queried the source every hour forever, and used the
     * current prefix/source instead of the recorded ones).
     */
    private void retryPendingDrop(Long projectId) {
        PendingDrop pending = pendingDrops.get(projectId);
        if (pending == null) {
            return;
        }
        DatabaseConfig source = pending.sourceDbId() == null ? null
                : databaseConfigRepository.findById(pending.sourceDbId()).orElse(null);
        if (source == null || !isPgFamily(source)) {
            return;
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            boolean gone = PgLogicalCdcConsumer.dropSlotQuietly(conn, projectId,
                    pending.slotName(), pending.publicationName(), properties);
            if (gone) {
                pendingDrops.remove(projectId, pending);
                log.info("Retried release of PG replication slot '{}' of project {}: the"
                        + " slot is gone", pending.slotName(), projectId);
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not retry dropping released PG slot of project {}: {}",
                    projectId, e.getMessage());
        }
    }

    /**
     * Drop inactive {@code <slotPrefix><projectId>} slots whose project no longer exists.
     * Active slots are skipped (a consumer may still be draining); non-matching names are
     * left alone. Runs even when auto-release is disabled.
     */
    private void cleanupOrphanSlots() {
        String prefix = properties.getCdc().getPg().getSlotPrefix();
        if (prefix == null || prefix.isBlank()) {
            prefix = "jync_";
        }
        int graceHours = Math.max(0, properties.getCdc().getPg().getOrphanSlotGraceHours());
        long graceMs = graceHours * 3_600_000L;
        int maxDropsPerSweep = properties.getCdc().getPg().getOrphanSlotMaxDropsPerSweep();
        long now = System.currentTimeMillis();
        Set<String> stillOrphaned = new HashSet<>();
        for (DatabaseConfig source : databaseConfigRepository.findAll()) {
            if (source.getRole() != ConnectionRole.SOURCE || !isPgFamily(source)) {
                continue;
            }
            try (Connection conn = dataSourceManager.getConnection(source);
                 PreparedStatement ps = conn.prepareStatement(
                         "SELECT slot_name, active FROM pg_replication_slots"
                                 // left(...) = prefix avoids treating '_' in the configured
                                 // prefix as a LIKE wildcard (which scans unrelated slots).
                                 + " WHERE left(slot_name, ?) = ?"
                                 // Slots are cluster-wide; only slots belonging to the
                                 // current database can belong to this source config.
                                 // Without this filter every other database's slot on
                                 // the same PostgreSQL cluster looked orphaned and was
                                 // dropped during a sweep (multiple source configs on
                                 // one server lost all their slots after an upgrade).
                                 + " AND database = current_database()")) {
                ps.setInt(1, prefix.length());
                ps.setString(2, prefix);
                // Keyed by the actual slot name so a leading-zero suffix (jync_0007) is
                // dropped as that exact name, never as the canonical jync_7.
                Map<String, Long> slots = new HashMap<>();
                Map<String, Boolean> activeSlots = new HashMap<>();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String name = rs.getString(1);
                        if (name == null || !name.startsWith(prefix)) {
                            continue;
                        }
                        String suffix = name.substring(prefix.length());
                        if (!suffix.matches("[0-9]+")) {
                            continue;
                        }
                        try {
                            slots.put(name, Long.parseLong(suffix));
                            activeSlots.put(name, rs.getBoolean(2));
                        } catch (NumberFormatException ignored) {
                            // Very long digit suffix: not a project id.
                        }
                    }
                }
                List<String[]> dropCandidates = new ArrayList<>();
                for (Map.Entry<String, Long> entry : slots.entrySet()) {
                    String slotName = entry.getKey();
                    long projectId = entry.getValue();
                    Project project = projectRepository.findById(projectId).orElse(null);
                    if (ownsSlot(project, source.getId())) {
                        continue;
                    }
                    if (project != null) {
                        CaptureStrategy parsed = CaptureStrategyParser.parseOrNull(
                                project.getSyncConfig());
                        if (parsed == null || parsed == CaptureStrategy.PG_LOGICAL_CDC) {
                            // Another source config still drives this PG slot (for example the
                            // same PostgreSQL cluster registered under two connection entries,
                            // or a renamed connection config), or the strategy row is
                            // unreadable and would otherwise degrade to POLLING. Never
                            // auto-drop a slot that can still belong to a live PG CDC project.
                            log.debug("Not auto-dropping PG slot '{}' on source '{}': project {}"
                                    + " is PG_LOGICAL_CDC or has unreadable config with"
                                    + " sourceDbId {}", slotName, source.getName(),
                                    projectId, project.getSourceDbId());
                            continue;
                        }
                    }
                    String key = source.getId() + ":" + slotName;
                    stillOrphaned.add(key);
                    long firstSeen = orphanSince.computeIfAbsent(key, k -> now);
                    if (Boolean.TRUE.equals(activeSlots.get(slotName))) {
                        log.warn("PG replication slot '{}' is orphaned (project deleted,"
                                + " switched strategy or source) but is still active"
                                + " (source '{}'); it will be dropped once the consumer exits",
                                slotName, source.getName());
                        continue;
                    }
                    if (graceMs > 0 && now - firstSeen < graceMs) {
                        log.info("Orphan PG replication slot '{}' on source '{}' deferred for"
                                + " {}h grace period (first seen {} min ago); no drop yet",
                                slotName, source.getName(), graceHours,
                                Math.max(1, (now - firstSeen) / 60_000L));
                        continue;
                    }
                    dropCandidates.add(new String[] {slotName, String.valueOf(projectId)});
                }
                if (maxDropsPerSweep <= 0) {
                    if (!dropCandidates.isEmpty()) {
                        log.error("Automatic orphan PG slot cleanup is disabled by"
                                + " sync.cdc.pg.orphan-slot-max-drops-per-sweep<=0; {} orphan"
                                + " slot(s) left untouched on source '{}': {}", dropCandidates.size(),
                                source.getName(), dropCandidates.stream()
                                        .map(c -> c[0]).toList());
                    }
                } else if (dropCandidates.size() > maxDropsPerSweep) {
                    // A mass-drop is far more likely a misclassification bug / metadata
                    // restore than a legitimate cleanup. Refuse the whole batch and surface
                    // it for manual review instead of wiping the cluster's slots.
                    log.error("Refusing automatic orphan PG slot cleanup on source '{}': {}"
                            + " slots exceed the per-sweep safety cap {} — inspect the"
                            + " projects/slots before dropping manually (raise"
                            + " sync.cdc.pg.orphan-slot-max-drops-per-sweep only if every"
                            + " candidate is confirmed orphaned): {}", source.getName(),
                            dropCandidates.size(), maxDropsPerSweep,
                            dropCandidates.stream().map(c -> c[0]).toList());
                } else {
                    for (String[] candidate : dropCandidates) {
                        String slotName = candidate[0];
                        long projectId = Long.parseLong(candidate[1]);
                        String key = source.getId() + ":" + slotName;
                        if (PgLogicalCdcConsumer.dropSlotQuietly(conn, projectId, slotName,
                                properties)) {
                            orphanSince.remove(key);
                            log.warn("Dropped orphan PG replication slot '{}' on source '{}'"
                                    + " after grace period (project deleted or switched"
                                    + " strategy/source); check active projects before they"
                                    + " restart if this was unexpected", slotName,
                                    source.getName());
                        } else {
                            log.warn("Could not drop orphan PG replication slot '{}' on source"
                                    + " '{}' yet; it will be retried on the next sweep", slotName,
                                    source.getName());
                        }
                    }
                }
                cleanupOrphanPublications(conn, source, slots.values(), graceMs,
                        maxDropsPerSweep, now, stillOrphaned);
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not scan PG slots on source '{}' ({}): {}",
                        source.getName(), source.getId(), e.getMessage());
            }
        }
        orphanSince.keySet().retainAll(stillOrphaned);
    }

    /**
     * Drops leftover {@code <publicationPrefix><projectId>} publications whose project no
     * longer owns a PG logical CDC task. The slot sweep already removes the publication
     * through {@code dropSlotQuietly} when a slot row exists; this pass covers the case
     * where the slot was already dropped by hand (or by an earlier sweep) while the
     * publication survived, and the same ownership/grace/cap rules apply.
     */
    private void cleanupOrphanPublications(Connection conn, DatabaseConfig source,
                                           java.util.Collection<Long> slotProjectIds,
                                           long graceMs, int maxDropsPerSweep, long now,
                                           Set<String> stillOrphaned) {
        String prefix = properties.getCdc().getPg().getPublicationPrefix();
        if (prefix == null || prefix.isBlank()) {
            prefix = "jync_pub_";
        }
        List<String[]> candidates = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT pubname FROM pg_publication WHERE left(pubname, ?) = ?")) {
            ps.setInt(1, prefix.length());
            ps.setString(2, prefix);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String pubName = rs.getString(1);
                    if (pubName == null || !pubName.startsWith(prefix)) {
                        continue;
                    }
                    String suffix = pubName.substring(prefix.length());
                    if (!suffix.matches("[0-9]+")) {
                        continue;
                    }
                    long projectId;
                    try {
                        projectId = Long.parseLong(suffix);
                    } catch (NumberFormatException ignored) {
                        continue;
                    }
                    if (slotProjectIds.contains(projectId)) {
                        // A slot row for this id exists on this source: the slot pass owns
                        // the cleanup (dropSlotQuietly removes the publication too).
                        continue;
                    }
                    Project project = projectRepository.findById(projectId).orElse(null);
                    if (project != null) {
                        CaptureStrategy parsed = CaptureStrategyParser.parseOrNull(
                                project.getSyncConfig());
                        if (parsed == null || parsed == CaptureStrategy.PG_LOGICAL_CDC) {
                            continue;
                        }
                    }
                    String key = source.getId() + ":pub:" + pubName;
                    stillOrphaned.add(key);
                    long firstSeen = orphanSince.computeIfAbsent(key, k -> now);
                    if (graceMs > 0 && now - firstSeen < graceMs) {
                        log.info("Orphan PG publication '{}' on source '{}' deferred for {}h"
                                + " grace period (first seen {} min ago); no drop yet",
                                pubName, source.getName(), graceMs / 3_600_000L,
                                Math.max(1, (now - firstSeen) / 60_000L));
                        continue;
                    }
                    candidates.add(new String[] {pubName, String.valueOf(projectId)});
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not scan PG publications on source '{}' ({}): {}",
                    source.getName(), source.getId(), e.getMessage());
            return;
        }
        if (candidates.isEmpty()) {
            return;
        }
        if (maxDropsPerSweep <= 0) {
            log.error("Automatic orphan PG publication cleanup is disabled by"
                    + " sync.cdc.pg.orphan-slot-max-drops-per-sweep<=0; {} orphan"
                    + " publication(s) left untouched on source '{}': {}", candidates.size(),
                    source.getName(), candidates.stream().map(c -> c[0]).toList());
            return;
        }
        if (candidates.size() > maxDropsPerSweep) {
            log.error("Refusing automatic orphan PG publication cleanup on source '{}': {}"
                    + " publications exceed the per-sweep safety cap {}: {}", source.getName(),
                    candidates.size(), maxDropsPerSweep,
                    candidates.stream().map(c -> c[0]).toList());
            return;
        }
        for (String[] candidate : candidates) {
            String pubName = candidate[0];
            if (PgLogicalCdcConsumer.dropPublicationByName(conn, pubName)) {
                orphanSince.remove(source.getId() + ":pub:" + pubName);
                log.warn("Dropped orphan PG publication '{}' on source '{}' after grace period",
                        pubName, source.getName());
            } else {
                log.warn("Could not drop orphan PG publication '{}' on source '{}' yet; it"
                        + " will be retried on the next sweep", pubName, source.getName());
            }
        }
    }

    /**
     * Whether the project exists AND still uses this source configuration with the PG
     * logical strategy. A live PG logical project on another source config is kept by the
     * caller as well; only a deleted project or one no longer using PG logical CDC enters
     * the orphan path.
     */
    private boolean ownsSlot(Project project, Long sourceConfigId) {
        if (project == null) {
            return false;
        }
        return CaptureStrategyParser.parse(project.getSyncConfig())
                == CaptureStrategy.PG_LOGICAL_CDC
                && sourceConfigId != null
                && sourceConfigId.equals(project.getSourceDbId());
    }

    private static boolean isPgFamily(DatabaseConfig config) {
        DatabaseType effective = config.effectiveType();
        return effective != null && effective.getFamily() == DatabaseType.DialectFamily.POSTGRES;
    }
}
