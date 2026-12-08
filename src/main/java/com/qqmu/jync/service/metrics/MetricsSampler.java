package com.qqmu.jync.service.metrics;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.qqmu.jync.config.MetricsProperties;
import com.qqmu.jync.model.AppMetricSample;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskMetricSample;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.AppMetricSampleRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.TaskMetricSampleRepository;
import com.qqmu.jync.service.SystemMetrics;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * Writes the process sample and the per-project throughput sample.
 *
 * <p>Sampling is a sidecar: each project is sampled inside its own catch, so one broken
 * project cannot cost the others their point, and nothing ever escapes into the scheduler —
 * an exception from a fixed-delay task cancels every subsequent run.
 */
@Component
@Slf4j
public class MetricsSampler {

    private final ProjectRepository projectRepository;
    private final SyncProgressRepository progressRepository;
    private final TaskMetricSampleRepository taskMetricRepository;
    private final AppMetricSampleRepository appMetricRepository;
    private final SyncTaskStore taskStore;
    private final CdcConsumerManager cdcConsumerManager;
    private final SystemMetrics systemMetrics;
    private final ProcessSample.Reader processReader;
    private final MetricsProperties properties;
    private final Clock clock;

    @Autowired
    public MetricsSampler(ProjectRepository projectRepository,
                          SyncProgressRepository progressRepository,
                          TaskMetricSampleRepository taskMetricRepository,
                          AppMetricSampleRepository appMetricRepository,
                          SyncTaskStore taskStore,
                          CdcConsumerManager cdcConsumerManager,
                          SystemMetrics systemMetrics,
                          MetricsProperties properties) {
        this(projectRepository, progressRepository, taskMetricRepository, appMetricRepository,
                taskStore, cdcConsumerManager, systemMetrics, ProcessSample::capture, properties,
                Clock.systemUTC());
    }

    /** Test seam: a fixed clock and a fake process reader, so no test waits a minute. */
    MetricsSampler(ProjectRepository projectRepository,
                   SyncProgressRepository progressRepository,
                   TaskMetricSampleRepository taskMetricRepository,
                   AppMetricSampleRepository appMetricRepository,
                   SyncTaskStore taskStore,
                   CdcConsumerManager cdcConsumerManager,
                   SystemMetrics systemMetrics,
                   ProcessSample.Reader processReader,
                   MetricsProperties properties,
                   Clock clock) {
        this.projectRepository = projectRepository;
        this.progressRepository = progressRepository;
        this.taskMetricRepository = taskMetricRepository;
        this.appMetricRepository = appMetricRepository;
        this.taskStore = taskStore;
        this.cdcConsumerManager = cdcConsumerManager;
        this.systemMetrics = systemMetrics;
        this.processReader = processReader;
        this.properties = properties;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${metrics.app-interval-ms:60000}",
            initialDelayString = "${metrics.app-interval-ms:60000}")
    public void sampleApp() {
        if (!properties.isEnabled()) {
            return;
        }
        try {
            ProcessSample sample = processReader.read(systemMetrics.snapshot());
            AppMetricSample row = new AppMetricSample();
            row.setSampledAt(clock.instant());
            row.setCpuPercent(sample.cpuPercent());
            row.setHeapUsed(sample.heapUsed());
            row.setHeapMax(sample.heapMax());
            row.setNonheapUsed(sample.nonheapUsed());
            row.setThreads(sample.threads());
            row.setGcCount(sample.gcCount());
            row.setGcTimeMs(sample.gcTimeMs());
            row.setSysLoadPercent(sample.sysLoadPercent());
            row.setSysMemPercent(sample.sysMemPercent());
            row.setDiskPercent(sample.diskPercent());
            appMetricRepository.save(row);
        } catch (Exception e) {
            log.warn("Process metric sample failed: {}", e.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "${metrics.task-interval-ms:60000}",
            initialDelayString = "${metrics.task-interval-ms:60000}")
    public void sampleTasks() {
        if (!properties.isEnabled()) {
            return;
        }
        Instant now = clock.instant();
        // One round is four queries total, not four per project: an id projection (the
        // entity carries the sync_config text), one grouped progress sum, one latest-sample
        // read and one batched task read. A prefetch failure skips the round rather than
        // writing zeros — a fake zero total would chart as a spike on the next round.
        java.util.List<Long> projectIds;
        java.util.Map<Long, Long> progressSums = new java.util.HashMap<>();
        java.util.Map<Long, TaskMetricSample> previousSamples = new java.util.HashMap<>();
        java.util.Map<Long, SyncTask> tasks;
        try {
            projectIds = projectRepository.findIdsByEnabledTrue();
            if (projectIds.isEmpty()) {
                return;
            }
            for (Object[] row : progressRepository.sumRowsSyncedByAllProjects()) {
                progressSums.put(((Number) row[0]).longValue(), ((Number) row[1]).longValue());
            }
            for (TaskMetricSample sample : taskMetricRepository.findLatestPerProject()) {
                previousSamples.put(sample.getProjectId(), sample);
            }
            tasks = taskStore.findByProjectIds(projectIds);
        } catch (Exception e) {
            log.warn("Task metric prefetch failed; skipping this sampling round: {}",
                    e.getMessage());
            return;
        }
        java.util.List<TaskMetricSample> rows = new java.util.ArrayList<>(projectIds.size());
        for (Long projectId : projectIds) {
            // Per-project isolation stays: one broken project must not cost the others
            // their point.
            try {
                rows.add(buildSample(projectId, now,
                        progressSums.getOrDefault(projectId, 0L),
                        previousSamples.get(projectId),
                        tasks.get(projectId)));
            } catch (Exception e) {
                log.warn("Task metric sample failed for project {}: {}",
                        projectId, e.getMessage());
            }
        }
        if (!rows.isEmpty()) {
            try {
                taskMetricRepository.saveAll(rows);
            } catch (Exception e) {
                log.warn("Task metric batch save failed: {}", e.getMessage());
            }
        }
    }

    /**
     * Samples one project on demand, for a run the periodic sampler cannot see.
     *
     * <p>{@link #sampleTasks()} only visits enabled projects. A manual 立即同步 on a stopped
     * project moves rows without ever being sampled, so its performance page stayed empty
     * however many rows the cycle moved. The runner takes a point before and after such a
     * run through here.
     *
     * <p>Never throws: the caller is a sync cycle, and a metrics failure must not surface as
     * a sync failure.
     */
    public void sampleProject(Long projectId) {
        if (!properties.isEnabled()) {
            return;
        }
        writeTaskSample(projectId, clock.instant());
    }

    /** The on-demand single-project path; the periodic round prefetches in batch instead. */
    private void writeTaskSample(Long projectId, Instant now) {
        try {
            // Summed in SQL: loading every progress row pulled its large cursor value once a
            // minute per project just to add up rowsSyncedTotal.
            long progressRows = progressRepository.sumRowsSyncedByProject(projectId);
            TaskMetricSample previous = taskMetricRepository
                    .findTopByProjectIdOrderBySampledAtDesc(projectId).orElse(null);
            SyncTask task = taskStore.find(projectId).orElse(null);
            taskMetricRepository.save(buildSample(projectId, now, progressRows, previous, task));
        } catch (Exception e) {
            log.warn("Task metric sample failed for project {}: {}", projectId, e.getMessage());
        }
    }

    /** Builds one sample from prefetched inputs; shared by the batch and on-demand paths. */
    private TaskMetricSample buildSample(Long projectId, Instant now, long progressRows,
                                         TaskMetricSample previous, SyncTask task) {
        // A CDC consumer's changes never reach SyncProgress: the polling engine writes the
        // baseline and then stops, so those rows are the only record of what CDC delivered —
        // without them a streaming project charts as permanently idle. A consumer owned by
        // this node supersedes both figures; lagSeconds() is -1 while disconnected, which
        // must read as "unknown", never as the frozen baseline timestamp.
        CdcRuntimeStats cdc = cdcConsumerManager.statsFor(projectId);
        long total = progressRows + (cdc == null ? 0L : cdc.getRowsApplied());
        Long cdcLagMs = null;
        if (cdc != null) {
            long lagSeconds = cdc.lagSeconds();
            cdcLagMs = lagSeconds < 0 ? null : lagSeconds * 1000L;
        }

        TaskMetricSample row = new TaskMetricSample();
        row.setProjectId(projectId);
        row.setSampledAt(now);
        row.setRowsTotal(total);
        // A running total cannot be charted as a rate, so each point carries the growth since
        // the previous one. The very first sample after a restart has nothing to subtract
        // from — null, not zero, or the chart would show a minute of no traffic. A negative
        // difference means the total was reset (清空进度, a rebuilt CDC baseline), not that
        // rows left the target, so that sample is a gap too — the same rule the database
        // sampler applies to its statement counter.
        row.setRowsDelta(deltaFrom(previous, total));
        row.setLagMs(cdc != null ? cdcLagMs : pollingLagMs(task, now));
        row.setConsecutiveFailures(task == null ? null : task.getConsecutiveFailures());
        row.setStatus(task == null || task.getStatus() == null ? null : task.getStatus().name());
        return row;
    }

    private static Long deltaFrom(TaskMetricSample previous, long total) {
        if (previous == null || previous.getRowsTotal() == null) {
            return null;
        }
        long delta = total - previous.getRowsTotal();
        return delta < 0 ? null : delta;
    }

    /**
     * Delay for a polling project: how long since the engine last finished a clean pass.
     *
     * <p>Not "how stale is the data" — progress only advances when rows land, so an idle
     * source would otherwise show hours of "delay" while the engine is polling every second.
     * Unknown when the task is not running, or has not completed a pass yet: there is no
     * heartbeat to measure from, and a stale timestamp must not stand in for one.
     */
    private Long pollingLagMs(SyncTask task, Instant now) {
        if (task == null || task.getStatus() != TaskStatus.RUNNING
                || task.getLastSuccessAt() == null) {
            return null;
        }
        // A clock that stepped backwards must not chart a negative delay.
        return Math.max(0L, Duration.between(task.getLastSuccessAt(), now).toMillis());
    }
}
