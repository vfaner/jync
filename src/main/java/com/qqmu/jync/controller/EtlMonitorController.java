package com.qqmu.jync.controller;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlScheduler;
import com.qqmu.jync.service.etl.EtlTaskService;

/**
 * Read-only cross-task ETL monitor. It answers "what is running and what happened recently?"
 * without changing the execution path; live per-run counters arrive with the progress store.
 */
@Controller
@RequestMapping("/etl")
public class EtlMonitorController {

    private static final Duration WINDOW = Duration.ofHours(24);

    private final EtlTaskService etlTaskService;
    private final EtlBatchService etlBatchService;
    private final EtlRunRepository runRepository;
    private final EtlBatchRunRepository batchRunRepository;
    private final EtlProgressStore progressStore;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlScheduler etlScheduler;

    public EtlMonitorController(EtlTaskService etlTaskService,
                                EtlBatchService etlBatchService,
                                EtlRunRepository runRepository,
                                EtlBatchRunRepository batchRunRepository,
                                EtlProgressStore progressStore) {
        this.etlTaskService = etlTaskService;
        this.etlBatchService = etlBatchService;
        this.runRepository = runRepository;
        this.batchRunRepository = batchRunRepository;
        this.progressStore = progressStore;
    }

    @GetMapping("/monitor")
    public String monitor(@RequestParam(required = false) Long taskId,
                          @RequestParam(required = false) Long batchId,
                          @RequestParam(required = false) Boolean success,
                          @RequestParam(defaultValue = "0") int page,
                          @RequestParam(defaultValue = "0") int batchPage,
                          Model model) {
        Instant now = Instant.now();
        Instant since = now.minus(WINDOW);

        com.qqmu.jync.repository.EtlRunSummary runSummary =
                runRepository.summaryBetween(since, now);
        com.qqmu.jync.repository.EtlBatchSummary batchSummary =
                batchRunRepository.summaryBetween(since, now);
        List<EtlTask> tasks = etlTaskService.findAll();
        List<EtlBatch> batches = etlBatchService.findAll();

        Map<Long, String> taskNames = new HashMap<>();
        Map<Long, String> batchNames = new HashMap<>();
        Map<Long, Long> taskBatchIds = new HashMap<>();
        for (EtlTask task : tasks) {
            taskNames.put(task.getId(), task.getName());
            taskBatchIds.put(task.getId(), task.getBatchId());
        }
        for (EtlBatch batch : batches) {
            batchNames.put(batch.getId(), batch.getName());
        }

        Map<Long, EtlProgress> taskProgress = new HashMap<>();
        Map<Long, EtlProgress> batchProgress = new HashMap<>();
        for (EtlProgress progress : progressStore.activeSince(
                now.minus(EtlProgressStore.STALE_AFTER))) {
            if (progress.getTaskId() != null) {
                taskProgress.put(progress.getTaskId(), progress);
            }
            if (progress.getBatchId() != null) {
                batchProgress.put(progress.getBatchId(), progress);
            }
        }
        // The in-process guard only knows this node. A progress row is the cluster-wide
        // evidence that another instance is running the task/batch.
        List<EtlTask> runningTasks = tasks.stream()
                .filter(task -> etlTaskService.isRunning(task.getId())
                        || taskProgress.containsKey(task.getId()))
                .toList();
        List<EtlBatch> runningBatches = batches.stream()
                .filter(batch -> etlBatchService.isRunning(batch.getId())
                        || batchProgress.containsKey(batch.getId()))
                .toList();

        long taskRunCount = number(runSummary == null ? null : runSummary.count());
        long taskSuccess = number(runSummary == null ? null : runSummary.success());
        long taskRows = number(runSummary == null ? null : runSummary.rowsWritten());
        long batchRunCount = number(batchSummary == null ? null : batchSummary.count());
        long batchSuccess = number(batchSummary == null ? null : batchSummary.success());

        Page<EtlRun> runPage = runRepository.search(taskId, success,
                PageRequest.of(Math.max(0, page), 20));
        Page<EtlBatchRun> batchRunPage = batchRunRepository.search(batchId, success,
                PageRequest.of(Math.max(0, batchPage), 20));
        model.addAttribute("runs", runPage.getContent());
        model.addAttribute("batchRuns", batchRunPage.getContent());
        model.addAttribute("runPage", runPage);
        model.addAttribute("batchRunPage", batchRunPage);
        model.addAttribute("taskId", taskId);
        model.addAttribute("batchId", batchId);
        model.addAttribute("success", success);
        Map<Long, java.time.Instant> nextRuns = new HashMap<>();
        Map<Long, java.time.Instant> nextBatchRuns = new HashMap<>();
        if (etlScheduler != null) {
            for (EtlTask task : tasks) {
                nextRuns.put(task.getId(), etlScheduler.nextRun(task.getId()));
            }
            for (EtlBatch batch : batches) {
                nextBatchRuns.put(batch.getId(), etlScheduler.nextBatchRun(batch.getId()));
            }
        }
        model.addAttribute("nextRuns", nextRuns);
        model.addAttribute("nextBatchRuns", nextBatchRuns);
        model.addAttribute("tasks", tasks);
        model.addAttribute("batches", batches);
        model.addAttribute("runningTasks", runningTasks);
        model.addAttribute("runningBatches", runningBatches);
        model.addAttribute("taskProgress", taskProgress);
        model.addAttribute("batchProgress", batchProgress);
        model.addAttribute("taskNames", taskNames);
        model.addAttribute("batchNames", batchNames);
        model.addAttribute("taskBatchIds", taskBatchIds);
        model.addAttribute("connectionNames", connectionNames());
        model.addAttribute("taskRunCount24", taskRunCount);
        model.addAttribute("taskSuccessCount24", taskSuccess);
        model.addAttribute("taskRows24", taskRows);
        model.addAttribute("batchRunCount24", batchRunCount);
        model.addAttribute("batchSuccessCount24", batchSuccess);
        return "etl-monitor";
    }

    private static long number(Number value) {
        return value == null ? 0L : value.longValue();
    }

    private Map<Long, String> connectionNames() {
        Map<Long, String> names = new HashMap<>();
        for (DatabaseConfig config : etlTaskService.connections()) {
            names.put(config.getId(), config.getName());
        }
        return names;
    }
}
