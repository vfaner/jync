package com.qqmu.jync.controller;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.dto.Pager;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlPrecheckResult;
import com.qqmu.jync.service.etl.EtlPrecheckService;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlScheduler;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.service.etl.EtlTrendChart;

/**
 * Server-rendered ETL task management.
 *
 * <p>Same authorization split as the real-time project pages: the listing and read-only detail
 * are readable by every signed-in user, while the forms and every POST (save, schedule, run,
 * delete) are writer/admin-only through the blanket {@code POST /**} rule and the
 * {@code WRITER_ONLY_GET} entries for the forms. A viewer therefore never sees a button whose
 * submit would be refused.
 */
@Controller
@RequestMapping("/etl")
public class EtlController {

    private final EtlTaskService etlTaskService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlScheduler etlScheduler;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlProgressStore progressStore;
    private final EtlPrecheckService precheckService;
    private final EtlBatchService etlBatchService;

    public EtlController(EtlTaskService etlTaskService, EtlPrecheckService precheckService,
                         EtlBatchService etlBatchService) {
        this.etlTaskService = etlTaskService;
        this.precheckService = precheckService;
        this.etlBatchService = etlBatchService;
    }

    /**
     * One tab at a time, one page at a time. Batches own their members' schedule and
     * connections, so they are shown as collapsed cards; at most one is expanded (its members
     * are then paged separately). Loading only the visible rows also keeps the 2.5-second
     * background refresh cheap: next-run computations and member queries follow the page.
     */
    @GetMapping
    public String list(@RequestParam(defaultValue = "TASKS") String view,
                       @RequestParam(defaultValue = "1") Integer page,
                       @RequestParam(required = false, defaultValue = "10") Integer size,
                       @RequestParam(required = false) Integer spanL,
                       @RequestParam(required = false) Integer spanR,
                       @RequestParam(required = false) Long expandedBatchId,
                       @RequestParam(defaultValue = "1") Integer memberPage,
                       Model model) {
        String tab = "BATCHES".equalsIgnoreCase(view) ? "BATCHES" : "TASKS";
        boolean batchesView = "BATCHES".equals(tab);
        long taskCount = etlTaskService.countStandalone();
        long batchCount = etlBatchService.count();
        Pager pager = Pager.of(page, size, batchesView ? batchCount : taskCount, spanL, spanR);
        PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize());

        Map<Long, Boolean> running = new HashMap<>();
        Map<Long, Boolean> batchRunning = new HashMap<>();
        Map<Long, java.time.Instant> nextRuns = new HashMap<>();
        Map<Long, java.time.Instant> nextBatchRuns = new HashMap<>();
        List<EtlTask> standaloneTasks = List.of();
        List<EtlBatch> batches = List.of();
        Map<Long, Long> memberCounts = Map.of();
        List<EtlTask> expandedMembers = List.of();
        Pager memberPager = null;

        if (!batchesView) {
            standaloneTasks = etlTaskService.pageStandalone(request);
            for (EtlTask task : standaloneTasks) {
                running.put(task.getId(), etlTaskService.isRunning(task.getId()));
                if (etlScheduler != null) {
                    nextRuns.put(task.getId(), etlScheduler.nextRun(task.getId()));
                }
            }
        } else {
            batches = etlBatchService.page(request);
            List<Long> batchIds = new ArrayList<>();
            for (EtlBatch batch : batches) {
                batchIds.add(batch.getId());
                batchRunning.put(batch.getId(), etlBatchService.isRunning(batch.getId()));
                if (etlScheduler != null) {
                    nextBatchRuns.put(batch.getId(), etlScheduler.nextBatchRun(batch.getId()));
                }
            }
            memberCounts = etlBatchService.memberCounts(batchIds);
            if (expandedBatchId != null && batchIds.contains(expandedBatchId)) {
                // Only one batch expands; the member table has its own page so a batch with
                // hundreds of tables does not recreate the wall of rows this page removes.
                long members = etlBatchService.countMembers(expandedBatchId);
                memberPager = Pager.of(memberPage, 10, members, null, null);
                expandedMembers = etlBatchService.membersPage(expandedBatchId,
                        PageRequest.of(memberPager.getPage() - 1, 10));
                for (EtlTask member : expandedMembers) {
                    running.put(member.getId(), etlTaskService.isRunning(member.getId()));
                }
            } else {
                expandedBatchId = null;
            }
        }

        if (progressStore != null) {
            for (EtlProgress progress : progressStore.activeSince(
                    java.time.Instant.now().minus(EtlProgressStore.STALE_AFTER))) {
                // Only rows this page can show: an invisible run must not make the whole
                // page poll at the running cadence.
                if (progress.getTaskId() != null && running.containsKey(progress.getTaskId())) {
                    running.put(progress.getTaskId(), true);
                }
                if (progress.getBatchId() != null
                        && batchRunning.containsKey(progress.getBatchId())) {
                    batchRunning.put(progress.getBatchId(), true);
                }
            }
        }
        model.addAttribute("view", tab);
        model.addAttribute("taskCount", taskCount);
        model.addAttribute("batchCount", batchCount);
        model.addAttribute("pager", pager);
        model.addAttribute("anyRunning", running.containsValue(Boolean.TRUE)
                || batchRunning.containsValue(Boolean.TRUE));
        model.addAttribute("standaloneTasks", standaloneTasks);
        model.addAttribute("batches", batches);
        model.addAttribute("memberCounts", memberCounts);
        model.addAttribute("expandedBatchId", expandedBatchId);
        model.addAttribute("expandedMembers", expandedMembers);
        model.addAttribute("memberPager", memberPager);
        model.addAttribute("batchRunning", batchRunning);
        model.addAttribute("running", running);
        model.addAttribute("nextRuns", nextRuns);
        model.addAttribute("nextBatchRuns", nextBatchRuns);
        model.addAttribute("connectionNames", connectionNames());
        return "etl-list";
    }

    /**
     * Read-only task detail: the list names link here. Configuration and the latest outcome
     * are visible to every signed-in user; edit/run actions are gated by ownership in the
     * template, exactly like the list page.
     */
    @GetMapping("/{id:\\d+}")
    public String detail(@PathVariable Long id,
                         @RequestParam(defaultValue = "20") String range,
                         Model model, RedirectAttributes flash) {
        EtlTask task = etlTaskService.findById(id).orElse(null);
        if (task == null) {
            flash.addFlashAttribute("error", "error.etl.not.found");
            return "redirect:/etl";
        }
        EtlBatch batch = task.getBatchId() == null ? null
                : etlBatchService.findById(task.getBatchId()).orElse(null);
        model.addAttribute("task", task);
        model.addAttribute("batch", batch);
        List<EtlRun> runs = etlTaskService.recentRuns(id, EtlTrendChart.since(range));
        EtlProgress progress = etlTaskService.progress(id).orElse(null);
        model.addAttribute("progress", progress);
        model.addAttribute("running", etlTaskService.isRunning(id) || progress != null);
        model.addAttribute("nextRun", etlScheduler == null ? null : etlScheduler.nextRun(id));
        model.addAttribute("totalRows", etlTaskService.totalRowsWritten(id));
        model.addAttribute("summary", etlTaskService.summarySince(id,
                java.time.Instant.now().minus(24, java.time.temporal.ChronoUnit.HOURS)));
        model.addAttribute("runs", runs);
        model.addAttribute("range", range);
        addLastRun(model, runs);
        addTrend(model, runs);
        model.addAttribute("connectionNames", connectionNames());
        return "etl-detail";
    }

    @GetMapping("/new")
    public String createForm(Model model) {
        EtlTask task = new EtlTask();
        task.setWriteMode(EtlWriteMode.OVERWRITE);
        model.addAttribute("task", task);
        addFormOptions(model, task);
        return "etl-form";
    }

    @GetMapping("/{id}/edit")
    public String editForm(@PathVariable Long id, Model model, RedirectAttributes flash) {
        EtlTask task = etlTaskService.findById(id).orElse(null);
        if (task == null) {
            flash.addFlashAttribute("error", "error.etl.not.found");
            return "redirect:/etl";
        }
        AccessGuard.current().requireEditable(task.getOwnerUsername());
        model.addAttribute("task", task);
        addFormOptions(model, task);
        return "etl-form";
    }

    @PostMapping("/save")
    public String save(@ModelAttribute("task") EtlTask task, Model model,
                       RedirectAttributes flash) {
        try {
            etlTaskService.save(task, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.saved");
            return "redirect:/etl";
        } catch (IllegalArgumentException | IllegalStateException e) {
            model.addAttribute("error", e.getMessage());
            addFormOptions(model, task);
            return "etl-form";
        }
    }

    @PostMapping("/precheck")
    public String precheck(@ModelAttribute("task") EtlTask task, Model model) {
        try {
            if (task.getId() != null) {
                // The form names an existing task: rehearsal must be the task owner's too.
                etlTaskService.requireEditable(task.getId(), AccessGuard.current());
            }
            EtlPrecheckResult result = precheckService.check(task, AccessGuard.current());
            model.addAttribute("precheck", result);
        } catch (IllegalArgumentException | IllegalStateException e) {
            model.addAttribute("precheckError", e.getMessage());
        }
        addFormOptions(model, task);
        // Pass the task back to the form (it may have binding errors)
        model.addAttribute("task", task);
        return "etl-form";
    }

    @PostMapping("/{id}/start")
    public String start(@PathVariable Long id, RedirectAttributes flash) {
        return changeEnabled(id, true, flash);
    }

    @PostMapping("/{id}/stop")
    public String stop(@PathVariable Long id, RedirectAttributes flash) {
        return changeEnabled(id, false, flash);
    }

    @PostMapping("/{id}/run")
    public String runNow(@PathVariable Long id, RedirectAttributes flash) {
        try {
            // submit() has no actor of its own: the caller must qualify before it runs.
            etlTaskService.requireEditable(id, AccessGuard.current());
            if (etlTaskService.submit(id)) {
                flash.addFlashAttribute("message", "msg.etl.started");
            } else {
                flash.addFlashAttribute("error", "error.etl.running");
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl";
    }

    @PostMapping("/{id}/cancel")
    public String cancel(@PathVariable Long id, RedirectAttributes flash) {
        try {
            etlTaskService.requireEditable(id, AccessGuard.current());
            if (etlTaskService.cancel(id)) {
                flash.addFlashAttribute("message", "msg.etl.cancelRequested");
            } else {
                // The run finished between rendering the page and this click. That is not a
                // failure the operator must act on, so it is a notice, not an error.
                flash.addFlashAttribute("message", "msg.etl.alreadyFinished");
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/" + id;
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash) {
        try {
            etlTaskService.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl";
    }

    private String changeEnabled(Long id, boolean enabled, RedirectAttributes flash) {
        try {
            etlTaskService.setEnabled(id, enabled, AccessGuard.current());
            flash.addFlashAttribute("message",
                    enabled ? "msg.etl.enabled" : "msg.etl.disabled");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl";
    }

    private void addFormOptions(Model model, EtlTask task) {
        EtlTask stored = task == null || task.getId() == null
                ? null : etlTaskService.findById(task.getId()).orElse(null);
        if (stored != null) {
            // The form posts only the id: membership and the stored schedule are not fields.
            // Without this, a re-render after a rejected save or a precheck would show a member
            // as a standalone task — editable connections and a cron box the save then refuses.
            if (task.getBatchId() == null) {
                task.setBatchId(stored.getBatchId());
            }
            model.addAttribute("running", etlTaskService.isRunning(task.getId()));
        }
        if (task != null && task.getBatchId() != null) {
            // The banner and the locked connection pair come from the owning batch.
            etlBatchService.findById(task.getBatchId())
                    .ifPresent(batch -> model.addAttribute("batch", batch));
        }
        List<DatabaseConfig> connections = etlTaskService.connections();
        // A new task belongs to its creator; an edit keeps the stored owner's scope, so even an
        // administrator sees the connections the task was built from.
        String scope = EtlConnectionOptions.optionScope(
                stored == null ? null : stored.getOwnerUsername(), AccessGuard.current());
        List<DatabaseConfig> sources = EtlConnectionOptions.sources(connections,
                task == null ? null : task.getSourceDbId(), scope);
        Map<Long, String> connectionNames = new HashMap<>();
        for (DatabaseConfig config : connections) {
            connectionNames.put(config.getId(), config.getName());
        }
        model.addAttribute("connectionNames", connectionNames);
        model.addAttribute("connections", sources);
        model.addAttribute("targetConnections", EtlConnectionOptions.targets(connections,
                task == null ? null : task.getTargetDbId(), scope));
        model.addAttribute("writeModes", EtlWriteMode.values());
        // The form shows the SQL box or the Mongo fields, never both. Render the half the
        // task actually uses on the first paint rather than letting app.js correct it, which
        // would flash an empty extraction box at a Mongo operator.
        model.addAttribute("sourceMongo",
                isNativeMongo(sources, task == null ? null : task.getSourceDbId()));
        // The same first-paint rule for the three write-mode fields: a continuation only
        // applies to append and range overwrite, the range condition only bounds a range
        // overwrite, and the upsert key only names an upsert's match. A null mode is the
        // form's overwrite default. The fields stay in the form when hidden, so switching
        // modes back and forth keeps what was typed.
        EtlWriteMode mode = task == null ? null : task.getWriteMode();
        model.addAttribute("rangeApplicable", mode == EtlWriteMode.RANGE_OVERWRITE);
        // Same rule the runner and the save use, so a mode cannot show a field it never reads.
        model.addAttribute("resumeApplicable", mode != null && mode.supportsResume());
        model.addAttribute("upsertApplicable", mode == EtlWriteMode.UPSERT);
    }

    /** True when the chosen source is a native MongoDB connection (collection + filter). */
    private static boolean isNativeMongo(List<DatabaseConfig> sources, Long sourceDbId) {
        if (sourceDbId == null) {
            return false;
        }
        return sources.stream().anyMatch(source -> sourceDbId.equals(source.getId())
                && source.effectiveType() == DatabaseType.MONGODB_NATIVE);
    }

    /**
     * The last-run card and the bounded history table. A skipped trigger never updates the
     * task's last-run fields, so the card looks past those rows; the history table still shows
     * them (they are real trigger attempts).
     */
    private static void addLastRun(Model model, List<EtlRun> newestFirst) {
        EtlRun last = null;
        for (EtlRun run : newestFirst) {
            if (!Boolean.TRUE.equals(run.getSkipped())) {
                last = run;
                break;
            }
        }
        model.addAttribute("lastRun", last);
        model.addAttribute("lastRunRowsPerSecond", last == null ? null : rowsPerSecond(last));
        model.addAttribute("historyRuns", newestFirst.stream().limit(5).toList());
        model.addAttribute("historyTotal", newestFirst.size());
        model.addAttribute("trendFrom", newestFirst.isEmpty() ? null
                : newestFirst.get(newestFirst.size() - 1).getOccurredAt());
        model.addAttribute("trendTo", newestFirst.isEmpty() ? null
                : newestFirst.get(0).getOccurredAt());
    }

    private static void addTrend(Model model, List<EtlRun> newestFirst) {
        List<EtlRun> chronological = new ArrayList<>(newestFirst);
        Collections.reverse(chronological);
        List<Long> durations = new ArrayList<>(chronological.size());
        List<Long> rowsPerSecond = new ArrayList<>(chronological.size());
        for (EtlRun run : chronological) {
            durations.add(run.getDurationMs());
            rowsPerSecond.add(rowsPerSecond(run));
        }
        model.addAttribute("trendDurationPoints", EtlTrendChart.points(durations));
        model.addAttribute("trendRowsPoints", EtlTrendChart.points(rowsPerSecond));
        model.addAttribute("trendDurationMax", EtlTrendChart.max(durations));
        model.addAttribute("trendRowsMax", EtlTrendChart.max(rowsPerSecond));
        model.addAttribute("trendDurationArea", EtlTrendChart.area(durations));
        model.addAttribute("trendRowsArea", EtlTrendChart.area(rowsPerSecond));
    }

    private static Long rowsPerSecond(EtlRun run) {
        if (run.getDurationMs() == null || run.getDurationMs() <= 0
                || run.getAffectedRows() == null) {
            return null;
        }
        return Math.round(run.getAffectedRows() * 1000.0 / run.getDurationMs());
    }

    private Map<Long, String> connectionNames() {
        Map<Long, String> names = new HashMap<>();
        for (DatabaseConfig config : etlTaskService.connections()) {
            names.put(config.getId(), config.getName());
        }
        return names;
    }
}
