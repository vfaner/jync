package com.qqmu.jync.controller;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.data.domain.PageRequest;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.data.domain.Sort;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;
import org.springframework.web.util.UriComponentsBuilder;

import jakarta.servlet.http.HttpServletRequest;

import com.qqmu.jync.dto.Pager;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlPrecheckResult;
import com.qqmu.jync.service.etl.EtlPrecheckService;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlScheduler;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.service.etl.EtlTrendChart;
import com.qqmu.jync.service.bulk.BulkEtlCsvService;
import com.qqmu.jync.service.bulk.BulkImportResult;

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
    private BulkEtlCsvService csvImport;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlScheduler etlScheduler;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlProgressStore progressStore;
    private final EtlPrecheckService precheckService;
    private final EtlBatchService etlBatchService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargets;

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
                       @RequestParam(required = false) String q,
                       @RequestParam(required = false) String memberQuery,
                       @RequestParam(defaultValue = "ID") String memberSort,
                       @RequestParam(defaultValue = "ALL") String status,
                       @RequestParam(required = false) String fragment,
                       Model model) {
        String tab = "BATCHES".equalsIgnoreCase(view) ? "BATCHES" : "TASKS";
        boolean batchesView = "BATCHES".equals(tab);
        String query = q == null || q.isBlank() ? null : q.trim();
        String memberNeedle = memberQuery == null || memberQuery.isBlank()
                ? null : memberQuery.trim();
        String memberSortKey = switch (memberSort == null ? ""
                : memberSort.trim().toUpperCase(java.util.Locale.ROOT)) {
            case "NAME" -> "NAME";
            case "TARGET" -> "TARGET";
            default -> "ID";
        };
        String statusKey = switch (status == null ? ""
                : status.trim().toUpperCase(java.util.Locale.ROOT)) {
            case "RUNNING" -> "RUNNING";
            case "ENABLED" -> "ENABLED";
            case "DISABLED" -> "DISABLED";
            case "MANUAL" -> "MANUAL";
            default -> "ALL";
        };

        // One progress read for this page: it feeds both the RUNNING filter and the badges.
        Set<Long> activeTaskIds = new HashSet<>();
        Set<Long> activeBatchIds = new HashSet<>();
        if (progressStore != null) {
            for (EtlProgress progress : progressStore.activeSince(
                    java.time.Instant.now().minus(EtlProgressStore.STALE_AFTER))) {
                if (progress.getTaskId() != null) {
                    activeTaskIds.add(progress.getTaskId());
                }
                if (progress.getBatchId() != null) {
                    activeBatchIds.add(progress.getBatchId());
                }
            }
        }
        Set<Long> runningTaskIds = new HashSet<>(etlTaskService.locallyRunningTaskIds());
        runningTaskIds.addAll(activeTaskIds);
        Set<Long> runningBatchIds = new HashSet<>(etlBatchService.locallyRunningBatchIds());
        runningBatchIds.addAll(activeBatchIds);
        List<Long> taskFilterIds = "RUNNING".equals(statusKey)
                ? nonEmpty(runningTaskIds) : List.of(-1L);
        List<Long> batchFilterIds = "RUNNING".equals(statusKey)
                ? nonEmpty(runningBatchIds) : List.of(-1L);
        long taskCount = etlTaskService.countStandalone(query, statusKey, taskFilterIds);
        long batchCount = etlBatchService.countBatches(query, statusKey, batchFilterIds);
        Pager pager = Pager.of(page, size, batchesView ? batchCount : taskCount, spanL, spanR);
        PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize());

        Map<Long, Boolean> running = new HashMap<>();
        Map<Long, Boolean> batchRunning = new HashMap<>();
        Map<Long, Integer> batchEffectiveParallelism = new HashMap<>();
        Map<Long, java.time.Instant> nextRuns = new HashMap<>();
        Map<Long, java.time.Instant> nextBatchRuns = new HashMap<>();
        List<com.qqmu.jync.repository.EtlTaskListRow> standaloneTasks = List.of();
        List<EtlBatch> batches = List.of();
        Map<Long, Long> memberCounts = Map.of();
        List<com.qqmu.jync.repository.EtlTaskListRow> expandedMembers = List.of();
        Pager memberPager = null;

        if (!batchesView) {
            standaloneTasks = etlTaskService.searchStandalone(
                    query, statusKey, taskFilterIds, request);
            for (com.qqmu.jync.repository.EtlTaskListRow task : standaloneTasks) {
                running.put(task.id(), etlTaskService.isRunning(task.id()));
                if (etlScheduler != null) {
                    nextRuns.put(task.id(), etlScheduler.nextRun(task.id()));
                }
            }
        } else {
            batches = etlBatchService.searchBatches(query, statusKey, batchFilterIds, request);
            List<Long> batchIds = new ArrayList<>();
            for (EtlBatch batch : batches) {
                batchIds.add(batch.getId());
                batchRunning.put(batch.getId(), etlBatchService.isRunning(batch.getId()));
                batchEffectiveParallelism.put(batch.getId(),
                        Math.min(8, Math.max(1, etlBatchService.effectiveParallelism(batch))));
                if (etlScheduler != null) {
                    nextBatchRuns.put(batch.getId(), etlScheduler.nextBatchRun(batch.getId()));
                }
            }
            memberCounts = etlBatchService.memberCounts(batchIds);
            if (expandedBatchId != null && batchIds.contains(expandedBatchId)) {
                // Only one batch expands; the member table has its own page so a batch with
                // hundreds of tables does not recreate the wall of rows this page removes.
                long members = etlBatchService.countMembers(expandedBatchId, memberNeedle);
                memberPager = Pager.of(memberPage, 10, members, null, null);
                Sort sort = switch (memberSortKey) {
                    case "NAME" -> Sort.by("name").and(Sort.by("id"));
                    case "TARGET" -> Sort.by("targetTable").and(Sort.by("id"));
                    default -> Sort.by("id");
                };
                expandedMembers = etlBatchService.membersPage(expandedBatchId, memberNeedle,
                        PageRequest.of(memberPager.getPage() - 1, 10, sort));
                for (com.qqmu.jync.repository.EtlTaskListRow member : expandedMembers) {
                    running.put(member.id(), etlTaskService.isRunning(member.id()));
                }
            } else {
                expandedBatchId = null;
            }
        }

        // Only rows this page can show: an invisible run must not make the whole page poll
        // at the running cadence.
        for (Long taskId : activeTaskIds) {
            if (running.containsKey(taskId)) {
                running.put(taskId, true);
            }
        }
        for (Long batchId : activeBatchIds) {
            if (batchRunning.containsKey(batchId)) {
                batchRunning.put(batchId, true);
            }
        }
        // The edit form carries this back: its own referer is the edit page, so only an
        // explicit return path can restore the tab, filters and expanded batch.
        UriComponentsBuilder back = UriComponentsBuilder.fromPath("/etl")
                .queryParam("view", tab)
                .queryParam("status", statusKey)
                .queryParam("page", pager.getPage())
                .queryParam("size", pager.getSize());
        if (query != null) {
            back.queryParam("q", query);
        }
        if (batchesView && expandedBatchId != null) {
            back.queryParam("expandedBatchId", expandedBatchId)
                    .queryParam("memberPage", memberPage)
                    .queryParam("memberSort", memberSortKey);
            if (memberNeedle != null) {
                back.queryParam("memberQuery", memberNeedle);
            }
        }
        model.addAttribute("returnTo", back.build().encode().toUriString());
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
        model.addAttribute("query", query);
        model.addAttribute("status", statusKey);
        model.addAttribute("memberQuery", memberNeedle);
        model.addAttribute("memberSort", memberSortKey);
        model.addAttribute("batchRunning", batchRunning);
        model.addAttribute("batchEffectiveParallelism", batchEffectiveParallelism);
        model.addAttribute("running", running);
        model.addAttribute("nextRuns", nextRuns);
        model.addAttribute("nextBatchRuns", nextBatchRuns);
        model.addAttribute("connectionNames", connectionNames());
        model.addAttribute("kafkaTargetNames", kafkaTargetNames());
        model.addAttribute("globalBatchParallelism",
                Math.min(8, Math.max(1, etlBatchService.globalBatchParallelism())));
        // The poller asks for the live fragment only; the full page (nav, inline dictionary,
        // SVG sprite) was parsed and discarded every 2.5 s otherwise.
        return "etl-live".equals(fragment) ? "etl-list :: #etl-live" : "etl-list";
    }

    /** A non-empty IN list keeps the RUNNING predicate valid on every dialect. */
    private static List<Long> nonEmpty(Set<Long> ids) {
        return ids.isEmpty() ? List.of(-1L) : new ArrayList<>(ids);
    }

    /**
     * Read-only task detail: the list names link here. Configuration and the latest outcome
     * are visible to every signed-in user; edit/run actions are gated by ownership in the
     * template, exactly like the list page.
     */
    @GetMapping("/{id:\\d+}")
    public String detail(@PathVariable Long id,
                         @RequestParam(defaultValue = "20") String range,
                         @RequestParam(required = false) String fragment,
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
        model.addAttribute("kafkaTargetNames", kafkaTargetNames());
        return "etl-live".equals(fragment) ? "etl-detail :: #etl-live" : "etl-detail";
    }

    /**
     * One task run, opened from the change log. The batch drill-down already exists; this is
     * the equivalent for a standalone run (and a batch member's own attempt).
     */
    @GetMapping("/runs/{runId:\\d+}")
    public String runDetail(@PathVariable Long runId, Model model, RedirectAttributes flash) {
        EtlRun run = etlTaskService.run(runId).orElse(null);
        if (run == null) {
            flash.addFlashAttribute("error", "error.etl.run.notFound");
            return "redirect:/change-logs?type=ETL&etlView=TASKS";
        }
        EtlTask task = etlTaskService.findById(run.getEtlTaskId()).orElse(null);
        EtlBatch batch = task == null || task.getBatchId() == null ? null
                : etlBatchService.findById(task.getBatchId()).orElse(null);
        model.addAttribute("run", run);
        model.addAttribute("task", task);
        model.addAttribute("batch", batch);
        // Only the newest run's stored summary is this run's; older rows have no error text.
        boolean latest = task != null && run.getOccurredAt() != null
                && run.getOccurredAt().equals(task.getLastRunTime());
        model.addAttribute("latestRunSummary",
                latest ? task.getLastRunResult() : null);
        return "etl-run-detail";
    }

    @GetMapping("/import/template")
    public ResponseEntity<byte[]> importTemplate() {
        byte[] body = ("\uFEFF"
                + BulkEtlCsvService.header(LocaleContextHolder.getLocale()) + "\n"
                + "# " + BulkEtlCsvService.EXAMPLE_ROW + "\n")
                .getBytes(StandardCharsets.UTF_8);
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                        .filename("jync-etl-tasks.csv", StandardCharsets.UTF_8)
                        .build().toString())
                .contentType(MediaType.parseMediaType("text/csv;charset=UTF-8"))
                .body(body);
    }

    @PostMapping("/import")
    public String importCsv(@RequestParam("file") MultipartFile file,
                            @RequestParam(required = false) String returnTo,
                            RedirectAttributes flash) {
        if (!AccessGuard.current().canWrite()) {
            throw new org.springframework.security.access.AccessDeniedException("error.forbidden");
        }
        try {
            BulkImportResult result = csvImport.importCsv(file.getInputStream(),
                    AccessGuard.current());
            flash.addFlashAttribute("importReport", result);
            flash.addFlashAttribute("message", "msg.csv.imported");
        } catch (IOException | RuntimeException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.csv.import" : e.getMessage());
        }
        return EtlNavigation.returnTo(returnTo, "/etl?view=TASKS");
    }

    @GetMapping("/new")
    public String createForm(Model model,
                             @RequestParam(required = false) String returnTo) {
        EtlTask task = new EtlTask();
        task.setWriteMode(EtlWriteMode.OVERWRITE);
        model.addAttribute("task", task);
        model.addAttribute("returnTo", returnTo);
        model.addAttribute("backTo", EtlNavigation.safeReturnTo(returnTo, "/etl"));
        addFormOptions(model, task);
        return "etl-form";
    }

    @GetMapping("/{id}/edit")
    public String editForm(@PathVariable Long id, Model model, RedirectAttributes flash,
                           @RequestParam(required = false) String returnTo) {
        EtlTask task = etlTaskService.findById(id).orElse(null);
        if (task == null) {
            flash.addFlashAttribute("error", "error.etl.not.found");
            return "redirect:/etl";
        }
        AccessGuard.current().requireEditable(task.getOwnerUsername());
        model.addAttribute("task", task);
        model.addAttribute("returnTo", returnTo);
        model.addAttribute("backTo", safeTaskBackTo(returnTo));
        addFormOptions(model, task);
        return "etl-form";
    }

    /**
     * The member-edit shortcut passes the edit page itself as returnTo so saving stays on the
     * form; Back/Cancel should not reload that same page, so only list-like paths are used.
     */
    private static String safeTaskBackTo(String returnTo) {
        String safe = EtlNavigation.safeReturnTo(returnTo, "/etl");
        return safe.equals("/etl") || safe.matches("^/etl/\\d+/edit$") ? "/etl" : safe;
    }

    @PostMapping("/save")
    public String save(@ModelAttribute("task") EtlTask task, Model model,
                       RedirectAttributes flash,
                       @RequestParam(required = false) String returnTo) {
        try {
            boolean creating = task.getId() == null;
            etlTaskService.save(task, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.saved");
            // A new standalone task belongs to the task tab. Editing an existing task stays
            // on its edit page by default so Save/Precheck do not throw the operator back to
            // a list; callers that came from a list/batch state still pass returnTo.
            String fallback = creating
                    ? "/etl?view=TASKS" : "/etl/" + task.getId() + "/edit";
            return EtlNavigation.returnTo(creating ? null : returnTo, fallback);
        } catch (IllegalArgumentException | IllegalStateException e) {
            model.addAttribute("error", e.getMessage());
            model.addAttribute("returnTo", returnTo);
            model.addAttribute("backTo", safeTaskBackTo(returnTo));
            addFormOptions(model, task);
            return "etl-form";
        }
    }

    @PostMapping("/precheck")
    public String precheck(@ModelAttribute("task") EtlTask task, Model model,
                           @RequestParam(required = false) String returnTo) {
        model.addAttribute("returnTo", returnTo);
        model.addAttribute("backTo", safeTaskBackTo(returnTo));
        try {
            if (task.getId() != null) {
                // The form names an existing task: rehearsal must be the task owner's too.
                EtlTask stored = etlTaskService.requireEditable(task.getId(), AccessGuard.current());
                // Server-owned fields are not form fields; precheck must see the stored values,
                // i.e. exactly what the next run will resolve, and the re-rendered page must
                // keep the stored last-run card/batch banner.
                restoreServerOwned(task, stored);
            } else {
                // Never trust client-supplied run state on a new-task form.
                clearServerOwned(task);
            }
            EtlPrecheckResult result = precheckService.check(task, AccessGuard.current());
            model.addAttribute("precheck", result);
        } catch (IllegalArgumentException | IllegalStateException e) {
            model.addAttribute("precheckError", e.getMessage());
        }
        if (task.getId() == null) {
            clearServerOwned(task);
        }
        addFormOptions(model, task);
        // Pass the task back to the form (it may have binding errors)
        model.addAttribute("task", task);
        return "etl-form";
    }

    private static void restoreServerOwned(EtlTask form, EtlTask stored) {
        form.setBatchId(stored.getBatchId());
        form.setRunIndex(stored.getRunIndex());
        form.setLastSuccessStart(stored.getLastSuccessStart());
        form.setLastRunTime(stored.getLastRunTime());
        form.setLastRunSuccess(stored.getLastRunSuccess());
        form.setLastRunResult(stored.getLastRunResult());
        form.setOwnerUsername(stored.getOwnerUsername());
        form.setEnabled(stored.getEnabled());
        form.setCreatedAt(stored.getCreatedAt());
        form.setUpdatedAt(stored.getUpdatedAt());
    }

    private static void clearServerOwned(EtlTask form) {
        form.setBatchId(null);
        form.setRunIndex(null);
        form.setLastSuccessStart(null);
        form.setLastRunTime(null);
        form.setLastRunSuccess(null);
        form.setLastRunResult(null);
        form.setOwnerUsername(null);
        form.setEnabled(false);
        form.setCreatedAt(null);
        form.setUpdatedAt(null);
    }

    @PostMapping("/{id}/start")
    public String start(@PathVariable Long id, RedirectAttributes flash,
                        HttpServletRequest request) {
        return changeEnabled(id, true, flash, request);
    }

    @PostMapping("/{id}/stop")
    public String stop(@PathVariable Long id, RedirectAttributes flash,
                       HttpServletRequest request) {
        return changeEnabled(id, false, flash, request);
    }

    @PostMapping("/{id}/run")
    public String runNow(@PathVariable Long id, RedirectAttributes flash,
                         HttpServletRequest request) {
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
        return EtlNavigation.back(request, "/etl");
    }

    @PostMapping("/{id}/cancel")
    public String cancel(@PathVariable Long id, RedirectAttributes flash,
                         HttpServletRequest request) {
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
        return EtlNavigation.back(request, "/etl/" + id);
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash,
                         HttpServletRequest request) {
        try {
            etlTaskService.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return EtlNavigation.back(request, "/etl");
    }

    private String changeEnabled(Long id, boolean enabled, RedirectAttributes flash,
                                 HttpServletRequest request) {
        try {
            etlTaskService.setEnabled(id, enabled, AccessGuard.current());
            flash.addFlashAttribute("message",
                    enabled ? "msg.etl.enabled" : "msg.etl.disabled");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return EtlNavigation.back(request, "/etl");
    }

    private void addFormOptions(Model model, EtlTask task) {
        EtlTask stored = task == null || task.getId() == null
                ? null : etlTaskService.findById(task.getId()).orElse(null);
        if (stored != null) {
            // The form posts only the id: membership, last-run summary and counters are not
            // fields. Restore them so a re-render after a rejected save or a precheck keeps
            // the stored values instead of showing a member as standalone or losing last-run.
            restoreServerOwned(task, stored);
            model.addAttribute("running", etlTaskService.isRunning(task.getId()));
        } else if (task != null) {
            clearServerOwned(task);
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
        boolean kafkaTarget = task != null
                && task.getTargetKindOrDefault() == EtlTargetKind.KAFKA;
        List<com.qqmu.jync.model.KafkaTarget> kafkaOptions = EtlConnectionOptions.kafkaTargets(
                kafkaTargets == null ? List.of() : kafkaTargets.findAll(),
                kafkaTarget ? task.getTargetDbId() : null, scope);
        model.addAttribute("kafkaTargets", kafkaOptions);
        Map<Long, String> kafkaNames = new HashMap<>();
        for (com.qqmu.jync.model.KafkaTarget target : kafkaOptions) {
            kafkaNames.put(target.getId(), target.getName());
        }
        model.addAttribute("kafkaTargetNames", kafkaNames);
        model.addAttribute("writeModes", EtlWriteMode.values());
        DatabaseType targetType = null;
        if (!kafkaTarget && task != null && task.getTargetDbId() != null) {
            for (DatabaseConfig db : connections) {
                if (task.getTargetDbId().equals(db.getId())) {
                    targetType = db.effectiveType();
                    break;
                }
            }
        }
        boolean targetTdengine = targetType == DatabaseType.TDENGINE;
        boolean targetIotdb = targetType == DatabaseType.IOTDB;
        model.addAttribute("targetKafka", kafkaTarget);
        model.addAttribute("targetTypeName", kafkaTarget ? "KAFKA"
                : targetTdengine ? "TDENGINE" : targetIotdb ? "IOTDB" : "JDBC");
        model.addAttribute("targetNoticeKey", kafkaTarget ? "etl.form.notice.kafka"
                : targetTdengine ? "etl.form.notice.tdengine"
                : targetIotdb ? "etl.form.notice.iotdb" : "etl.form.notice");
        model.addAttribute("targetTableHintKey", kafkaTarget ? "etl.targetTable.kafka.hint"
                : targetTdengine ? "etl.targetTable.hint.tdengine"
                : targetIotdb ? "etl.targetTable.hint.iotdb" : "etl.targetTable.hint");
        model.addAttribute("writeModeHintKey", kafkaTarget ? "etl.writeMode.hint.kafka"
                : targetTdengine ? "etl.writeMode.hint.tdengine"
                : targetIotdb ? "etl.writeMode.hint.iotdb" : "etl.writeMode.hint");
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
        // Kafka events always need a key, even in append mode, and Kafka rejects a resume key
        // or range condition (there is no target table and no persisted consumer position).
        // Same rule the runner and the save use, so a mode cannot show a field it never reads.
        model.addAttribute("resumeApplicable",
                !kafkaTarget && mode != null && mode.supportsResume());
        model.addAttribute("upsertApplicable", mode == EtlWriteMode.UPSERT
                || (kafkaTarget && mode == EtlWriteMode.APPEND));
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

    /**
     * Connection/Kafka display names, cached for a few seconds. The ETL list polls every
     * 2.5-8s and used to re-read every database connection (including encrypted credentials)
     * and every Kafka target on each tick, although names change only when an operator edits
     * them.
     */
    private record DisplayNames(Map<Long, String> connections, Map<Long, String> kafka,
                                long at) {
    }

    private static final long DISPLAY_NAMES_TTL_MS = 10_000L;
    private volatile DisplayNames displayNames;

    private DisplayNames displayNames() {
        long now = System.currentTimeMillis();
        DisplayNames cached = displayNames;
        if (cached != null && now - cached.at() < DISPLAY_NAMES_TTL_MS) {
            return cached;
        }
        Map<Long, String> connections = new HashMap<>();
        for (DatabaseConfig config : etlTaskService.connections()) {
            connections.put(config.getId(), config.getName());
        }
        Map<Long, String> kafka = new HashMap<>();
        if (kafkaTargets != null) {
            for (com.qqmu.jync.model.KafkaTarget target : kafkaTargets.findAll()) {
                kafka.put(target.getId(), target.getName());
            }
        }
        DisplayNames fresh = new DisplayNames(connections, kafka, now);
        displayNames = fresh;
        return fresh;
    }

    private Map<Long, String> connectionNames() {
        return displayNames().connections();
    }

    /** Kafka ids live in their own space; merging them into connectionNames would collide. */
    private Map<Long, String> kafkaTargetNames() {
        return displayNames().kafka();
    }
}
