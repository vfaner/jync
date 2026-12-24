package com.qqmu.jync.controller;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import jakarta.servlet.http.HttpServletRequest;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlPathStats;
import com.qqmu.jync.service.etl.EtlBatchTableException;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlScheduler;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.service.etl.EtlTrendChart;

/**
 * Server-rendered ETL batch (task group) management.
 *
 * <p>The batch form is one page for creating a group and for editing its settings afterwards. A
 * batch owns its source/target pair once created, so the edit form renders the pair as read-only
 * hidden values. The list's batch name links to the read-only detail; forms are writer-only
 * through {@code WRITER_ONLY_GET}, and every POST follows the blanket writer rule.
 */
@Controller
@RequestMapping("/etl/batches")
public class EtlBatchController {

    private final EtlBatchService etlBatchService;
    private final EtlTaskService etlTaskService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlScheduler etlScheduler;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlProgressStore progressStore;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargets;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.config.SyncProperties properties;

    public EtlBatchController(EtlBatchService etlBatchService, EtlTaskService etlTaskService) {
        this.etlBatchService = etlBatchService;
        this.etlTaskService = etlTaskService;
    }

    @GetMapping("/new")
    public String createForm(Model model,
                             @RequestParam(required = false) String returnTo) {
        EtlBatch batch = new EtlBatch();
        model.addAttribute("batch", batch);
        model.addAttribute("returnTo", returnTo);
        model.addAttribute("backTo", EtlNavigation.safeReturnTo(returnTo, "/etl"));
        model.addAttribute("selectedTables", List.of());
        model.addAttribute("existingTables", List.of());
        model.addAttribute("writeMode", EtlWriteMode.OVERWRITE.name());
        model.addAttribute("upsertKeys", "");
        addFormOptions(model, batch);
        return "etl-batch-form";
    }

    @PostMapping("/create")
    public String create(@ModelAttribute("batch") EtlBatch batch,
                         @RequestParam(name = "tables", required = false) List<String> tables,
                         @RequestParam(required = false) EtlWriteMode writeMode,
                         @RequestParam(required = false) String upsertKeys,
                         @RequestParam(required = false) String returnTo,
                         Model model, RedirectAttributes flash) {
        List<String> chosen = tables == null ? List.of() : tables;
        try {
            etlBatchService.createWithTables(batch, chosen, writeMode, upsertKeys,
                    AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.batch.created");
            // A new batch always lands on the batch tab; only a batch-tab return path adds
            // its filters/expanded member state. Returning to the task tab would hide it.
            String backTo = returnsToBatches(returnTo) ? returnTo : null;
            return EtlNavigation.returnTo(backTo, "/etl?view=BATCHES");
        } catch (EtlBatchTableException e) {
            // The names that were refused travel back to the form so the operator can see
            // which tick boxes to drop instead of guessing from a generic message.
            model.addAttribute("error", e.getMessage());
            model.addAttribute("errorDetail", String.join(", ", e.names()));
            model.addAttribute("returnTo", returnTo);
            model.addAttribute("backTo", EtlNavigation.safeReturnTo(returnTo, "/etl"));
            return redisplayCreateForm(batch, chosen, writeMode, upsertKeys, model);
        } catch (IllegalArgumentException | IllegalStateException e) {
            model.addAttribute("error", e.getMessage());
            model.addAttribute("returnTo", returnTo);
            model.addAttribute("backTo", EtlNavigation.safeReturnTo(returnTo, "/etl"));
            return redisplayCreateForm(batch, chosen, writeMode, upsertKeys, model);
        }
    }

    /** True only when returnTo's actual view query parameter is BATCHES (not a q value). */
    private static boolean returnsToBatches(String returnTo) {
        if (returnTo == null || returnTo.isBlank()) {
            return false;
        }
        try {
            String query = URI.create(returnTo.trim()).getRawQuery();
            if (query == null) {
                return false;
            }
            for (String pair : query.split("&")) {
                int eq = pair.indexOf('=');
                String key = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq),
                        StandardCharsets.UTF_8);
                if (!"view".equals(key)) {
                    continue;
                }
                String value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1),
                        StandardCharsets.UTF_8);
                return "BATCHES".equalsIgnoreCase(value);
            }
        } catch (IllegalArgumentException ignored) {
            // Invalid URI: fall through to the default batch tab.
        }
        return false;
    }

    private String redisplayCreateForm(EtlBatch batch, List<String> chosen,
                                       EtlWriteMode writeMode, String upsertKeys, Model model) {
        model.addAttribute("selectedTables", chosen);
        model.addAttribute("existingTables", List.of());
        model.addAttribute("writeMode",
                writeMode == null ? EtlWriteMode.OVERWRITE.name() : writeMode.name());
        model.addAttribute("upsertKeys", upsertKeys == null ? "" : upsertKeys);
        addFormOptions(model, batch);
        return "etl-batch-form";
    }

    /**
     * Read-only batch detail: the list's batch name links here. Members and the latest batch
     * outcome are readable by viewers; edit/run actions are gated in the template.
     */
    @GetMapping("/{id:\\d+}")
    public String detail(@PathVariable Long id,
                         @RequestParam(defaultValue = "20") String range,
                         @RequestParam(required = false) String fragment,
                         Model model, RedirectAttributes flash) {
        EtlBatch batch = etlBatchService.findById(id).orElse(null);
        if (batch == null) {
            flash.addFlashAttribute("error", "error.etl.batch.not.found");
            return "redirect:/etl";
        }
        List<com.qqmu.jync.repository.EtlBatchMemberRow> members =
                etlBatchService.memberRows(id);
        Map<Long, Boolean> memberRunning = new HashMap<>();
        Map<Long, String> memberNames = new HashMap<>();
        for (com.qqmu.jync.repository.EtlBatchMemberRow member : members) {
            memberRunning.put(member.getId(), etlTaskService.isRunning(member.getId()));
            memberNames.put(member.getId(), member.getName());
        }
        Map<Long, EtlProgress> memberProgressRows = new java.util.LinkedHashMap<>();
        if (progressStore != null) {
            for (EtlProgress memberProgress : progressStore.activeSince(
                    java.time.Instant.now().minus(EtlProgressStore.STALE_AFTER))) {
                // Only rows that belong to this batch: a running task from another batch
                // must not make this page look busy (the map feeds anyMemberRunning).
                if (memberProgress.getTaskId() != null
                        && id.equals(memberProgress.getBatchId())) {
                    memberRunning.put(memberProgress.getTaskId(), true);
                    memberProgressRows.put(memberProgress.getTaskId(), memberProgress);
                }
            }
        }
        boolean anyMemberRunning = memberRunning.containsValue(Boolean.TRUE);
        model.addAttribute("batch", batch);
        model.addAttribute("members", members);
        model.addAttribute("memberRunning", memberRunning);
        model.addAttribute("memberNames", memberNames);
        model.addAttribute("memberProgressRows", memberProgressRows);
        Map<Long, EtlPathStats.Decision> etlPaths = new HashMap<>();
        for (com.qqmu.jync.repository.EtlBatchMemberRow member : members) {
            EtlPathStats.Decision decision = EtlPathStats.snapshot(member.getId());
            if (decision != null) {
                etlPaths.put(member.getId(), decision);
            }
        }
        model.addAttribute("etlPaths", etlPaths);
        model.addAttribute("etlBatchParallel",
                com.qqmu.jync.service.etl.EtlBatchParallelStats.snapshot(id));
        EtlProgress progress = etlBatchService.progress(id).orElse(null);
        model.addAttribute("running", etlBatchService.isRunning(id) || progress != null
                || anyMemberRunning);
        List<EtlBatchRun> runs = etlBatchService.recentRuns(id, EtlTrendChart.since(range));
        model.addAttribute("progress", progress);
        model.addAttribute("nextRun", etlScheduler == null ? null : etlScheduler.nextBatchRun(id));
        model.addAttribute("totalRows", etlBatchService.totalRowsWritten(id));
        model.addAttribute("summary", etlBatchService.summarySince(id,
                java.time.Instant.now().minus(24, java.time.temporal.ChronoUnit.HOURS)));
        model.addAttribute("runs", runs);
        model.addAttribute("range", range);
        addLastRun(model, runs);
        addTrend(model, runs);
        model.addAttribute("connectionNames", connectionNames());
        model.addAttribute("kafkaTargetNames", kafkaTargetNames());
        int globalParallelism = Math.min(8, Math.max(1,
                properties == null ? 1 : properties.getEtl().getBatchParallelism()));
        model.addAttribute("globalBatchParallelism", globalParallelism);
        model.addAttribute("effectiveBatchParallelism", Math.min(8, Math.max(1,
                batch.getParallelism() != null ? batch.getParallelism() : globalParallelism)));
        return "etl-live".equals(fragment) ? "etl-batch-detail :: #etl-live" : "etl-batch-detail";
    }

    /**
     * One batch execution's member breakdown. The history row links here; the aggregate row
     * alone cannot tell which table failed or was skipped.
     */
    @GetMapping("/{id:\\d+}/runs/{runId}")
    public String runDetail(@PathVariable Long id, @PathVariable String runId,
                            Model model, RedirectAttributes flash) {
        EtlBatch batch = etlBatchService.findById(id).orElse(null);
        if (batch == null) {
            flash.addFlashAttribute("error", "error.etl.batch.not.found");
            return "redirect:/etl";
        }
        EtlBatchRun run = etlBatchService.batchRun(runId).orElse(null);
        if (run == null || !id.equals(run.getBatchId())) {
            flash.addFlashAttribute("error", "error.etl.batch.run.notFound");
            return "redirect:/etl/batches/" + id;
        }
        List<EtlRun> memberRuns = etlTaskService.runsForBatchRun(runId);
        // 去重顺序稳定；原来的 List.contains 在成员多的批次里是 O(n²)。
        java.util.Set<Long> taskIdSet = new java.util.LinkedHashSet<>();
        for (EtlRun memberRun : memberRuns) {
            if (memberRun.getEtlTaskId() != null) {
                taskIdSet.add(memberRun.getEtlTaskId());
            }
        }
        List<Long> taskIds = new ArrayList<>(taskIdSet);
        Map<Long, String> taskNames = new HashMap<>();
        for (EtlTaskRepository.NameOption option : etlTaskService.namesByIds(taskIds)) {
            taskNames.put(option.getId(), option.getName());
        }
        int retryable = etlBatchService.retryableMemberCount(id, run, memberRuns);
        model.addAttribute("batch", batch);
        model.addAttribute("run", run);
        model.addAttribute("runs", memberRuns);
        model.addAttribute("taskNames", taskNames);
        model.addAttribute("retryableCount", retryable);
        // Cross-node progress rows are visible from any node; keep retry hidden while a
        // batch run is active on another instance too.
        model.addAttribute("running", etlBatchService.isRunning(id)
                || etlBatchService.progress(id).isPresent());
        model.addAttribute("retryOfRun",
                run.getRetryOfRunId() == null ? null
                        : etlBatchService.batchRun(run.getRetryOfRunId()).orElse(null));
        return "etl-batch-run-detail";
    }

    @GetMapping("/{id}/edit")
    public String editForm(@PathVariable Long id, Model model, RedirectAttributes flash,
                           @RequestParam(required = false) String returnTo) {
        EtlBatch batch = etlBatchService.findById(id).orElse(null);
        if (batch == null) {
            flash.addFlashAttribute("error", "error.etl.batch.not.found");
            return "redirect:/etl";
        }
        AccessGuard.current().requireEditable(batch.getOwnerUsername());
        return renderEditForm(batch, model, returnTo);
    }

    private String renderEditForm(EtlBatch batch, Model model, String returnTo) {
        Long id = batch.getId();
        List<com.qqmu.jync.repository.EtlBatchMemberRow> members =
                etlBatchService.memberRows(id);
        Map<Long, Boolean> memberRunning = runningMembers(id, members);
        model.addAttribute("batch", batch);
        model.addAttribute("members", members);
        model.addAttribute("memberRunning", memberRunning);
        model.addAttribute("running", etlBatchService.isRunning(id)
                || memberRunning.containsValue(Boolean.TRUE));
        // The picker on the edit page offers the source's remaining tables; every target
        // table already in the batch is refused (two overwrite members on one table).
        model.addAttribute("existingTables", members.stream()
                .map(com.qqmu.jync.repository.EtlBatchMemberRow::targetTable)
                .filter(table -> table != null && !table.isBlank())
                .toList());
        model.addAttribute("selectedTables", List.of());
        model.addAttribute("returnTo", returnTo);
        model.addAttribute("backTo", EtlNavigation.safeReturnTo(returnTo, "/etl"));
        List<EtlTaskRepository.CopyOption> copyOptions =
                etlBatchService.copyableTasks(id, AccessGuard.current());
        model.addAttribute("copyableTasks", copyOptions == null ? List.of() : copyOptions);
        addFormOptions(model, batch);
        return "etl-batch-form";
    }

    /** Local running set merged with live progress rows owned by another cluster node. */
    private Map<Long, Boolean> runningMembers(Long batchId,
                                               List<com.qqmu.jync.repository.EtlBatchMemberRow> members) {
        Map<Long, Boolean> memberRunning = new HashMap<>();
        for (com.qqmu.jync.repository.EtlBatchMemberRow member : members) {
            memberRunning.put(member.getId(), etlTaskService.isRunning(member.getId()));
        }
        if (progressStore != null && batchId != null) {
            for (EtlProgress progress : progressStore.activeSince(
                    Instant.now().minus(EtlProgressStore.STALE_AFTER))) {
                if (batchId.equals(progress.getBatchId()) && progress.getTaskId() != null) {
                    memberRunning.put(progress.getTaskId(), true);
                }
            }
        }
        return memberRunning;
    }

    @PostMapping("/save")
    public String save(@ModelAttribute("batch") EtlBatch batch, Model model,
                       RedirectAttributes flash,
                       @RequestParam(required = false) String returnTo) {
        try {
            EtlBatch saved = etlBatchService.saveSettings(batch, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.batch.saved");
            return EtlNavigation.returnTo(returnTo,
                    "/etl/batches/" + saved.getId() + "/edit");
        } catch (IllegalArgumentException | IllegalStateException e) {
            if (batch.getId() == null) {
                flash.addFlashAttribute("error", e.getMessage());
                return "redirect:/etl";
            }
            EtlBatch stored = etlBatchService.findById(batch.getId()).orElse(null);
            if (stored == null) {
                flash.addFlashAttribute("error", "error.etl.batch.not.found");
                return "redirect:/etl";
            }
            AccessGuard.current().requireEditable(stored.getOwnerUsername());
            // Re-render with the submitted editable settings, but never trust hidden fields
            // for the locked connection pair, owner or server-owned last-run summary.
            batch.setSourceDbId(stored.getSourceDbId());
            batch.setTargetDbId(stored.getTargetDbId());
            batch.setTargetKind(stored.getTargetKindOrDefault());
            batch.setOwnerUsername(stored.getOwnerUsername());
            batch.setEnabled(stored.getEnabled());
            batch.setLastRunTime(stored.getLastRunTime());
            batch.setLastRunSuccess(stored.getLastRunSuccess());
            batch.setLastRunResult(stored.getLastRunResult());
            batch.setCreatedAt(stored.getCreatedAt());
            batch.setUpdatedAt(stored.getUpdatedAt());
            model.addAttribute("error", e.getMessage());
            return renderEditForm(batch, model, returnTo);
        }
    }

    @PostMapping("/{id}/add-tables")
    public String addTables(@PathVariable Long id,
                            @RequestParam(name = "tables", required = false) List<String> tables,
                            RedirectAttributes flash) {
        try {
            EtlBatchService.AddedTables added = etlBatchService.addTables(id,
                    tables == null ? List.of() : tables, AccessGuard.current());
            if (added.overwriteTables().isEmpty()) {
                flash.addFlashAttribute("message", "msg.etl.batch.tables.added");
            } else {
                // 无主键的表无法继承「主键更新」，按覆盖加入；提示按 key:附加上下文 约定
                // （见 layout.html）点名，成员列表里也能看到各自的模式。
                flash.addFlashAttribute("message", "msg.etl.batch.tables.addedOverwrite:"
                        + String.join(", ", added.overwriteTables()));
            }
        } catch (EtlBatchTableException e) {
            // Flash 的 key:附加上下文 约定（见 layout.html）把被拒绝的表名带回去。
            flash.addFlashAttribute("error",
                    e.getMessage() + ":" + String.join(", ", e.names()));
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/batches/" + id + "/edit";
    }

    @PostMapping("/{id}/members/custom")
    public String addCustomMember(@PathVariable Long id,
                                  @ModelAttribute("member") EtlTask member,
                                  RedirectAttributes flash) {
        try {
            EtlTask saved = etlBatchService.addCustomMember(id, member, AccessGuard.current());
            flash.addFlashAttribute("message", saved.isDraft()
                    ? "msg.etl.batch.member.draftSaved" : "msg.etl.batch.member.added");
            if (saved.getId() != null) {
                // Custom SQL lives on the member's own edit page; open it directly and
                // return to the batch edit page after saving or cancelling.
                return "redirect:/etl/" + saved.getId()
                        + "/edit?returnTo=/etl/batches/" + id + "/edit";
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/batches/" + id + "/edit";
    }

    @PostMapping("/{id}/members/copy")
    public String copyMember(@PathVariable Long id,
                             @RequestParam(required = false) Long taskId,
                             RedirectAttributes flash) {
        try {
            if (taskId == null) {
                throw new IllegalArgumentException("error.etl.not.found");
            }
            etlBatchService.copyTaskIntoBatch(id, taskId, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.batch.member.copied");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        } catch (org.springframework.security.access.AccessDeniedException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/batches/" + id + "/edit";
    }

    @PostMapping("/{id}/precheck")
    public String precheck(@PathVariable Long id, RedirectAttributes flash,
                           HttpServletRequest request) {
        try {
            List<EtlBatchService.MemberPrecheck> results =
                    etlBatchService.precheckMembers(id, AccessGuard.current());
            flash.addFlashAttribute("batchPrechecks", results);
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        } catch (org.springframework.security.access.AccessDeniedException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        // The flash result renders a server-opened modal on whichever batch page (edit or
        // detail) submitted the precheck, so the operator keeps their context.
        return EtlNavigation.back(request, "/etl/batches/" + id + "/edit");
    }

    @PostMapping("/{id}/members/{taskId}/remove")
    public String removeMember(@PathVariable Long id, @PathVariable Long taskId,
                               @RequestParam(required = false) String returnTo,
                               RedirectAttributes flash) {
        try {
            etlBatchService.removeMember(id, taskId, AccessGuard.current());
            flash.addFlashAttribute("message", etlBatchService.members(id).isEmpty()
                    ? "msg.etl.batch.member.emptied" : "msg.etl.batch.member.removed");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return EtlNavigation.returnTo(returnTo, "/etl/batches/" + id + "/edit");
    }

    /** Applies one write mode to every table task in the batch. */
    @PostMapping("/{id}/write-mode")
    public String writeMode(@PathVariable Long id,
                            @RequestParam(required = false) EtlWriteMode mode,
                            @RequestParam(required = false) String upsertKeys,
                            RedirectAttributes flash) {
        try {
            int changed = etlBatchService.setMembersWriteMode(id, mode, upsertKeys,
                    AccessGuard.current());
            flash.addFlashAttribute("message",
                    changed == 0 ? "msg.etl.batch.modeUnchanged" : "msg.etl.batch.modeChanged");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/batches/" + id + "/edit";
    }

    /**
     * Copies the batch and its tables into a new disabled batch, optionally against another
     * source/target connection. Ends on the copy's own edit page so the operator can review it.
     */
    @PostMapping("/{id}/clone")
    public String clone(@PathVariable Long id,
                        @RequestParam(required = false) String name,
                        @RequestParam(required = false) Long sourceDbId,
                        @RequestParam(required = false) Long targetDbId,
                        RedirectAttributes flash) {
        try {
            Long copyId = etlBatchService.clone(id, name, sourceDbId, targetDbId,
                    AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.batch.cloned");
            return "redirect:/etl/batches/" + copyId + "/edit";
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/etl/batches/" + id + "/edit";
        }
    }

    @PostMapping("/{id}/run")
    public String runNow(@PathVariable Long id, RedirectAttributes flash,
                         HttpServletRequest request) {
        try {
            // submit() has no actor of its own: the caller must qualify before it runs.
            etlBatchService.requireEditable(id, AccessGuard.current());
            if (etlBatchService.submit(id)) {
                flash.addFlashAttribute("message", "msg.etl.batch.started");
            } else {
                flash.addFlashAttribute("error", "error.etl.batch.running");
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
            etlBatchService.requireEditable(id, AccessGuard.current());
            if (etlBatchService.cancel(id)) {
                flash.addFlashAttribute("message", "msg.etl.cancelRequested");
            } else {
                // The run finished between rendering the page and this click. That is not a
                // failure the operator must act on, so it is a notice, not an error.
                flash.addFlashAttribute("message", "msg.etl.alreadyFinished");
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return EtlNavigation.back(request, "/etl/batches/" + id);
    }

    /** Retries only the failed/skipped/canceled members of one earlier batch run. */
    @PostMapping("/{id:\\d+}/runs/{runId}/retry")
    public String retryFailed(@PathVariable Long id, @PathVariable String runId,
                              RedirectAttributes flash, HttpServletRequest request) {
        try {
            etlBatchService.requireEditable(id, AccessGuard.current());
            if (etlBatchService.submitRetryFailed(id, runId)) {
                flash.addFlashAttribute("message", "msg.etl.batch.retry.started");
            } else {
                flash.addFlashAttribute("error", "error.etl.batch.running");
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/batches/" + id + "/runs/" + runId;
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

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash,
                         HttpServletRequest request) {
        try {
            etlBatchService.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.batch.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return EtlNavigation.back(request, "/etl");
    }

    private String changeEnabled(Long id, boolean enabled, RedirectAttributes flash,
                                 HttpServletRequest request) {
        try {
            etlBatchService.setEnabled(id, enabled, AccessGuard.current());
            flash.addFlashAttribute("message",
                    enabled ? "msg.etl.batch.enabled" : "msg.etl.batch.disabled");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return EtlNavigation.back(request, "/etl");
    }

    /** Last-run card data plus the bounded history table; skipped triggers are not "last run". */
    private static void addLastRun(Model model, List<EtlBatchRun> newestFirst) {
        EtlBatchRun last = null;
        for (EtlBatchRun run : newestFirst) {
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
                : newestFirst.get(newestFirst.size() - 1).getStartedAt());
        model.addAttribute("trendTo", newestFirst.isEmpty() ? null
                : newestFirst.get(0).getStartedAt());
    }

    private static void addTrend(Model model, List<EtlBatchRun> newestFirst) {
        List<EtlBatchRun> chronological = new ArrayList<>(newestFirst);
        Collections.reverse(chronological);
        List<Long> durations = new ArrayList<>(chronological.size());
        List<Long> summaryDurations = new ArrayList<>(chronological.size());
        List<Long> rowsPerSecond = new ArrayList<>(chronological.size());
        List<Long> failures = new ArrayList<>(chronological.size());
        List<Boolean> outcomes = new ArrayList<>(chronological.size());
        for (EtlBatchRun run : chronological) {
            durations.add(run.getDurationMs());
            rowsPerSecond.add(rowsPerSecond(run));
            boolean ignored = Boolean.TRUE.equals(run.getSkipped())
                    || Boolean.TRUE.equals(run.getCanceled());
            if (ignored) {
                // A skipped trigger or a cancel says nothing about the batch's health.
                failures.add(null);
                outcomes.add(null);
                summaryDurations.add(null);
            } else {
                int members = run.getMembers() == null ? 0 : run.getMembers();
                int failed = (run.getFailedCount() == null ? 0 : run.getFailedCount())
                        + (run.getSkippedCount() == null ? 0 : run.getSkippedCount());
                failures.add(members <= 0 ? null
                        : Math.round(Math.min(failed, members) * 100.0 / members));
                outcomes.add(Boolean.TRUE.equals(run.getSuccess()));
                summaryDurations.add(run.getDurationMs());
            }
        }
        model.addAttribute("trendDurationPoints", EtlTrendChart.points(durations));
        model.addAttribute("trendRowsPoints", EtlTrendChart.points(rowsPerSecond));
        model.addAttribute("trendDurationMax", EtlTrendChart.max(durations));
        model.addAttribute("trendRowsMax", EtlTrendChart.max(rowsPerSecond));
        model.addAttribute("trendDurationArea", EtlTrendChart.area(durations));
        model.addAttribute("trendRowsArea", EtlTrendChart.area(rowsPerSecond));
        model.addAttribute("trendFailurePoints", EtlTrendChart.points(failures, 100));
        model.addAttribute("trendFailureArea", EtlTrendChart.area(failures, 100));
        model.addAttribute("trendSummary",
                EtlTrendChart.summary(outcomes, summaryDurations));
    }

    private static Long rowsPerSecond(EtlBatchRun run) {
        if (run.getDurationMs() == null || run.getDurationMs() <= 0) {
            return null;
        }
        return Math.round(run.getRowsWritten() * 1000.0 / run.getDurationMs());
    }

    /**
     * The live fragment polls every few seconds; the connection and Kafka target name maps
     * change only when an operator edits a connection, so share one short-TTL snapshot
     * instead of loading every connection entity (including credentials) per poll.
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

    private Map<Long, String> kafkaTargetNames() {
        return displayNames().kafka();
    }

    private void addFormOptions(Model model, EtlBatch batch) {
        List<DatabaseConfig> connections = etlTaskService.connections();
        // A new batch belongs to its creator; an edit keeps the stored owner's scope.
        String scope = EtlConnectionOptions.optionScope(
                batch == null ? null : batch.getOwnerUsername(), AccessGuard.current());
        model.addAttribute("connections", EtlConnectionOptions.batchSources(connections,
                batch == null ? null : batch.getSourceDbId(), scope));
        model.addAttribute("targetConnections", EtlConnectionOptions.targets(connections,
                batch == null ? null : batch.getTargetDbId(), scope));
        boolean kafkaSelected = batch != null
                && batch.getTargetKindOrDefault() == com.qqmu.jync.model.EtlTargetKind.KAFKA;
        List<com.qqmu.jync.model.KafkaTarget> kafkaOptions = EtlConnectionOptions.kafkaTargets(
                kafkaTargets == null ? List.of() : kafkaTargets.findAll(),
                kafkaSelected ? batch.getTargetDbId() : null, scope);
        model.addAttribute("kafkaTargets", kafkaOptions);
        Map<Long, String> kafkaNames = new HashMap<>();
        for (com.qqmu.jync.model.KafkaTarget target : kafkaOptions) {
            kafkaNames.put(target.getId(), target.getName());
        }
        model.addAttribute("kafkaTargetNames", kafkaNames);
        // The edit form shows the locked pair by name; the selects are gone there.
        Map<Long, String> names = new HashMap<>();
        for (DatabaseConfig config : connections) {
            names.put(config.getId(), config.getName());
        }
        model.addAttribute("connectionNames", names);
        model.addAttribute("globalBatchParallelism",
                Math.min(8, Math.max(1, etlBatchService.globalBatchParallelism())));
        boolean batchIotdbTarget = batch != null
                && batch.getTargetKindOrDefault() == com.qqmu.jync.model.EtlTargetKind.JDBC
                && batch.getTargetDbId() != null
                && connections.stream().anyMatch(config -> batch.getTargetDbId().equals(config.getId())
                        && config.effectiveType() == com.qqmu.jync.model.DatabaseType.IOTDB);
        model.addAttribute("batchIotdbTarget", batchIotdbTarget);
        boolean batchTdengineTarget = batch != null
                && batch.getTargetKindOrDefault() == com.qqmu.jync.model.EtlTargetKind.JDBC
                && batch.getTargetDbId() != null
                && connections.stream().anyMatch(config -> batch.getTargetDbId().equals(config.getId())
                        && config.effectiveType() == com.qqmu.jync.model.DatabaseType.TDENGINE);
        model.addAttribute("batchTdengineTarget", batchTdengineTarget);
    }
}
