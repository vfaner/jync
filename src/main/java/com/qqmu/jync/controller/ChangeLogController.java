package com.qqmu.jync.controller;

import java.util.List;
import java.util.Locale;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.context.NoSuchMessageException;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;

import com.qqmu.jync.dto.Pager;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.MigrationRunStatus;
import com.qqmu.jync.repository.MigrationTaskRepository;
import com.qqmu.jync.repository.MigrationRunRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.model.MigrationRun;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.ChangeLogService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.migration.MigrationRunStore;
import com.qqmu.jync.util.LogPurgeDates;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.cdc.CdcDdlTaskService;

import lombok.extern.slf4j.Slf4j;

/** Paged, filterable view of the change log. */
@Controller
@Slf4j
public class ChangeLogController {

    private final ChangeLogService changeLogService;
    private final ProjectService projectService;

    /**
     * The DDL tasks a skipped statement opens live in their own service. The field is
     * optional so the WebMvcTest slices that only exercise the log view still wire the
     * controller; in the running application it is always present.
     */
    @Autowired(required = false)
    private CdcDdlTaskService ddlTaskService;

    /** Optional so @WebMvcTest slices that omit the message source still wire the controller. */
    @Autowired(required = false)
    private MessageSource messageSource;

    /** Optional ETL/migration histories: sync-only WebMvcTest slices do not need them. */
    @Autowired(required = false)
    private EtlRunRepository etlRunRepository;
    @Autowired(required = false)
    private EtlBatchRunRepository etlBatchRunRepository;
    @Autowired(required = false)
    private EtlTaskRepository etlTaskRepository;
    @Autowired(required = false)
    private EtlBatchRepository etlBatchRepository;
    @Autowired(required = false)
    private MigrationRunRepository migrationRunRepository;
    @Autowired(required = false)
    private MigrationTaskRepository migrationTaskRepository;
    /** Per-index evidence lives beside the run rows; the purge removes both atomically. */
    @Autowired(required = false)
    private MigrationRunStore migrationRunStore;
    /** Optional for the sync-only slices; the running application always provides it. */
    @Autowired(required = false)
    private AdminAuditService auditService;

    public ChangeLogController(ChangeLogService changeLogService,
                               ProjectService projectService) {
        this.changeLogService = changeLogService;
        this.projectService = projectService;
    }

    @GetMapping("/change-logs")
    public String list(@RequestParam(required = false) Long projectId,
                       @RequestParam(required = false, defaultValue = "false") Boolean failedOnly,
                       @RequestParam(defaultValue = "SYNC") String type,
                       @RequestParam(defaultValue = "TASKS") String etlView,
                       @RequestParam(required = false) Long etlTaskId,
                       @RequestParam(required = false) Long etlBatchId,
                       @RequestParam(required = false) Boolean etlSuccess,
                       @RequestParam(required = false) String migrationStatus,
                       @RequestParam(defaultValue = "1") Integer page,
                       @RequestParam(required = false) Integer size,
                       @RequestParam(required = false) Integer spanL,
                       @RequestParam(required = false) Integer spanR,
                       Model model) {
        String logType = type == null ? "SYNC" : type.trim().toUpperCase(Locale.ROOT);
        if ("ETL".equals(logType)) {
            return listEtl(etlView, etlTaskId, etlBatchId, etlSuccess, page, size, spanL, spanR, model);
        }
        if ("MIGRATION".equals(logType)) {
            return listMigration(migrationStatus, page, size, spanL, spanR, model);
        }
        model.addAttribute("logType", "SYNC");
        boolean errorsOnly = Boolean.TRUE.equals(failedOnly);
        // Count first: the pager clamps the requested page to the real page count, and the
        // clamped value is what the row query must use.
        Pager pager = Pager.of(page, size,
                changeLogService.count(projectId, errorsOnly), spanL, spanR);
        Pageable pageable = PageRequest.of(pager.getPage() - 1, pager.getSize());
        Page<ChangeLog> logs = changeLogService.page(projectId, errorsOnly, pageable);

        model.addAttribute("logs", logs);
        model.addAttribute("pager", pager);
        List<Project> projects = projectService.findAll();
        model.addAttribute("projects", projects);
        // The skipped-DDL button posts to a handler that requires editing the log's project.
        // Rendering it for a foreign project would hand the operator a button whose answer is
        // a 302 the page's fetch cannot parse; an administrator passes that check everywhere.
        AccessGuard actor = AccessGuard.current();
        model.addAttribute("editableProjectIds", projects.stream()
                .filter(project -> actor.canEdit(project.getOwnerUsername()))
                .map(Project::getId)
                .collect(Collectors.toSet()));
        model.addAttribute("selectedProjectId", projectId);
        // A binlog DDL qualifies the table with the source database; the target's own name
        // is what the statement has to run against.
        model.addAttribute("targetDatabaseName", ddlTaskService == null
                ? null : ddlTaskService.targetDatabaseName(projectId));
        model.addAttribute("failedOnly", errorsOnly);
        // The purge picker may not offer today: today's rows always survive a date purge.
        model.addAttribute("purgeMaxDate",
                com.qqmu.jync.util.LogPurgeDates.maxSelectable().toString());
        return "change-logs";
    }

    private String listEtl(String view, Long etlTaskId, Long etlBatchId, Boolean success,
                           Integer page, Integer size, Integer spanL, Integer spanR,
                           Model model) {
        String etlView = "BATCHES".equalsIgnoreCase(view) ? "BATCHES" : "TASKS";
        boolean tasksView = "TASKS".equals(etlView);
        // Only the visible sub-tab's history and labels are read: the hidden block is not
        // rendered, so querying it would cost a second count+page on every visit.
        long total;
        Pager pager;
        Page<EtlRun> taskRuns;
        Page<EtlBatchRun> batchRuns;
        if (tasksView) {
            total = etlRunRepository == null ? 0L : etlRunRepository.countSearch(etlTaskId, success);
            pager = Pager.of(page, size, total, spanL, spanR);
            PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize());
            taskRuns = etlRunRepository == null
                    ? Page.empty(request)
                    : new PageImpl<>(etlRunRepository.search(etlTaskId, success, request),
                            request, total);
            batchRuns = Page.empty(PageRequest.of(0, pager.getSize()));
            model.addAttribute("pager", pager);
        } else {
            total = etlBatchRunRepository == null
                    ? 0L : etlBatchRunRepository.countSearch(etlBatchId, success);
            pager = Pager.of(page, size, total, spanL, spanR);
            PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize());
            batchRuns = etlBatchRunRepository == null
                    ? Page.empty(request)
                    : new PageImpl<>(etlBatchRunRepository.search(etlBatchId, success, request),
                            request, total);
            taskRuns = Page.empty(PageRequest.of(0, pager.getSize()));
            model.addAttribute("pager", pager);
        }
        Map<Long, String> taskNames = new HashMap<>();
        Map<Long, String> batchNames = new HashMap<>();
        List<EtlTaskRepository.NameOption> etlTasks =
                !tasksView || etlTaskRepository == null ? List.of() : etlTaskRepository.findNameOptions();
        List<EtlBatchRepository.NameOption> etlBatches =
                tasksView || etlBatchRepository == null ? List.of() : etlBatchRepository.findNameOptions();
        for (EtlTaskRepository.NameOption task : etlTasks) {
            taskNames.put(task.getId(), task.getName());
        }
        for (EtlBatchRepository.NameOption batch : etlBatches) {
            batchNames.put(batch.getId(), batch.getName());
        }
        model.addAttribute("logType", "ETL");
        model.addAttribute("etlView", etlView);
        model.addAttribute("taskRuns", taskRuns);
        model.addAttribute("batchRuns", batchRuns);
        model.addAttribute("taskNames", taskNames);
        model.addAttribute("batchNames", batchNames);
        model.addAttribute("etlTasks", etlTasks);
        model.addAttribute("etlBatches", etlBatches);
        model.addAttribute("etlTaskId", etlTaskId);
        model.addAttribute("etlBatchId", etlBatchId);
        model.addAttribute("etlSuccess", success);
        model.addAttribute("purgeMaxDate", LogPurgeDates.maxSelectable().toString());
        return "change-logs-task";
    }

    private String listMigration(String status, Integer page, Integer size, Integer spanL,
                                 Integer spanR, Model model) {
        MigrationRunStatus parsed = null;
        if (status != null && !status.isBlank()) {
            try {
                parsed = MigrationRunStatus.valueOf(status.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException ignored) {
                parsed = null;
            }
        }
        long total;
        if (migrationRunRepository == null) {
            total = 0L;
        } else if (parsed == null) {
            total = migrationRunRepository.count();
        } else {
            total = migrationRunRepository.countByStatus(parsed);
        }
        Pager pager = Pager.of(page, size, total, spanL, spanR);
        PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize());
        Page<MigrationRun> runs = migrationRunRepository == null
                ? Page.empty(request)
                : parsed == null
                ? migrationRunRepository.findAllByOrderByStartedAtDesc(request)
                : migrationRunRepository.findByStatusOrderByStartedAtDesc(parsed, request);
        Map<Long, String> names = new HashMap<>();
        Map<Long, com.qqmu.jync.model.MigrationType> types = new HashMap<>();
        if (migrationTaskRepository != null) {
            for (MigrationTaskRepository.NameOption task : migrationTaskRepository.findNameOptions()) {
                names.put(task.getId(), task.getName());
                types.put(task.getId(), task.getType());
            }
        }
        model.addAttribute("logType", "MIGRATION");
        model.addAttribute("pager", pager);
        model.addAttribute("migrationRuns", runs);
        model.addAttribute("migrationNames", names);
        model.addAttribute("migrationTypes", types);
        model.addAttribute("migrationStatus", status);
        model.addAttribute("purgeMaxDate", LogPurgeDates.maxSelectable().toString());
        return "change-logs-task";
    }

    /**
     * Date-based purge of change-log entries, scoped like the page: a project filter narrows
     * to that project, the errors-only filter narrows to failed entries. The selected day is
     * included; today always survives and open DDL tasks are never removed. Answers JSON so
     * the modal can toast the localized count without a page round-trip.
     */
    @PostMapping("/change-logs/purge")
    @ResponseBody
    public Map<String, Object> purge(@RequestParam("date") String date,
                                     @RequestParam(required = false) Long projectId,
                                     @RequestParam(required = false, defaultValue = "false")
                                     Boolean failedOnly,
                                     @RequestParam(required = false, defaultValue = "SYNC")
                                     String type,
                                     @RequestParam(required = false) String etlView,
                                     @RequestParam(required = false) Long etlTaskId,
                                     @RequestParam(required = false) Long etlBatchId,
                                     @RequestParam(required = false) Boolean etlSuccess,
                                     @RequestParam(required = false) String migrationStatus) {
        java.time.LocalDate day;
        try {
            day = java.time.LocalDate.parse(date);
        } catch (java.time.format.DateTimeParseException e) {
            return Map.of("success", false, "message", text("log.purge.date.invalid"));
        }
        String logType = type == null ? "SYNC" : type.trim().toUpperCase(Locale.ROOT);
        try {
            if ("ETL".equals(logType)) {
                java.time.Instant cutoff = LogPurgeDates.cutoffFor(day);
                boolean batches = "BATCHES".equalsIgnoreCase(etlView);
                int removed;
                if (batches) {
                    if (etlBatchRunRepository == null) {
                        throw new IllegalStateException("error.unexpected");
                    }
                    removed = etlBatchRunRepository.purgeBefore(cutoff, etlBatchId, etlSuccess);
                } else {
                    if (etlRunRepository == null) {
                        throw new IllegalStateException("error.unexpected");
                    }
                    removed = etlRunRepository.purgeBefore(cutoff, etlTaskId, etlSuccess);
                }
                recordPurge(removed, day, batches ? "@scope:etl-batches" : "@scope:etl-tasks");
                return Map.of("success", true, "message", text("log.purge.success", removed));
            }
            if ("MIGRATION".equals(logType)) {
                java.time.Instant cutoff = LogPurgeDates.cutoffFor(day);
                if (migrationRunStore == null) {
                    throw new IllegalStateException("error.unexpected");
                }
                int removed = migrationRunStore.purgeBefore(cutoff, parseMigrationStatus(migrationStatus));
                recordPurge(removed, day, "@scope:migration");
                return Map.of("success", true, "message", text("log.purge.success", removed));
            }
            int removed = changeLogService.purgeBefore(day, projectId,
                    Boolean.TRUE.equals(failedOnly));
            return Map.of("success", true, "message", text("log.purge.success", removed));
        } catch (IllegalArgumentException e) {
            return Map.of("success", false, "message", text(e.getMessage()));
        } catch (RuntimeException e) {
            log.warn("Change-log purge failed: {}", e.toString());
            return Map.of("success", false, "message", text("error.unexpected"));
        }
    }

    /** Reuses the change-log purge audit action; the scope labels which tab was cleared. */
    private void recordPurge(int removed, java.time.LocalDate day, String scope) {
        if (auditService == null) {
            return;
        }
        try {
            auditService.record(AuditAction.CHANGELOG_PURGE, AuditDetail.of(
                    "audit.detail.changelogPurge", String.valueOf(removed), day.toString(),
                    "@failedOnly:false", scope));
        } catch (RuntimeException e) {
            // The rows are already gone; an audit write must not turn that into a failure.
            log.warn("Could not audit the purge of {} rows: {}", removed, e.toString());
        }
    }

    private static MigrationRunStatus parseMigrationStatus(String status) {
        if (status == null || status.isBlank()) {
            return null;
        }
        try {
            return MigrationRunStatus.valueOf(status.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * Executes an operator-reviewed DDL for a skipped CDC change on the target database.
     * The filter chain admits a writer here; the service then checks the log's project
     * owner. The target connection is resolved from the log's own project, never from
     * request parameters.
     */
    @PostMapping("/change-logs/{id}/execute")
    @ResponseBody
    public Map<String, Object> executeDdl(@PathVariable Long id,
                                          @RequestParam("sql") String sql) {
        try {
            if (ddlTaskService == null) {
                throw new IllegalStateException("error.ddl.notFound");
            }
            CdcDdlTaskService.DdlTaskOutcome outcome = ddlTaskService.executeDdl(id, sql, AccessGuard.current());
            if (outcome == null) {
                throw new IllegalStateException("error.ddl.notFound");
            }
            return Map.of("success", true, "message", text("msg.ddl.executed"),
                    "needsReplay", outcome.needsReplay(),
                    "affectedTables", outcome.affectedTables() == null
                            ? "" : outcome.affectedTables());
        } catch (IllegalArgumentException | IllegalStateException e) {
            return Map.of("success", false, "message", text(e.getMessage()));
        } catch (org.springframework.security.access.AccessDeniedException e) {
            // The AJAX caller cannot read an HTML redirect: return a JSON refusal instead.
            return Map.of("success", false, "message", text("error.forbidden"));
        } catch (RuntimeException e) {
            log.warn("DDL task action failed unexpectedly: {}", e.toString());
            return Map.of("success", false, "message", text("error.unexpected"));
        }
    }

    /**
     * Replays the rows that were not replicated while the target was missing a column.
     * The affected tables are re-read from the source and upserted over the target; the
     * target is never truncated.
     */
    @PostMapping("/change-logs/{id}/retry")
    @ResponseBody
    public Map<String, Object> retryDdl(@PathVariable Long id) {
        try {
            if (ddlTaskService == null) {
                throw new IllegalStateException("error.ddl.notFound");
            }
            ddlTaskService.replayDdl(id, AccessGuard.current());
            return Map.of("success", true, "message", text("msg.ddl.replayed"));
        } catch (IllegalArgumentException | IllegalStateException e) {
            return Map.of("success", false, "message", text(e.getMessage()));
        } catch (org.springframework.security.access.AccessDeniedException e) {
            // The AJAX caller cannot read an HTML redirect: return a JSON refusal instead.
            return Map.of("success", false, "message", text("error.forbidden"));
        } catch (RuntimeException e) {
            log.warn("DDL task action failed unexpectedly: {}", e.toString());
            return Map.of("success", false, "message", text("error.unexpected"));
        }
    }

    /**
     * Closes a skipped-DDL task without running anything: the table may already have been
     * aligned by hand, or the affected rows may not matter. Otherwise the task stays open
     * forever and keeps the column projection on.
     */
    @PostMapping("/change-logs/{id}/dismiss")
    @ResponseBody
    public Map<String, Object> dismissDdl(@PathVariable Long id) {
        try {
            if (ddlTaskService == null) {
                throw new IllegalStateException("error.ddl.notFound");
            }
            ddlTaskService.dismissDdl(id, AccessGuard.current());
            return Map.of("success", true, "message", text("msg.ddl.dismissed"));
        } catch (IllegalArgumentException | IllegalStateException e) {
            return Map.of("success", false, "message", text(e.getMessage()));
        } catch (org.springframework.security.access.AccessDeniedException e) {
            // The AJAX caller cannot read an HTML redirect: return a JSON refusal instead.
            return Map.of("success", false, "message", text("error.forbidden"));
        } catch (RuntimeException e) {
            log.warn("DDL task action failed unexpectedly: {}", e.toString());
            return Map.of("success", false, "message", text("error.unexpected"));
        }
    }

    /** Localised sentence with {0}-style arguments, for counts in the AJAX toast. */
    private String text(String key, Object... args) {
        if (messageSource == null) {
            return key;
        }
        try {
            return messageSource.getMessage(key, args, LocaleContextHolder.getLocale());
        } catch (NoSuchMessageException ignored) {
            return key;
        }
    }

    /** Resolves "key" / "key:detail" into a localised sentence for the AJAX toast. */
    private String text(String key) {
        if (key == null) {
            return "";
        }
        int colon = key.indexOf(':');
        String head = colon >= 0 ? key.substring(0, colon) : key;
        String suffix = colon >= 0 ? key.substring(colon + 1) : "";
        String translated = head;
        if (messageSource != null) {
            try {
                translated = messageSource.getMessage(head, null,
                        LocaleContextHolder.getLocale());
            } catch (NoSuchMessageException ignored) {
                // Keep the key as a readable fallback when a slice has no bundles.
            }
        }
        return suffix.isEmpty() ? translated : translated + ": " + suffix;
    }
}
