package com.qqmu.jync.controller;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import jakarta.persistence.criteria.Predicate;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.context.NoSuchMessageException;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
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
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;
import com.qqmu.jync.service.etl.EtlWorkflowService;
import com.qqmu.jync.model.MigrationRun;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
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
    private EtlWorkflowRepository etlWorkflowRepository;
    @Autowired(required = false)
    private EtlWorkflowRunRepository etlWorkflowRunRepository;
    /** Date purge of workflow runs also drops their node rows, in one transaction. */
    @Autowired(required = false)
    private EtlWorkflowService etlWorkflowService;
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
                       @RequestParam(required = false) String etlName,
                       @RequestParam(required = false) String etlWorkflowStatus,
                       @RequestParam(required = false) String etlTimeField,
                       @RequestParam(required = false) String etlFrom,
                       @RequestParam(required = false) String etlTo,
                       @RequestParam(required = false) String migrationStatus,
                       @RequestParam(defaultValue = "1") Integer page,
                       @RequestParam(required = false) Integer size,
                       @RequestParam(required = false) Integer spanL,
                       @RequestParam(required = false) Integer spanR,
                       @RequestParam(required = false) String fragment,
                       Model model) {
        String logType = type == null ? "SYNC" : type.trim().toUpperCase(Locale.ROOT);
        if ("ETL".equals(logType)) {
            return listEtl(etlView, etlTaskId, etlBatchId, etlSuccess, etlName,
                    etlWorkflowStatus, etlTimeField, etlFrom, etlTo,
                    page, size, spanL, spanR, model);
        }
        if ("MIGRATION".equals(logType)) {
            return listMigration(migrationStatus, page, size, spanL, spanR, model);
        }
        model.addAttribute("logType", "SYNC");
        boolean errorsOnly = Boolean.TRUE.equals(failedOnly);
        // Count first: the pager clamps the requested page to the real page count, and the
        // clamped value is what the row query must use. The total is handed to the page
        // query so Spring Data does not run its own second COUNT over the whole table.
        long total = changeLogService.count(projectId, errorsOnly);
        Pager pager = Pager.of(page, size, total, spanL, spanR);
        Pageable pageable = PageRequest.of(pager.getPage() - 1, pager.getSize());
        Page<ChangeLog> logs = changeLogService.page(projectId, errorsOnly, pageable, total);

        model.addAttribute("logs", logs);
        model.addAttribute("pager", pager);
        // The skipped-DDL button is rendered only for a row in review (resolutionStatus).
        // The 5 s auto-refresh fragment otherwise needs neither the project list nor the
        // target's database name, yet both used to cost a query (and a sync_config LOB read)
        // on every tick.
        boolean reviewableRows = logs.getContent().stream()
                .anyMatch(log -> log.getResolutionStatus() != null);
        boolean renderDropdown = !"log-card".equals(fragment);
        if (renderDropdown || reviewableRows) {
            // Projection, not entities: the dropdown and the ownership check need only
            // id/name/owner, while the entity also carries the full sync_config LOB.
            List<com.qqmu.jync.repository.ProjectRepository.IdNameOwner> projects =
                    projectService.findAllIdNameOwner();
            if (renderDropdown) {
                model.addAttribute("projects", projects);
            }
            // The skipped-DDL button posts to a handler that requires editing the log's
            // project. Rendering it for a foreign project would hand the operator a button
            // whose answer is a 302 the page's fetch cannot parse; an administrator passes
            // that check everywhere.
            AccessGuard actor = AccessGuard.current();
            model.addAttribute("editableProjectIds", projects.stream()
                    .filter(project -> actor.canEdit(project.getOwnerUsername()))
                    .map(com.qqmu.jync.repository.ProjectRepository.IdNameOwner::getId)
                    .collect(Collectors.toSet()));
        } else {
            model.addAttribute("editableProjectIds", java.util.Set.of());
        }
        model.addAttribute("selectedProjectId", projectId);
        // A binlog DDL qualifies the table with the source database; the target's own name
        // is what the statement has to run against.
        model.addAttribute("targetDatabaseName", !reviewableRows || ddlTaskService == null
                ? null : ddlTaskService.targetDatabaseName(projectId));
        model.addAttribute("failedOnly", errorsOnly);
        // The purge picker may not offer today: today's rows always survive a date purge.
        model.addAttribute("purgeMaxDate",
                com.qqmu.jync.util.LogPurgeDates.maxSelectable().toString());
        // The 5s auto-refresh poller asks for the card only: a full page re-render every
        // tick (layout + inline dictionary + sprite ≈ 30KB gzip) for a 20-row table is pure
        // waste. Same rendering path either way — one Thymeleaf template, no JS copies.
        return "log-card".equals(fragment) ? "change-logs :: #log-card" : "change-logs";
    }

    private String listEtl(String view, Long etlTaskId, Long etlBatchId, Boolean success,
                           String etlName, String etlWorkflowStatus,
                           String etlTimeField, String etlFrom, String etlTo,
                           Integer page, Integer size, Integer spanL, Integer spanR,
                           Model model) {
        String etlView = "WORKFLOWS".equalsIgnoreCase(view) ? "WORKFLOWS"
                : ("BATCHES".equalsIgnoreCase(view) ? "BATCHES" : "TASKS");
        String name = etlName == null || etlName.isBlank() ? null : etlName.trim();
        boolean byStarted = !"FINISHED".equalsIgnoreCase(etlTimeField);
        Instant from = startOfDay(etlFrom);
        Instant to = startOfNextDay(etlTo);
        if ("WORKFLOWS".equals(etlView)) {
            return listWorkflowRuns(name, etlWorkflowStatus, byStarted, from, to,
                    etlFrom, etlTo, page, size, spanL, spanR, model);
        }
        boolean tasksView = "TASKS".equals(etlView);
        List<Long> nameIds = resolveNameIds(tasksView, name);

        long total;
        Pager pager;
        Page<EtlRun> taskRuns;
        Page<EtlBatchRun> batchRuns;
        if (tasksView) {
            Specification<EtlRun> spec = taskRunSpec(etlTaskId,
                    etlTaskId == null ? nameIds : null, success, from, to, byStarted);
            total = etlRunRepository == null ? 0L : etlRunRepository.count(spec);
            pager = Pager.of(page, size, total, spanL, spanR);
            PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize(),
                    Sort.by(Sort.Direction.DESC, "occurredAt"));
            List<EtlRun> rows = etlRunRepository == null || total == 0
                    ? List.of()
                    : etlRunRepository.findAll(spec, request).getContent();
            taskRuns = new PageImpl<>(rows, request, total);
            batchRuns = Page.empty(PageRequest.of(0, pager.getSize()));
        } else {
            Specification<EtlBatchRun> spec = batchRunSpec(etlBatchId,
                    etlBatchId == null ? nameIds : null, success, from, to, byStarted);
            total = etlBatchRunRepository == null ? 0L : etlBatchRunRepository.count(spec);
            pager = Pager.of(page, size, total, spanL, spanR);
            PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize(),
                    Sort.by(Sort.Direction.DESC, "startedAt"));
            List<EtlBatchRun> rows = etlBatchRunRepository == null || total == 0
                    ? List.of()
                    : etlBatchRunRepository.findAll(spec, request).getContent();
            batchRuns = new PageImpl<>(rows, request, total);
            taskRuns = Page.empty(PageRequest.of(0, pager.getSize()));
        }
        model.addAttribute("pager", pager);

        // Only the visible page's names are read now that the dropdowns are gone.
        Map<Long, String> taskNames = new HashMap<>();
        Map<Long, String> batchNames = new HashMap<>();
        if (tasksView && etlTaskRepository != null) {
            List<Long> ids = taskRuns.getContent().stream()
                    .map(EtlRun::getEtlTaskId).filter(id -> id != null).distinct().toList();
            etlTaskRepository.findAllById(ids)
                    .forEach(task -> taskNames.put(task.getId(), task.getName()));
        }
        if (!tasksView && etlBatchRepository != null) {
            List<Long> ids = batchRuns.getContent().stream()
                    .map(EtlBatchRun::getBatchId).filter(id -> id != null).distinct().toList();
            etlBatchRepository.findAllById(ids)
                    .forEach(batch -> batchNames.put(batch.getId(), batch.getName()));
        }

        // Deep links still filter by id; show that object's name in the text box so the
        // filter is visible and can be replaced by typing.
        String nameValue = name;
        if (nameValue == null) {
            if (tasksView && etlTaskId != null && etlTaskRepository != null) {
                nameValue = etlTaskRepository.findById(etlTaskId)
                        .map(task -> task.getName()).orElse(null);
            } else if (!tasksView && etlBatchId != null && etlBatchRepository != null) {
                nameValue = etlBatchRepository.findById(etlBatchId)
                        .map(batch -> batch.getName()).orElse(null);
            }
        }

        model.addAttribute("logType", "ETL");
        model.addAttribute("etlView", etlView);
        model.addAttribute("taskRuns", taskRuns);
        model.addAttribute("batchRuns", batchRuns);
        model.addAttribute("workflowRuns", Page.empty(PageRequest.of(0, pager.getSize())));
        model.addAttribute("taskNames", taskNames);
        model.addAttribute("batchNames", batchNames);
        model.addAttribute("workflowNames", Map.of());
        model.addAttribute("etlTaskId", etlTaskId);
        model.addAttribute("etlBatchId", etlBatchId);
        model.addAttribute("etlSuccess", success);
        model.addAttribute("etlName", nameValue);
        model.addAttribute("etlWorkflowStatus", null);
        model.addAttribute("etlTimeField", byStarted ? "STARTED" : "FINISHED");
        model.addAttribute("etlFrom", etlFrom);
        model.addAttribute("etlTo", etlTo);
        model.addAttribute("etlRangeText", rangeText(etlFrom, etlTo));
        model.addAttribute("purgeMaxDate", LogPurgeDates.maxSelectable().toString());
        return "change-logs-task";
    }

    /** The ETL tab's third sub-view: workflow runs, with the same name/status/time filtering. */
    private String listWorkflowRuns(String name, String workflowStatus, boolean byStarted,
                                    Instant from, Instant to, String etlFrom, String etlTo,
                                    Integer page, Integer size, Integer spanL, Integer spanR,
                                    Model model) {
        EtlWorkflowRunStatus status = parseWorkflowStatus(workflowStatus);
        List<Long> nameIds = name == null ? null
                : etlWorkflowRepository == null ? List.of()
                : etlWorkflowRepository.findByNameContainingIgnoreCase(name).stream()
                        .map(EtlWorkflow::getId).toList();
        Specification<EtlWorkflowRun> spec =
                workflowRunSpec(nameIds, status, from, to, byStarted);
        long total = etlWorkflowRunRepository == null
                ? 0L : etlWorkflowRunRepository.count(spec);
        Pager pager = Pager.of(page, size, total, spanL, spanR);
        PageRequest request = PageRequest.of(pager.getPage() - 1, pager.getSize(),
                Sort.by(Sort.Direction.DESC, "startedAt"));
        List<EtlWorkflowRun> rows = etlWorkflowRunRepository == null || total == 0
                ? List.of()
                : etlWorkflowRunRepository.findAll(spec, request).getContent();
        Map<Long, String> workflowNames = new HashMap<>();
        if (etlWorkflowRepository != null && !rows.isEmpty()) {
            List<Long> ids = rows.stream().map(EtlWorkflowRun::getWorkflowId)
                    .filter(id -> id != null).distinct().toList();
            etlWorkflowRepository.findAllById(ids)
                    .forEach(workflow -> workflowNames.put(workflow.getId(), workflow.getName()));
        }
        model.addAttribute("logType", "ETL");
        model.addAttribute("etlView", "WORKFLOWS");
        model.addAttribute("pager", pager);
        model.addAttribute("workflowRuns", new PageImpl<>(rows, request, total));
        model.addAttribute("workflowNames", workflowNames);
        model.addAttribute("taskRuns", Page.empty(PageRequest.of(0, pager.getSize())));
        model.addAttribute("batchRuns", Page.empty(PageRequest.of(0, pager.getSize())));
        model.addAttribute("taskNames", Map.of());
        model.addAttribute("batchNames", Map.of());
        model.addAttribute("etlName", name);
        model.addAttribute("etlWorkflowStatus", status == null ? null : status.name());
        model.addAttribute("etlTaskId", null);
        model.addAttribute("etlBatchId", null);
        model.addAttribute("etlSuccess", null);
        model.addAttribute("etlTimeField", byStarted ? "STARTED" : "FINISHED");
        model.addAttribute("etlFrom", etlFrom);
        model.addAttribute("etlTo", etlTo);
        model.addAttribute("etlRangeText", rangeText(etlFrom, etlTo));
        model.addAttribute("purgeMaxDate", LogPurgeDates.maxSelectable().toString());
        return "change-logs-task";
    }

    /** Fuzzy name -> ids for the task/batch views; null means "no name filter". */
    private List<Long> resolveNameIds(boolean tasksView, String name) {
        if (name == null) {
            return null;
        }
        if (tasksView) {
            return etlTaskRepository == null ? List.of()
                    : etlTaskRepository.findNameOptionsByNameContaining(name).stream()
                            .map(EtlTaskRepository.NameOption::getId).toList();
        }
        return etlBatchRepository == null ? List.of()
                : etlBatchRepository.findNameOptionsByNameContaining(name).stream()
                        .map(EtlBatchRepository.NameOption::getId).toList();
    }

    private static Specification<EtlRun> taskRunSpec(Long taskId, List<Long> nameIds,
            Boolean success, Instant from, Instant to, boolean byStarted) {
        return (root, query, cb) -> {
            List<Predicate> conditions = new ArrayList<>();
            if (taskId != null) {
                conditions.add(cb.equal(root.get("etlTaskId"), taskId));
            } else if (nameIds != null) {
                if (nameIds.isEmpty()) {
                    return cb.disjunction();
                }
                conditions.add(root.get("etlTaskId").in(nameIds));
            }
            if (success != null) {
                conditions.add(cb.equal(root.get("success"), success));
            }
            String field = byStarted ? "startedAt" : "occurredAt";
            if (from != null) {
                conditions.add(cb.greaterThanOrEqualTo(root.<Instant>get(field), from));
            }
            if (to != null) {
                conditions.add(cb.lessThan(root.<Instant>get(field), to));
            }
            return conditions.isEmpty() ? cb.conjunction()
                    : cb.and(conditions.toArray(new Predicate[0]));
        };
    }

    private static Specification<EtlBatchRun> batchRunSpec(Long batchId, List<Long> nameIds,
            Boolean success, Instant from, Instant to, boolean byStarted) {
        return (root, query, cb) -> {
            List<Predicate> conditions = new ArrayList<>();
            if (batchId != null) {
                conditions.add(cb.equal(root.get("batchId"), batchId));
            } else if (nameIds != null) {
                if (nameIds.isEmpty()) {
                    return cb.disjunction();
                }
                conditions.add(root.get("batchId").in(nameIds));
            }
            if (success != null) {
                conditions.add(cb.equal(root.get("success"), success));
            }
            String field = byStarted ? "startedAt" : "finishedAt";
            if (from != null) {
                conditions.add(cb.greaterThanOrEqualTo(root.<Instant>get(field), from));
            }
            if (to != null) {
                conditions.add(cb.lessThan(root.<Instant>get(field), to));
            }
            return conditions.isEmpty() ? cb.conjunction()
                    : cb.and(conditions.toArray(new Predicate[0]));
        };
    }

    private static Specification<EtlWorkflowRun> workflowRunSpec(List<Long> workflowIds,
            EtlWorkflowRunStatus status, Instant from, Instant to, boolean byStarted) {
        return (root, query, cb) -> {
            List<Predicate> conditions = new ArrayList<>();
            if (workflowIds != null) {
                if (workflowIds.isEmpty()) {
                    return cb.disjunction();
                }
                conditions.add(root.get("workflowId").in(workflowIds));
            }
            if (status != null) {
                conditions.add(cb.equal(root.get("status"), status));
            }
            String field = byStarted ? "startedAt" : "finishedAt";
            if (from != null) {
                conditions.add(cb.greaterThanOrEqualTo(root.<Instant>get(field), from));
            }
            if (to != null) {
                conditions.add(cb.lessThan(root.<Instant>get(field), to));
            }
            return conditions.isEmpty() ? cb.conjunction()
                    : cb.and(conditions.toArray(new Predicate[0]));
        };
    }

    /** The range picker's display text: both ends, or the one bound that is set. */
    private static String rangeText(String from, String to) {
        if (from == null && to == null) {
            return "";
        }
        if (from != null && to != null) {
            return from + " ~ " + to;
        }
        return from != null ? "\u2265 " + from : "\u2264 " + to;
    }

    /**
     * Date-only filter start, in the server's zone (same clock as every scheduled/displayed
     * time). Blank or unparseable input means "no bound".
     */
    private static Instant startOfDay(String date) {
        if (date == null || date.isBlank()) {
            return null;
        }
        try {
            return java.time.LocalDate.parse(date.trim())
                    .atStartOfDay(java.time.ZoneId.systemDefault()).toInstant();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Exclusive upper bound: the selected end day is included as a whole day. */
    private static Instant startOfNextDay(String date) {
        if (date == null || date.isBlank()) {
            return null;
        }
        try {
            return java.time.LocalDate.parse(date.trim()).plusDays(1)
                    .atStartOfDay(java.time.ZoneId.systemDefault()).toInstant();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Blank/invalid statuses mean "all", like the task/batch views' success filter. */
    private static EtlWorkflowRunStatus parseWorkflowStatus(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return EtlWorkflowRunStatus.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return null;
        }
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
                                     @RequestParam(required = false) String etlName,
                                     @RequestParam(required = false) String etlWorkflowStatus,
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
                String name = etlName == null || etlName.isBlank() ? null : etlName.trim();
                if ("WORKFLOWS".equalsIgnoreCase(etlView)) {
                    if (etlWorkflowService == null) {
                        throw new IllegalStateException("error.unexpected");
                    }
                    List<Long> workflowIds = null;
                    if (name != null) {
                        workflowIds = etlWorkflowRepository == null ? List.of()
                                : etlWorkflowRepository.findByNameContainingIgnoreCase(name)
                                        .stream().map(EtlWorkflow::getId).toList();
                    }
                    int removed = etlWorkflowService.purgeRunsBefore(cutoff, workflowIds,
                            parseWorkflowStatus(etlWorkflowStatus));
                    recordPurge(removed, day, "@scope:etl-workflows");
                    return Map.of("success", true, "message", text("log.purge.success", removed));
                }
                boolean batches = "BATCHES".equalsIgnoreCase(etlView);
                int removed;
                if (batches) {
                    if (etlBatchRunRepository == null) {
                        throw new IllegalStateException("error.unexpected");
                    }
                    List<Long> ids = null;
                    if (etlBatchId == null && name != null) {
                        ids = etlBatchRepository == null ? List.of()
                                : etlBatchRepository.findNameOptionsByNameContaining(name)
                                        .stream()
                                        .map(EtlBatchRepository.NameOption::getId).toList();
                    }
                    if (etlBatchId != null) {
                        removed = etlBatchRunRepository.purgeBefore(cutoff, etlBatchId, etlSuccess);
                    } else if (ids != null) {
                        removed = ids.isEmpty() ? 0
                                : etlBatchRunRepository.purgeBeforeIds(cutoff, ids, etlSuccess);
                    } else {
                        removed = etlBatchRunRepository.purgeBefore(cutoff, null, etlSuccess);
                    }
                } else {
                    if (etlRunRepository == null) {
                        throw new IllegalStateException("error.unexpected");
                    }
                    List<Long> ids = null;
                    if (etlTaskId == null && name != null) {
                        ids = etlTaskRepository == null ? List.of()
                                : etlTaskRepository.findNameOptionsByNameContaining(name)
                                        .stream()
                                        .map(EtlTaskRepository.NameOption::getId).toList();
                    }
                    if (etlTaskId != null) {
                        removed = etlRunRepository.purgeBefore(cutoff, etlTaskId, etlSuccess);
                    } else if (ids != null) {
                        removed = ids.isEmpty() ? 0
                                : etlRunRepository.purgeBeforeIds(cutoff, ids, etlSuccess);
                    } else {
                        removed = etlRunRepository.purgeBefore(cutoff, null, etlSuccess);
                    }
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
            // Keep the service's key: viewer => error.forbidden, operator ownership =>
            // error.accessDenied; hardcoding forbidden mislabels a writer as read-only.
            return Map.of("success", false, "message", deniedText(e));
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
            // Keep the service's key: viewer => error.forbidden, operator ownership =>
            // error.accessDenied; hardcoding forbidden mislabels a writer as read-only.
            return Map.of("success", false, "message", deniedText(e));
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
            // Keep the service's key: viewer => error.forbidden, operator ownership =>
            // error.accessDenied; hardcoding forbidden mislabels a writer as read-only.
            return Map.of("success", false, "message", deniedText(e));
        } catch (RuntimeException e) {
            log.warn("DDL task action failed unexpectedly: {}", e.toString());
            return Map.of("success", false, "message", text("error.unexpected"));
        }
    }

    /** Localised refusal text, keeping the service's access-denied/forbidden key. */
    private String deniedText(org.springframework.security.access.AccessDeniedException e) {
        String key = e.getMessage();
        return text(key == null || key.isBlank() ? "error.accessDenied" : key);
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
