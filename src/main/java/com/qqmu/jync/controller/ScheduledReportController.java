package com.qqmu.jync.controller;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import org.springframework.context.MessageSource;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.data.domain.Page;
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

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.Pager;
import com.qqmu.jync.dto.ScheduledReportForm;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.ai.AiProviderService;
import com.qqmu.jync.service.ai.ScheduledReportRunner;
import com.qqmu.jync.service.ai.ScheduledReportSchedule;
import com.qqmu.jync.service.ai.ScheduledReportService;
import com.qqmu.jync.service.alert.AlertConfigService;

/** Admin page for user-defined scheduled operations reports. */
@Controller
@RequestMapping("/scheduled-reports")
public class ScheduledReportController {

    private static final DateTimeFormatter LIST_TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
    private static final DateTimeFormatter HISTORY_TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final List<String> TRIGGERS = List.of("SCHEDULE", "RETRY", "MANUAL");
    private static final List<String> SCOPES = List.of(
            "ALL", "PROJECT", "ETL_TASK", "ETL_BATCH", "ETL_WORKFLOW");

    private final ScheduledReportService reports;
    private final ScheduledReportRunner runner;
    private final AiProviderService aiProviders;
    private final AlertConfigService alertConfig;
    private final ProjectRepository projects;
    private final EtlTaskRepository etlTasks;
    private final EtlBatchRepository etlBatches;
    private final EtlWorkflowRepository etlWorkflows;
    private final SyncProperties properties;
    private final MessageSource messages;

    public ScheduledReportController(ScheduledReportService reports,
                                     ScheduledReportRunner runner,
                                     AiProviderService aiProviders,
                                     AlertConfigService alertConfig,
                                     ProjectRepository projects,
                                     EtlTaskRepository etlTasks,
                                     EtlBatchRepository etlBatches,
                                     EtlWorkflowRepository etlWorkflows,
                                     SyncProperties properties,
                                     MessageSource messages) {
        this.reports = reports;
        this.runner = runner;
        this.aiProviders = aiProviders;
        this.alertConfig = alertConfig;
        this.projects = projects;
        this.etlTasks = etlTasks;
        this.etlBatches = etlBatches;
        this.etlWorkflows = etlWorkflows;
        this.properties = properties;
        this.messages = messages;
    }

    @GetMapping
    public String list(@RequestParam(value = "page", required = false) Integer page,
                       @RequestParam(value = "size", required = false) Integer size,
                       @RequestParam(value = "spanL", required = false) Integer spanL,
                       @RequestParam(value = "spanR", required = false) Integer spanR,
                       @RequestParam(value = "q", required = false) String q,
                       Model model) {
        Locale locale = LocaleContextHolder.getLocale();
        String query = q == null ? "" : q.trim();
        int requestedSize = size != null && Pager.SIZES.contains(size)
                ? size : Pager.DEFAULT_SIZE;
        int requestedPage = page == null ? 1 : Math.max(1, page);
        Page<ScheduledReport> data = reports.page(query,
                PageRequest.of(requestedPage - 1, requestedSize));
        Pager pager = Pager.of(data.getNumber() + 1, data.getSize(),
                data.getTotalElements(), spanL, spanR);
        if (pager.getPage() - 1 != data.getNumber()) {
            data = reports.page(query, PageRequest.of(pager.getPage() - 1, pager.getSize()));
        }
        // Load names only for the distinct scope IDs on this page: one page of reports needs
        // at most a handful of names, not every project/task/batch/workflow row.
        java.util.Set<Long> projectIds = new java.util.LinkedHashSet<>();
        java.util.Set<Long> taskIds = new java.util.LinkedHashSet<>();
        java.util.Set<Long> batchIds = new java.util.LinkedHashSet<>();
        java.util.Set<Long> workflowIds = new java.util.LinkedHashSet<>();
        for (ScheduledReport report : data.getContent()) {
            Long scopeId = report.getScopeId();
            if (scopeId == null) {
                continue;
            }
            switch (report.scopeTypeOrDefault()) {
                case "PROJECT" -> projectIds.add(scopeId);
                case "ETL_TASK" -> taskIds.add(scopeId);
                case "ETL_BATCH" -> batchIds.add(scopeId);
                case "ETL_WORKFLOW" -> workflowIds.add(scopeId);
                default -> { }
            }
        }
        Map<Long, String> projectNames = new LinkedHashMap<>();
        Map<Long, String> taskNames = new LinkedHashMap<>();
        Map<Long, String> batchNames = new LinkedHashMap<>();
        Map<Long, String> workflowNames = new LinkedHashMap<>();
        if (!projectIds.isEmpty()) {
            projects.findIdAndNameByIdIn(projectIds)
                    .forEach(p -> projectNames.put(p.getId(), p.getName()));
        }
        if (!taskIds.isEmpty()) {
            List<EtlTaskRepository.NameOption> tasks =
                    etlTasks.findNameOptionsByIdIn(new ArrayList<>(taskIds));
            if (tasks != null) {
                tasks.forEach(t -> taskNames.put(t.getId(), t.getName()));
            }
        }
        if (!batchIds.isEmpty()) {
            List<EtlBatchRepository.NameOption> batches =
                    etlBatches.findNameOptionsByIdIn(new ArrayList<>(batchIds));
            if (batches != null) {
                batches.forEach(b -> batchNames.put(b.getId(), b.getName()));
            }
        }
        if (!workflowIds.isEmpty()) {
            List<EtlWorkflowRepository.NameOption> workflows =
                    etlWorkflows.findNameOptionsByIdIn(new ArrayList<>(workflowIds));
            if (workflows != null) {
                workflows.forEach(w -> workflowNames.put(w.getId(), w.getName()));
            }
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        for (ScheduledReport report : data.getContent()) {
            String scope = report.scopeTypeOrDefault();
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("report", report);
            row.put("periodKey", "ai.report.period."
                    + report.periodOrDefault().toLowerCase(Locale.ROOT));
            row.put("scopeLabel", messages.getMessage("report.scope." + scope, null, locale));
            row.put("scopeTarget", scopeTarget(report, projectNames, taskNames, batchNames,
                    workflowNames));
            row.put("scheduleText", scheduleText(report, locale));
            row.put("channelsText", channelsText(report, locale));
            row.put("nextIsRetry", ScheduledReportSchedule.retryPending(report,
                    properties.getAi().getDigestZone()));
            row.put("nextSendText", nextSendText(report));
            row.put("lastSentText", report.getLastSentAt() == null ? null
                    : LIST_TIME.format(report.getLastSentAt().atZone(reportZone(report))));
            rows.add(row);
        }
        model.addAttribute("rows", rows);
        model.addAttribute("pager", pager);
        model.addAttribute("query", query);
        model.addAttribute("historyMaxRows", reports.historyMaxRows());
        model.addAttribute("historyRetentionDays", reports.historyRetentionDays());
        return "scheduled-reports";
    }

    @GetMapping("/new")
    public String create(Model model) {
        ScheduledReportForm form = new ScheduledReportForm();
        AlertConfigService.Snapshot snapshot = alertConfig.snapshot();
        if (!safeWebhookConfigured(snapshot) && safeEmailConfigured(snapshot)) {
            form.setWebhookEnabled(false);
            form.setEmailEnabled(true);
        }
        return formPage(model, form, false, snapshot);
    }

    /**
     * Remote scope search for the report form. Only one page of matches is returned, so a
     * metadata store with thousands of projects/tasks never renders every name into one page
     * load; the form asks again as the operator types.
     */
    @GetMapping("/scope-options")
    @org.springframework.web.bind.annotation.ResponseBody
    public Map<String, Object> scopeOptionsApi(
            @RequestParam(value = "scope", required = false) String scope,
            @RequestParam(value = "q", required = false) String q,
            @RequestParam(value = "selected", required = false) Long selected) {
        ScopeOptions options = scopeOptions(scope, q, selected);
        List<Map<String, Object>> items = new ArrayList<>();
        for (ScopeOption option : options.items()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("value", option.value());
            item.put("name", option.name());
            items.add(item);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("items", items);
        out.put("truncated", options.truncated());
        return out;
    }

    @GetMapping("/{id}/edit")
    public String edit(@PathVariable Long id, Model model, RedirectAttributes flash) {
        Optional<ScheduledReport> found = reports.findById(id);
        if (found.isEmpty()) {
            flash.addFlashAttribute("error", "error.report.notFound");
            return "redirect:/scheduled-reports";
        }
        return formPage(model, toForm(found.get()), true);
    }

    @GetMapping("/{id}/history")
    public String history(@PathVariable Long id,
                          @RequestParam(value = "result", required = false) String result,
                          @RequestParam(value = "trigger", required = false) String trigger,
                          @RequestParam(value = "page", required = false) Integer page,
                          @RequestParam(value = "size", required = false) Integer size,
                          @RequestParam(value = "spanL", required = false) Integer spanL,
                          @RequestParam(value = "spanR", required = false) Integer spanR,
                          Model model, RedirectAttributes flash) {
        Optional<ScheduledReport> found = reports.findById(id);
        if (found.isEmpty()) {
            flash.addFlashAttribute("error", "error.report.notFound");
            return "redirect:/scheduled-reports";
        }
        ScheduledReport report = found.get();
        Boolean success = parseHistoryResult(result);
        String trig = parseHistoryTrigger(trigger);
        model.addAttribute("report", report);
        model.addAttribute("periodKey", "ai.report.period."
                + report.periodOrDefault().toLowerCase(Locale.ROOT));
        int requestedSize = size != null && Pager.SIZES.contains(size)
                ? size : Pager.DEFAULT_SIZE;
        int requestedPage = page == null ? 1 : Math.max(1, page);
        Page<com.qqmu.jync.model.ScheduledReportRun> data = reports.historyPage(id,
                success, trig, PageRequest.of(requestedPage - 1, requestedSize));
        Pager pager = Pager.of(data.getNumber() + 1, data.getSize(),
                data.getTotalElements(), spanL, spanR);
        if (pager.getPage() - 1 != data.getNumber()) {
            data = reports.historyPage(id, success, trig,
                    PageRequest.of(pager.getPage() - 1, pager.getSize()));
        }
        ZoneId zone = reportZone(report);
        List<Map<String, Object>> runRows = new ArrayList<>();
        for (com.qqmu.jync.model.ScheduledReportRun run : data.getContent()) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("run", run);
            row.put("startedText", HISTORY_TIME.format((run.getStartedAt() == null
                    ? Instant.now() : run.getStartedAt()).atZone(zone)));
            runRows.add(row);
        }
        model.addAttribute("historyResult", success == null ? "" : success ? "success" : "failed");
        model.addAttribute("historyTrigger", trig == null ? "" : trig);
        model.addAttribute("runs", runRows);
        model.addAttribute("pager", pager);
        return "scheduled-report-history";
    }

    @PostMapping("/history-settings")
    public String saveHistorySettings(@RequestParam(value = "maxRows", required = false) Integer maxRows,
                                      @RequestParam(value = "retentionDays", required = false) Integer retentionDays,
                                      RedirectAttributes flash) {
        try {
            reports.saveHistorySettings(maxRows, retentionDays);
            flash.addFlashAttribute("message", "report.history.settingsSaved");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/scheduled-reports";
    }

    @GetMapping("/{id}/history.csv")
    public ResponseEntity<byte[]> exportHistory(@PathVariable Long id,
                                                @RequestParam(value = "result", required = false) String result,
                                                @RequestParam(value = "trigger", required = false) String trigger) {
        Optional<ScheduledReport> found = reports.findById(id);
        if (found.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        ScheduledReport report = found.get();
        Boolean success = parseHistoryResult(result);
        String trig = parseHistoryTrigger(trigger);
        Locale locale = LocaleContextHolder.getLocale();
        ZoneId zone = reportZone(report);
        StringBuilder csv = new StringBuilder("\uFEFF");
        csv.append(csvRow(
                messages.getMessage("report.col.time", null, locale),
                messages.getMessage("report.col.trigger", null, locale),
                messages.getMessage("report.col.result", null, locale),
                messages.getMessage("report.history.detail", null, locale),
                messages.getMessage("report.col.token", null, locale)));
        for (com.qqmu.jync.model.ScheduledReportRun run : reports.history(id, success, trig)) {
            String triggerLabel = messages.getMessage(
                    "report.trigger." + run.getTriggerType(), null, run.getTriggerType(), locale);
            String resultLabel;
            if (Boolean.TRUE.equals(run.getSuccess())) {
                resultLabel = "ai.report.partial".equals(run.getResultKey())
                        ? messages.getMessage("ai.report.partial", null, locale)
                        : messages.getMessage("ai.report.sent", null, locale);
            } else {
                String key = run.getResultKey() == null ? "ai.report.dispatchFailed"
                        : run.getResultKey();
                resultLabel = messages.getMessage(key, null, key, locale);
            }
            csv.append(csvRow(
                    HISTORY_TIME.format((run.getStartedAt() == null
                            ? Instant.now() : run.getStartedAt()).atZone(zone)),
                    triggerLabel, resultLabel,
                    run.getResultDetail() == null ? "" : run.getResultDetail(),
                    run.getToken() == null ? "" : run.getToken()));
        }
        byte[] bytes = csv.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                        .filename("jync-scheduled-report-" + id + "-history.csv",
                                java.nio.charset.StandardCharsets.UTF_8).build().toString())
                .contentType(MediaType.parseMediaType("text/csv;charset=UTF-8"))
                .body(bytes);
    }

    private static String csvRow(String... values) {
        StringBuilder row = new StringBuilder();
        for (int i = 0; i < values.length; i++) {
            if (i > 0) row.append(',');
            row.append(csvCell(values[i]));
        }
        return row.append('\r').append('\n').toString();
    }

    private static String csvCell(String value) {
        if (value == null) {
            return "";
        }
        String v = value;
        if (!v.isEmpty() && "=+-@\t\r".indexOf(v.charAt(0)) >= 0) {
            v = "'" + v;
        }
        if (v.indexOf(',') >= 0 || v.indexOf('"') >= 0 || v.indexOf('\n') >= 0
                || v.indexOf('\r') >= 0) {
            return '"' + v.replace("\"", "\"\"") + '"';
        }
        return v;
    }

    @PostMapping("/preview")
    public String preview(@ModelAttribute("form") ScheduledReportForm form, Model model) {
        applyScopeTarget(form);
        String scope = form.getScopeType() == null ? "ALL"
                : form.getScopeType().trim().toUpperCase(Locale.ROOT);
        if (!SCOPES.contains(scope)) {
            model.addAttribute("formError", "error.report.scope");
            return formPage(model, form, form.getId() != null);
        }
        form.setScopeType(scope);
        if (!"ALL".equals(scope) && form.getScopeId() == null) {
            model.addAttribute("formError", "error.report.scopeId");
            return formPage(model, form, form.getId() != null);
        }
        ScheduledReport report = new ScheduledReport();
        report.setName(form.getName());
        report.setDescription(form.getDescription());
        report.setPeriod(form.getPeriod());
        report.setSendTime(form.getSendTime());
        report.setWeekday(form.getWeekday());
        report.setMonthDay(form.getMonthDay());
        report.setZone(form.getZone());
        report.setScopeType(form.getScopeType());
        report.setScopeId(form.getScopeId());
        report.setMessageTemplate(form.getMessageTemplate());
        report.setIncludeSync(form.isIncludeSync());
        report.setIncludeEtl(form.isIncludeEtl());
        report.setIncludeAlerts(form.isIncludeAlerts());
        report.setAiEnabled(false);
        model.addAttribute("previewText", runner.previewReport(report));
        return formPage(model, form, form.getId() != null);
    }

    @PostMapping("/save")
    public String save(@ModelAttribute("form") ScheduledReportForm form, Model model,
                       RedirectAttributes flash) {
        applyScopeTarget(form);
        if (form.isAiEnabled() && !safeAiAvailable()) {
            model.addAttribute("formError", "error.report.aiUnavailable");
            return formPage(model, form, form.getId() != null);
        }
        try {
            reports.save(form);
            flash.addFlashAttribute("message", "report.msg.saved");
            return "redirect:/scheduled-reports";
        } catch (IllegalArgumentException e) {
            model.addAttribute("formError", e.getMessage());
            return formPage(model, form, form.getId() != null);
        }
    }

    @PostMapping("/{id}/copy")
    public String copy(@PathVariable Long id, RedirectAttributes flash) {
        Optional<ScheduledReport> found = reports.findById(id);
        if (found.isEmpty()) {
            flash.addFlashAttribute("error", "error.report.notFound");
            return "redirect:/scheduled-reports";
        }
        ScheduledReport source = found.get();
        ScheduledReportForm form = toForm(source);
        form.setId(null);
        String suffix = messages.getMessage("report.copy.suffix", null,
                LocaleContextHolder.getLocale());
        String name = (source.getName() == null ? "" : source.getName()) + suffix;
        form.setName(name.length() > 128 ? name.substring(0, 128) : name);
        try {
            reports.save(form);
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/scheduled-reports";
        }
        flash.addFlashAttribute("message", "report.msg.saved");
        return "redirect:/scheduled-reports";
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash) {
        reports.delete(id);
        flash.addFlashAttribute("message", "report.msg.deleted");
        return "redirect:/scheduled-reports";
    }

    @PostMapping("/{id}/send")
    public String sendNow(@PathVariable Long id, RedirectAttributes flash) {
        Optional<ScheduledReport> found = reports.findById(id);
        if (found.isEmpty()) {
            flash.addFlashAttribute("error", "error.report.notFound");
            return "redirect:/scheduled-reports";
        }
        boolean queued = runner.queueReport(found.get());
        flash.addFlashAttribute(queued ? "message" : "error",
                queued ? "report.msg.sendQueued" : "report.msg.sendBusy");
        return "redirect:/scheduled-reports";
    }

    private static void applyScopeTarget(ScheduledReportForm form) {
        String value = form.getScopeTarget();
        if (value == null || value.isBlank()) {
            return;
        }
        String trimmed = value.trim();
        if ("ALL".equals(trimmed)) {
            form.setScopeType("ALL");
            form.setScopeId(null);
            return;
        }
        int colon = trimmed.indexOf(':');
        if (colon > 0) {
            form.setScopeType(trimmed.substring(0, colon));
            try {
                form.setScopeId(Long.valueOf(trimmed.substring(colon + 1)));
            } catch (NumberFormatException ignored) {
                form.setScopeId(null);
            }
        }
    }

    private String formPage(Model model, ScheduledReportForm form, boolean editing) {
        return formPage(model, form, editing, alertConfig.snapshot());
    }

    private String formPage(Model model, ScheduledReportForm form, boolean editing,
                            AlertConfigService.Snapshot snapshot) {
        model.addAttribute("form", form);
        model.addAttribute("editing", editing);
        String scope = form.getScopeType() == null ? "ALL"
                : form.getScopeType().trim().toUpperCase(Locale.ROOT);
        if (!SCOPES.contains(scope)) {
            scope = "ALL";
        }
        ScopeOptions scopeOptions = scopeOptions(scope, null, form.getScopeId());
        model.addAttribute("scopeOptions", scopeOptions.items());
        model.addAttribute("scopeOptionsTruncated", scopeOptions.truncated());
        model.addAttribute("scopeOptionLimit", SCOPE_OPTION_LIMIT);
        model.addAttribute("reportVariables", List.of("header", "period", "periodCode",
                "range", "conclusion", "summary", "facts", "time", "timeIso"));
        String time = form.getSendTime();
        if (time == null || !time.matches("([01]\\d|2[0-3]):[0-5]\\d")) {
            time = "09:00";
        }
        model.addAttribute("sendHour", time.substring(0, 2));
        model.addAttribute("sendMinute", time.substring(3, 5));
        List<String> hours = new ArrayList<>();
        for (int i = 0; i < 24; i++) {
            hours.add(String.format("%02d", i));
        }
        List<String> minutes = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            minutes.add(String.format("%02d", i));
        }
        model.addAttribute("hours", hours);
        model.addAttribute("minutes", minutes);
        String defaultZone = properties.getAi().getDigestZone();
        java.util.TreeSet<String> zoneSet = new java.util.TreeSet<>(
                java.time.ZoneId.getAvailableZoneIds());
        if (defaultZone != null) {
            zoneSet.add(defaultZone);
        }
        if (form.getZone() != null && !form.getZone().isBlank()) {
            zoneSet.add(form.getZone().trim());
        }
        model.addAttribute("zones", new ArrayList<>(zoneSet));
        model.addAttribute("defaultZone", defaultZone);
        model.addAttribute("webhookConfigured", safeWebhookConfigured(snapshot));
        model.addAttribute("emailConfigured", safeEmailConfigured(snapshot));
        boolean aiAvailable = safeAiAvailable();
        model.addAttribute("aiAvailable", aiAvailable);
        if (!aiAvailable) {
            form.setAiEnabled(false);
        }
        return "scheduled-report-form";
    }

    private static final int SCOPE_OPTION_LIMIT = 50;

    private record ScopeOption(String value, String name) {
    }

    private record ScopeOptions(List<ScopeOption> items, boolean truncated) {
    }

    /**
     * One page of scope target options, capped at {@link #SCOPE_OPTION_LIMIT}. The selected
     * target is always included even if it is outside the first page or does not match the
     * current search text, so editing an existing report never silently changes its scope.
     */
    private ScopeOptions scopeOptions(String scope, String q, Long selectedId) {
        String normalized = scope == null ? "ALL" : scope.trim().toUpperCase(Locale.ROOT);
        List<ScopeOption> out = new ArrayList<>();
        boolean truncated = false;
        String query = q == null ? "" : q.trim();
        org.springframework.data.domain.Pageable page =
                PageRequest.of(0, SCOPE_OPTION_LIMIT + 1);
        if ("PROJECT".equals(normalized) && projects != null) {
            List<ProjectRepository.IdAndName> rows = projects.searchIdAndName(query, page);
            truncated = rows.size() > SCOPE_OPTION_LIMIT;
            for (int i = 0; i < Math.min(rows.size(), SCOPE_OPTION_LIMIT); i++) {
                ProjectRepository.IdAndName row = rows.get(i);
                out.add(new ScopeOption("PROJECT:" + row.getId(), row.getName()));
            }
        } else if ("ETL_TASK".equals(normalized) && etlTasks != null) {
            List<EtlTaskRepository.NameOption> rows = etlTasks.searchNameOptions(query, page);
            truncated = rows.size() > SCOPE_OPTION_LIMIT;
            for (int i = 0; i < Math.min(rows.size(), SCOPE_OPTION_LIMIT); i++) {
                EtlTaskRepository.NameOption row = rows.get(i);
                out.add(new ScopeOption("ETL_TASK:" + row.getId(), row.getName()));
            }
        } else if ("ETL_BATCH".equals(normalized) && etlBatches != null) {
            List<EtlBatchRepository.NameOption> rows = etlBatches.searchNameOptions(query, page);
            truncated = rows.size() > SCOPE_OPTION_LIMIT;
            for (int i = 0; i < Math.min(rows.size(), SCOPE_OPTION_LIMIT); i++) {
                EtlBatchRepository.NameOption row = rows.get(i);
                out.add(new ScopeOption("ETL_BATCH:" + row.getId(), row.getName()));
            }
        } else if ("ETL_WORKFLOW".equals(normalized) && etlWorkflows != null) {
            List<EtlWorkflowRepository.NameOption> rows = etlWorkflows.searchNameOptions(query, page);
            truncated = rows.size() > SCOPE_OPTION_LIMIT;
            for (int i = 0; i < Math.min(rows.size(), SCOPE_OPTION_LIMIT); i++) {
                EtlWorkflowRepository.NameOption row = rows.get(i);
                out.add(new ScopeOption("ETL_WORKFLOW:" + row.getId(), row.getName()));
            }
        }
        if (selectedId != null && selectedId > 0 && SCOPES.contains(normalized)
                && !"ALL".equals(normalized)) {
            String selectedValue = normalized + ":" + selectedId;
            boolean present = out.stream().anyMatch(o -> selectedValue.equals(o.value()));
            if (!present) {
                ScopeOption selected = findScopeOption(normalized, selectedId);
                if (selected != null) {
                    out.add(0, selected);
                }
            }
        }
        return new ScopeOptions(List.copyOf(out), truncated);
    }

    private ScopeOption findScopeOption(String scope, Long id) {
        try {
            return switch (scope) {
                case "PROJECT" -> projects == null ? null : projects.findIdAndNameById(id)
                        .map(p -> new ScopeOption("PROJECT:" + p.getId(), p.getName()))
                        .orElse(null);
                case "ETL_TASK" -> {
                    if (etlTasks == null) yield null;
                    List<EtlTaskRepository.NameOption> rows = etlTasks.findNameOptionsByIdIn(List.of(id));
                    yield rows == null || rows.isEmpty() || rows.get(0) == null ? null
                            : new ScopeOption("ETL_TASK:" + rows.get(0).getId(), rows.get(0).getName());
                }
                case "ETL_BATCH" -> {
                    if (etlBatches == null) yield null;
                    List<EtlBatchRepository.NameOption> rows = etlBatches.findNameOptionsByIdIn(List.of(id));
                    yield rows == null || rows.isEmpty() || rows.get(0) == null ? null
                            : new ScopeOption("ETL_BATCH:" + rows.get(0).getId(), rows.get(0).getName());
                }
                case "ETL_WORKFLOW" -> etlWorkflows == null ? null
                        : etlWorkflows.findNameOptionById(id)
                                .map(w -> new ScopeOption("ETL_WORKFLOW:" + w.getId(), w.getName()))
                                .orElse(null);
                default -> null;
            };
        } catch (RuntimeException e) {
            return null;
        }
    }

    private ScheduledReportForm toForm(ScheduledReport r) {
        ScheduledReportForm form = new ScheduledReportForm();
        form.setId(r.getId());
        form.setName(r.getName());
        form.setDescription(r.getDescription());
        form.setEnabled(r.enabledOrFalse());
        form.setPeriod(r.periodOrDefault());
        form.setSendTime(r.sendTimeOrDefault());
        form.setWeekday(r.weekdayOrDefault());
        form.setMonthDay(r.monthDayOrDefault());
        form.setZone(r.getZone());
        form.setScopeType(r.scopeTypeOrDefault());
        form.setScopeId(r.getScopeId());
        form.setScopeTarget("ALL".equals(r.scopeTypeOrDefault()) || r.getScopeId() == null
                ? null : r.scopeTypeOrDefault() + ":" + r.getScopeId());
        form.setWebhookEnabled(r.webhookEnabledOrFalse());
        form.setEmailEnabled(r.emailEnabledOrFalse());
        form.setAiEnabled(r.aiEnabledOrFalse());
        form.setMessageTemplate(r.getMessageTemplate());
        form.setIncludeSync(r.includeSyncOrTrue());
        form.setIncludeEtl(r.includeEtlOrTrue());
        form.setIncludeAlerts(r.includeAlertsOrTrue());
        return form;
    }

    private static String scopeTarget(ScheduledReport report, Map<Long, String> projectNames,
                                      Map<Long, String> taskNames, Map<Long, String> batchNames,
                                      Map<Long, String> workflowNames) {
        String scope = report.scopeTypeOrDefault();
        Long id = report.getScopeId();
        if ("ALL".equals(scope) || id == null) {
            return "";
        }
        String name = switch (scope) {
            case "PROJECT" -> projectNames.get(id);
            case "ETL_TASK" -> taskNames.get(id);
            case "ETL_BATCH" -> batchNames.get(id);
            case "ETL_WORKFLOW" -> workflowNames.get(id);
            default -> null;
        };
        return name == null ? "#" + id : name;
    }

    private String nextSendText(ScheduledReport r) {
        return ScheduledReportSchedule.nextSendText(r, properties.getAi().getDigestZone());
    }

    private ZoneId reportZone(ScheduledReport r) {
        return ScheduledReportSchedule.zone(r, properties.getAi().getDigestZone());
    }

    private static Boolean parseHistoryResult(String result) {
        if (result == null) {
            return null;
        }
        String value = result.trim();
        if ("success".equalsIgnoreCase(value)) {
            return Boolean.TRUE;
        }
        if ("failed".equalsIgnoreCase(value)) {
            return Boolean.FALSE;
        }
        return null;
    }

    private static String parseHistoryTrigger(String trigger) {
        if (trigger == null) {
            return null;
        }
        String value = trigger.trim().toUpperCase(Locale.ROOT);
        return TRIGGERS.contains(value) ? value : null;
    }

    private String scheduleText(ScheduledReport r, Locale locale) {
        String period = r.periodOrDefault();
        String time = r.sendTimeOrDefault();
        if ("WEEKLY".equals(period)) {
            return messages.getMessage("report.schedule.weekly",
                    new Object[]{messages.getMessage("alert.report.weekday." + r.weekdayOrDefault(),
                            null, locale), time}, locale);
        }
        if ("MONTHLY".equals(period)) {
            return messages.getMessage("report.schedule.monthly",
                    new Object[]{r.monthDayOrDefault(), time}, locale);
        }
        return messages.getMessage("report.schedule.daily", new Object[]{time}, locale);
    }

    private String channelsText(ScheduledReport r, Locale locale) {
        boolean webhook = r.webhookEnabledOrFalse();
        boolean email = r.emailEnabledOrFalse();
        if (webhook && email) {
            return messages.getMessage("report.channel.both", null, locale);
        }
        if (webhook) {
            return messages.getMessage("report.channel.webhook", null, locale);
        }
        if (email) {
            return messages.getMessage("report.channel.emailOnly", null, locale);
        }
        return "-";
    }

    private boolean safeWebhookConfigured(AlertConfigService.Snapshot snapshot) {
        try {
            return snapshot.webhookUrlOrNull() != null;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private boolean safeEmailConfigured(AlertConfigService.Snapshot snapshot) {
        try {
            return snapshot.emailSettingsOrNull() != null;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private boolean safeAiAvailable() {
        try {
            return aiProviders.isAssistAvailable();
        } catch (RuntimeException e) {
            return false;
        }
    }
}
