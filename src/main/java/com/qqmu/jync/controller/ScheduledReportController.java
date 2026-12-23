package com.qqmu.jync.controller;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.ScheduledReportForm;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.ai.ScheduledReportRunner;
import com.qqmu.jync.service.ai.ScheduledReportService;
import com.qqmu.jync.service.alert.AlertConfigService;

/** Admin page for user-defined scheduled operations reports. */
@Controller
@RequestMapping("/scheduled-reports")
public class ScheduledReportController {

    private final ScheduledReportService reports;
    private final ScheduledReportRunner runner;
    private final AlertConfigService alertConfig;
    private final ProjectRepository projects;
    private final EtlTaskRepository etlTasks;
    private final EtlBatchRepository etlBatches;
    private final EtlWorkflowRepository etlWorkflows;
    private final SyncProperties properties;
    private final MessageSource messages;

    public ScheduledReportController(ScheduledReportService reports,
                                     ScheduledReportRunner runner,
                                     AlertConfigService alertConfig,
                                     ProjectRepository projects,
                                     EtlTaskRepository etlTasks,
                                     EtlBatchRepository etlBatches,
                                     EtlWorkflowRepository etlWorkflows,
                                     SyncProperties properties,
                                     MessageSource messages) {
        this.reports = reports;
        this.runner = runner;
        this.alertConfig = alertConfig;
        this.projects = projects;
        this.etlTasks = etlTasks;
        this.etlBatches = etlBatches;
        this.etlWorkflows = etlWorkflows;
        this.properties = properties;
        this.messages = messages;
    }

    @GetMapping
    public String list(Model model) {
        Locale locale = LocaleContextHolder.getLocale();
        Map<Long, String> projectNames = new LinkedHashMap<>();
        projects.findAllIdAndName().forEach(p -> projectNames.put(p.getId(), p.getName()));
        Map<Long, String> taskNames = new LinkedHashMap<>();
        List<EtlTaskRepository.NameOption> tasks = etlTasks.findNameOptions();
        if (tasks != null) {
            tasks.forEach(t -> taskNames.put(t.getId(), t.getName()));
        }
        Map<Long, String> batchNames = new LinkedHashMap<>();
        List<EtlBatchRepository.NameOption> batches = etlBatches.findNameOptions();
        if (batches != null) {
            batches.forEach(b -> batchNames.put(b.getId(), b.getName()));
        }
        Map<Long, String> workflowNames = new LinkedHashMap<>();
        etlWorkflows.findAllByOrderByNameAsc().forEach(w -> workflowNames.put(w.getId(), w.getName()));

        List<Map<String, Object>> rows = new ArrayList<>();
        for (ScheduledReport report : reports.findAll()) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("report", report);
            row.put("periodKey", "ai.report.period."
                    + report.periodOrDefault().toLowerCase(Locale.ROOT));
            row.put("scopeLabel", messages.getMessage("report.scope."
                    + report.scopeTypeOrDefault(), null, locale));
            row.put("scopeTarget", scopeTarget(report, projectNames, taskNames, batchNames,
                    workflowNames));
            row.put("scheduleText", scheduleText(report, locale));
            row.put("channelsText", channelsText(report, locale));
            rows.add(row);
        }
        model.addAttribute("rows", rows);
        return "scheduled-reports";
    }

    @GetMapping("/new")
    public String create(Model model) {
        ScheduledReportForm form = new ScheduledReportForm();
        if (!safeWebhookConfigured() && safeEmailConfigured()) {
            form.setWebhookEnabled(false);
            form.setEmailEnabled(true);
        }
        return formPage(model, form, false);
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

    @PostMapping("/save")
    public String save(@ModelAttribute("form") ScheduledReportForm form, Model model,
                       RedirectAttributes flash) {
        applyScopeTarget(form);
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
        ScheduledReportRunner.Result result = runner.sendReport(found.get(), true);
        flash.addFlashAttribute(result.sent() ? "message" : "error", result.messageKey());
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
        model.addAttribute("form", form);
        model.addAttribute("editing", editing);
        model.addAttribute("projects", projectOptions());
        model.addAttribute("etlTasks", etlTaskOptions());
        model.addAttribute("etlBatches", batchOptions());
        model.addAttribute("etlWorkflows", workflowOptions());
        model.addAttribute("reportVariables", List.of("header", "period", "periodCode",
                "range", "summary", "facts", "time", "timeIso"));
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
        model.addAttribute("webhookConfigured", safeWebhookConfigured());
        model.addAttribute("emailConfigured", safeEmailConfigured());
        return "scheduled-report-form";
    }

    private List<Map<String, Object>> projectOptions() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (ProjectRepository.IdAndName p : projects.findAllIdAndName()) {
            out.add(option(p.getId(), p.getName()));
        }
        return out;
    }

    private List<Map<String, Object>> etlTaskOptions() {
        List<Map<String, Object>> out = new ArrayList<>();
        List<EtlTaskRepository.NameOption> options = etlTasks.findNameOptions();
        if (options != null) {
            for (EtlTaskRepository.NameOption t : options) {
                out.add(option(t.getId(), t.getName()));
            }
        }
        return out;
    }

    private List<Map<String, Object>> batchOptions() {
        List<Map<String, Object>> out = new ArrayList<>();
        List<EtlBatchRepository.NameOption> options = etlBatches.findNameOptions();
        if (options != null) {
            for (EtlBatchRepository.NameOption b : options) {
                out.add(option(b.getId(), b.getName()));
            }
        }
        return out;
    }

    private List<Map<String, Object>> workflowOptions() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (EtlWorkflow w : etlWorkflows.findAllByOrderByNameAsc()) {
            out.add(option(w.getId(), w.getName()));
        }
        return out;
    }

    private static Map<String, Object> option(Long id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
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

    private boolean safeWebhookConfigured() {
        try {
            return alertConfig.webhookUrlOrNull() != null;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private boolean safeEmailConfigured() {
        try {
            return alertConfig.emailSettingsOrNull() != null;
        } catch (RuntimeException e) {
            return false;
        }
    }
}
