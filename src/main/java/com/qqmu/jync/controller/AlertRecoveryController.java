package com.qqmu.jync.controller;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;

import com.qqmu.jync.dto.Pager;
import com.qqmu.jync.model.AlertCategory;
import com.qqmu.jync.model.AlertRecovery;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.alert.AlertRecoveryService;

/** Admin-readable history of recovered alert conditions. */
@Controller
@RequestMapping("/alert-recoveries")
public class AlertRecoveryController {

    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final AlertRecoveryService recoveries;
    private final ProjectRepository projects;
    private final MessageSource messages;

    public AlertRecoveryController(AlertRecoveryService recoveries,
                                   ProjectRepository projects,
                                   MessageSource messages) {
        this.recoveries = recoveries;
        this.projects = projects;
        this.messages = messages;
    }

    @GetMapping
    public String list(@RequestParam(value = "page", required = false) Integer page,
                       @RequestParam(value = "size", required = false) Integer size,
                       @RequestParam(value = "spanL", required = false) Integer spanL,
                       @RequestParam(value = "spanR", required = false) Integer spanR,
                       Model model) {
        Locale locale = LocaleContextHolder.getLocale();
        int requestedSize = size != null && Pager.SIZES.contains(size)
                ? size : Pager.DEFAULT_SIZE;
        int requestedPage = page == null ? 1 : Math.max(1, page);
        Page<AlertRecovery> data = recoveries.page(
                PageRequest.of(requestedPage - 1, requestedSize));
        Pager pager = Pager.of(data.getNumber() + 1, data.getSize(),
                data.getTotalElements(), spanL, spanR);
        if (pager.getPage() - 1 != data.getNumber()) {
            data = recoveries.page(PageRequest.of(pager.getPage() - 1, pager.getSize()));
        }
        Map<Long, String> projectNames = new LinkedHashMap<>();
        boolean needsProjects = data.getContent().stream()
                .anyMatch(r -> r.getProjectId() != null && r.getProjectId() > 0);
        if (needsProjects) {
            projects.findAllIdAndName().forEach(p -> projectNames.put(p.getId(), p.getName()));
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        for (AlertRecovery recovery : data.getContent()) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("recoveredAt", TIME.format((recovery.getRecoveredAt() == null
                    ? Instant.now() : recovery.getRecoveredAt()).atZone(ZoneId.systemDefault())));
            row.put("category", categoryLabel(recovery.getCategory(), locale));
            row.put("subject", recovery.getSubject() == null ? "" : recovery.getSubject());
            row.put("object", recovery.getObjectKey() == null ? "" : recovery.getObjectKey());
            Long projectId = recovery.getProjectId();
            row.put("project", projectId == null || projectId <= 0 ? ""
                    : projectNames.getOrDefault(projectId, "#" + projectId));
            rows.add(row);
        }
        model.addAttribute("rows", rows);
        model.addAttribute("pager", pager);
        return "alert-recoveries";
    }

    private String categoryLabel(String code, Locale locale) {
        if (code == null || code.isBlank()) {
            return "";
        }
        try {
            AlertCategory category = AlertCategory.valueOf(code);
            return messages.getMessage(category.messageKey(), null, code, locale);
        } catch (RuntimeException e) {
            return code;
        }
    }
}
