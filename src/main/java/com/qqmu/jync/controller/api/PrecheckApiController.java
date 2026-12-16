package com.qqmu.jync.controller.api;

import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.dto.PrecheckReport;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.sync.SyncPrecheckService;

/**
 * A read-only rehearsal of the next sync cycle, used by the detail page.
 *
 * <p>It opens both configured connections and reads metadata, so the route is admin-only
 * (see SecurityConfig). Findings are the response body, not an HTTP error: a report with
 * ERROR checks is still a successful precheck.
 */
@RestController
@RequestMapping("/api/projects")
public class PrecheckApiController {

    private final SyncPrecheckService precheckService;
    private final ProjectService projectService;

    /** Optional so MVC slice tests without the component keep raw detail text. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.ChangeLogDetailsLocalizer changeLogDetailsLocalizer;

    public PrecheckApiController(SyncPrecheckService precheckService,
                                 ProjectService projectService) {
        this.precheckService = precheckService;
        this.projectService = projectService;
    }

    @GetMapping("/{id}/precheck")
    public ResponseEntity<Map<String, Object>> precheck(@PathVariable Long id) {
        projectService.requireEditable(id, AccessGuard.current());
        PrecheckReport report = precheckService.precheck(id);
        if (changeLogDetailsLocalizer != null && report != null && report.checks() != null) {
            java.util.List<PrecheckReport.Check> localized = report.checks().stream()
                    .map(check -> new PrecheckReport.Check(check.code(), check.severity(),
                            check.objectType(), check.objectName(), check.messageKey(),
                            check.detail() == null ? null
                                    : changeLogDetailsLocalizer.localize(check.detail())))
                    .toList();
            report = new PrecheckReport(report.projectId(), report.projectName(),
                    report.checkedAt(), report.elapsedMs(), localized);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", true);
        body.put("precheck", report);
        return ResponseEntity.ok(body);
    }
}
