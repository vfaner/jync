package com.qqmu.jync.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.metrics.MetricsQueryService;
import com.qqmu.jync.service.metrics.MetricsRange;
import com.qqmu.jync.service.metrics.ProjectMetricsView;

/**
 * The task performance page: throughput, lag and failures for one project.
 *
 * <p>Both roles may open the page — a viewer watching a sync is exactly who needs the
 * throughput numbers. The JVM's own CPU, heap and GC used to be here as well; they describe
 * the whole server rather than this task, so they now live on the dashboard's admin-only
 * process card and never travel through this endpoint.
 */
@Controller
@RequestMapping("/projects/{id}")
public class ProjectPerformanceController {

    private final ProjectService projectService;
    private final DatabaseConfigService databaseConfigService;
    private final MetricsQueryService metricsQueryService;

    public ProjectPerformanceController(ProjectService projectService,
                                        DatabaseConfigService databaseConfigService,
                                        MetricsQueryService metricsQueryService) {
        this.projectService = projectService;
        this.databaseConfigService = databaseConfigService;
        this.metricsQueryService = metricsQueryService;
    }

    @GetMapping("/performance")
    public String page(@PathVariable Long id,
                       @RequestParam(required = false) String range,
                       Model model, RedirectAttributes flash) {
        Project project = projectService.findById(id).orElse(null);
        if (project == null) {
            flash.addFlashAttribute("error", "error.project.not.found");
            return "redirect:/projects";
        }
        AccessGuard.current().requireEditable(project.getOwnerUsername());
        model.addAttribute("project", project);
        model.addAttribute("metricsRange", MetricsRange.parse(range).key());
        // Both ends of the pipeline, so the header says which databases these numbers describe.
        model.addAttribute("sourceConnection", connection(project.getSourceDbId()));
        model.addAttribute("targetConnection", connection(project.getTargetDbId()));
        return "project-performance";
    }

    /**
     * The chart data behind the page, polled every few seconds.
     *
     * <p>A missing project answers 404 rather than an empty chart: an empty chart on a
     * deleted project reads as "no traffic", which is the opposite of the truth.
     */
    @GetMapping("/metrics")
    @ResponseBody
    public ResponseEntity<ProjectMetricsView> metrics(@PathVariable Long id,
                                                      @RequestParam(required = false) String range) {
        // Scalars only: this endpoint is polled every few seconds and the entity would load
        // the project's sync_config LOB each time.
        com.qqmu.jync.repository.ProjectRepository.Access access =
                projectService.findAccess(id).orElse(null);
        if (access == null) {
            return ResponseEntity.notFound().build();
        }
        AccessGuard.current().requireEditable(access.getOwnerUsername());
        ProjectMetricsView view = metricsQueryService.project(id, MetricsRange.parse(range));
        // 与列表/详情同一条口径：ERROR 帽优先，否则 enabled ? RUNNING : STOPPED。不读采样里
        // 残留的 task.status RUNNING——干净停机后采样停更，最后一条仍是 RUNNING，会误显"正在运行"。
        SyncTask task = projectService.findTask(id).orElse(null);
        boolean err = task != null && task.getStatus() == TaskStatus.ERROR;
        String status = err ? TaskStatus.ERROR.name()
                : (Boolean.TRUE.equals(access.getEnabled())
                        ? TaskStatus.RUNNING.name() : TaskStatus.STOPPED.name());
        return ResponseEntity.ok(new ProjectMetricsView(view.lastSample(), status,
                view.series(), view.current(), view.changeShare(), view.hotObjects()));
    }

    private DatabaseConfig connection(Long connectionId) {
        return connectionId == null ? null : databaseConfigService.findById(connectionId).orElse(null);
    }

}
