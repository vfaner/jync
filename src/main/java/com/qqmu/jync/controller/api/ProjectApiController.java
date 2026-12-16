package com.qqmu.jync.controller.api;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.task.SyncTaskRunner;

import lombok.extern.slf4j.Slf4j;

/** REST endpoints backing the project control buttons. */
@RestController
@RequestMapping("/api/projects")
@Slf4j
public class ProjectApiController {

    private final ProjectService projectService;

    /** Optional so MVC slice tests without the service component keep the raw summary. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.ChangeLogDetailsLocalizer changeLogDetailsLocalizer;

    public ProjectApiController(ProjectService projectService) {
        this.projectService = projectService;
    }

    /** Enables the project and begins polling. */
    @PostMapping("/{id}/start")
    public ResponseEntity<Map<String, Object>> start(@PathVariable Long id) {
        projectService.start(id, AccessGuard.current());
        return ResponseEntity.ok(ok("msg.sync.started"));
    }

    /** Disables the project and removes its schedule. */
    @PostMapping("/{id}/stop")
    public ResponseEntity<Map<String, Object>> stop(@PathVariable Long id) {
        projectService.stop(id, AccessGuard.current());
        return ResponseEntity.ok(ok("msg.sync.stopped"));
    }

    /**
     * Runs one cycle immediately.
     *
     * <p>Contends for the same lock as the scheduler. A request that arrives mid-cycle is not
     * an error: it comes back as a queued rerun, which the runner serves once the in-flight
     * cycle releases the lock.
     */
    @PostMapping("/{id}/sync-now")
    public ResponseEntity<Map<String, Object>> syncNow(@PathVariable Long id) {
        SyncTaskRunner.Outcome outcome = projectService.syncNow(id, AccessGuard.current());
        switch (outcome.kind()) {
            case QUEUED: {
                // Accepted, not executed: amber rather than green or red, and no reload —
                // the page would refresh while the cycle the click queued behind is running.
                Map<String, Object> body = ok("msg.sync.rerun.queued");
                body.put("toastKind", "warn");
                body.put("noReload", true);
                return ResponseEntity.ok(body);
            }
            case NO_PROJECT:
                return ResponseEntity.notFound().build();
            default:
                break;
        }
        SyncResult result = outcome.result().orElseGet(SyncResult::new);
        Map<String, Object> body = ok(result.isStopped() ? "msg.sync.stopped"
                : result.isDeferred() ? "msg.sync.deferred"
                : result.isSuccess() ? "msg.sync.completed" : "msg.sync.completed.errors");
        if (result.isStopped() || result.isDeferred()) {
            // Neither a success nor a failure: yellow instead of green or red, and no
            // summary/errors — the sentence is the whole story for a stopped or deferred
            // round, and "明细见变更日志" points at nothing to fix.
            body.put("toastKind", "warn");
        } else {
            String summary = result.summary();
            if (changeLogDetailsLocalizer != null) {
                summary = changeLogDetailsLocalizer.localize(summary);
            }
            body.put("summary", summary);
            body.put("errors", result.getErrors());
        }
        body.put("structureChanges", result.getStructureChanges());
        body.put("rowsInserted", result.getRowsInserted());
        body.put("rowsUpdated", result.getRowsUpdated());
        body.put("rowsDeleted", result.getRowsDeleted());
        body.put("tablesProcessed", result.getTablesProcessed());
        body.put("durationMs", result.getDurationMs());
        if (changeLogDetailsLocalizer != null) {
            body.put("skippedTables", result.getSkippedTables().stream()
                    .map(skip -> new SyncResult.SkippedTable(skip.table(),
                            changeLogDetailsLocalizer.localize(skip.reason())))
                    .toList());
        } else {
            body.put("skippedTables", result.getSkippedTables());
        }
        body.put("success", result.isSuccess());
        return ResponseEntity.ok(body);
    }

    /** Clears all cursors and snapshots so the next run performs a full reload. */
    @PostMapping("/{id}/reset")
    public ResponseEntity<Map<String, Object>> reset(@PathVariable Long id) {
        projectService.resetProgress(id, AccessGuard.current());
        return ResponseEntity.ok(ok("msg.progress.reset"));
    }

    /**
     * Admin override: drops the project's sync lease whoever holds it.
     *
     * <p>The filter chain admits ADMIN and OPS; ownership is checked in ProjectService. The
     * action is audited in the change log by the service.
     */
    @PostMapping("/{id}/force-unlock")
    public ResponseEntity<Map<String, Object>> forceUnlock(@PathVariable Long id) {
        projectService.forceUnlock(id, AccessGuard.current());
        Map<String, Object> body = ok("msg.lock.forced");
        // A forced unlock can stop a live cycle; reload so the badge and buttons reflect it.
        body.put("toastKind", "warn");
        return ResponseEntity.ok(body);
    }

    /**
     * Saves the project-level ordered cursor-column preference used by polling.
     *
     * <p>No source tables are inspected here: resolution happens per table at sync time, so
     * a large project can save the setting without 700 metadata round trips. A stopped
     * project is required, and log-CDC projects are refused because they do not use cursor
     * columns at all.
     */
    @PostMapping("/{id}/cursor-priority")
    public ResponseEntity<Map<String, Object>> saveCursorPriority(
            @PathVariable Long id,
            @RequestParam(name = "cursorColumnPriority", required = false)
            List<String> cursorColumnPriority) {
        try {
            projectService.saveCursorPriority(id, cursorColumnPriority, AccessGuard.current());
            return ResponseEntity.ok(ok("msg.cursor.priority.saved"));
        } catch (IllegalArgumentException | IllegalStateException e) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("success", false);
            body.put("message", e.getMessage());
            return ResponseEntity.ok(body);
        }
    }

    /** Columns of a source table that could serve as a cursor. */
    @GetMapping("/{id}/cursor-candidates")
    public ResponseEntity<Map<String, Object>> cursorCandidates(@PathVariable Long id,
                                                                @RequestParam String table) {
        projectService.requireEditable(id, AccessGuard.current());
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", true);
        body.put("columns", projectService.listCursorCandidates(id, table));
        return ResponseEntity.ok(body);
    }

    /** Every column of a source table, for pickers such as column cleansing. */
    @GetMapping("/{id}/columns")
    public ResponseEntity<Map<String, Object>> tableColumns(@PathVariable Long id,
                                                            @RequestParam String table) {
        projectService.requireEditable(id, AccessGuard.current());
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", true);
        body.put("columns", projectService.listTableColumns(id, table));
        return ResponseEntity.ok(body);
    }

    private Map<String, Object> ok(String messageKey) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", true);
        body.put("message", messageKey);
        return body;
    }
}
