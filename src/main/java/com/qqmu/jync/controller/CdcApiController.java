package com.qqmu.jync.controller;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.cdc.CdcNotHolderException;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcProbeResult;
import com.qqmu.jync.service.cdc.CdcRestartFailedException;
import com.qqmu.jync.service.cdc.SequenceAlignmentService;

import lombok.extern.slf4j.Slf4j;

/**
 * REST pair behind the CDC detail-page widgets (task book B7/C3): the on-demand readiness
 * probe and the one-click baseline rebuild.
 *
 * <p>Lives in {@code controller} rather than {@code controller.api} on purpose: the JSON
 * contract here is the task-book one — {@code {error:"<message key>"}} on 400 (409 for the
 * cross-node holder refusal), {@code {ok:true}} on success — not the api package's
 * {@code {success,message}} body that {@code ApiExceptionHandler} (basePackages =
 * controller.api) would otherwise produce. The controller catches
 * {@link IllegalArgumentException} and {@link CdcNotHolderException} itself and shapes the
 * error body.
 *
 * <p>Authorization follows the existing filter-chain conventions: POST under /api/** is
 * ADMIN-only with CSRF, so no extra role check here (same as ProjectApiController).
 */
@RestController
@RequestMapping("/api/projects")
@Slf4j
public class CdcApiController {

    /**
     * The fixed wording BinlogCdcProbe.checkServerId puts in a colliding SERVER_ID detail
     * ("source server_id N collides with the id Jync would present (N)"). The check can
     * also fail for a zero id or an unreadable variable — those are not conflicts, so the
     * conflict flag is derived from the failure PLUS this marker, per the Task 16 test
     * contract ("该项失败且 detail 指出与计划 id 相撞").
     */
    private static final String SERVER_ID_COLLISION_MARKER = "collides";

    private final CdcOperationsService operations;
    private final ProjectService projectService;
    private final SequenceAlignmentService sequenceAlignments;

    @Autowired(required = false)
    private MessageSource messageSource;

    public CdcApiController(CdcOperationsService operations, ProjectService projectService,
                            SequenceAlignmentService sequenceAlignments) {
        this.operations = operations;
        this.projectService = projectService;
        this.sequenceAlignments = sequenceAlignments;
    }

    /**
     * Aligns target PG/Kingbase sequences to the source's current values. This is the
     * pre-cutover helper for the fact that logical replication carries rows, not sequence
     * positions; it never runs on the hot apply path.
     */
    @PostMapping("/{id}/align-sequences")
    public ResponseEntity<Map<String, Object>> alignSequences(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        SequenceAlignmentService.Result result;
        try {
            result = sequenceAlignments.alignProject(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        return sequenceResponse(result, false);
    }

    /**
     * Explicit repair for an inflated target sequence: lowers targets to the source's
     * current sequence state. Only allowed while the project is stopped; the ordinary
     * align endpoint stays monotonic.
     */
    @PostMapping("/{id}/reset-sequences")
    public ResponseEntity<Map<String, Object>> resetSequences(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        SequenceAlignmentService.Result result;
        try {
            result = sequenceAlignments.resetProject(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        return sequenceResponse(result, true);
    }

    private ResponseEntity<Map<String, Object>> sequenceResponse(
            SequenceAlignmentService.Result result, boolean reset) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("success", true);
        body.put("message", reset ? "msg.cdc.sequenceReset.done"
                : "msg.cdc.sequenceAlign.done");
        body.put("summary", sequenceSummary(result, reset));
        body.put("aligned", result.aligned());
        body.put("lowered", result.lowered());
        body.put("alreadyCurrent", result.alreadyCurrent());
        body.put("skipped", result.skipped());
        body.put("failed", result.failed());
        if (!result.problems().isEmpty()) {
            body.put("details", result.problems());
        }
        if (result.failed() > 0) {
            body.put("toastKind", "warn");
        }
        return ResponseEntity.ok(body);
    }

    private String sequenceSummary(SequenceAlignmentService.Result result, boolean reset) {
        Locale locale = LocaleContextHolder.getLocale();
        if (!reset) {
            Object[] args = {result.aligned(), result.alreadyCurrent(), result.skipped(),
                    result.failed()};
            if (messageSource != null) {
                return messageSource.getMessage("msg.cdc.sequenceAlign.summary", args,
                        "aligned {0}, current {1}, skipped {2}, failed {3}", locale);
            }
            return MessageFormat.format(
                    "aligned {0}, current {1}, skipped {2}, failed {3}", args);
        }
        Object[] args = {result.lowered(), result.aligned(), result.alreadyCurrent(),
                result.skipped(), result.failed()};
        if (messageSource != null) {
            return messageSource.getMessage("msg.cdc.sequenceReset.summary", args,
                    "lowered {0}, aligned {1}, current {2}, skipped {3}, failed {4}", locale);
        }
        return MessageFormat.format(
                "lowered {0}, aligned {1}, current {2}, skipped {3}, failed {4}", args);
    }

    /**
     * Itemized B2 capability probe against the project's real source, with the planned
     * server id checked for collision (B7: know before the consumer ever connects).
     * Never throws for an unreachable source — that degrades to a failed VERSION check.
     */
    @GetMapping("/{id}/cdc-probe")
    public ResponseEntity<Map<String, Object>> probe(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        CdcProbeResult result;
        try {
            result = operations.probeProject(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("passed", result.passed());
        List<Map<String, Object>> checks = new ArrayList<>();
        for (CdcProbeResult.Check check : result.getChecks()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("name", check.getName());
            item.put("passed", check.isPassed());
            item.put("warning", check.isWarning());
            item.put("detail", check.getDetail());
            checks.add(item);
        }
        body.put("checks", checks);
        body.put("serverIdConflict", hasServerIdConflict(result));
        return ResponseEntity.ok(body);
    }

    /**
     * One-click recovery (B7): stop → drop position → clear cursors → lift the ERROR hat
     * → restart with a fresh full load. The success body carries {@code ok:true} per the
     * task-book contract, plus the {@code success}/{@code message} fields the shared
     * api-btn handler in app.js toasts and reloads on — one POST, both contracts served.
     *
     * <p>A cross-node refusal (final review FIX 1) becomes 409 rather than 400: the request
     * itself is well-formed, it merely conflicts with the lease another live node holds.
     * The service throws BEFORE any mutation, so a rejected rebaseline writes no trail rows.
     */
    @PostMapping("/{id}/cdc-rebaseline")
    public ResponseEntity<Map<String, Object>> rebaseline(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        boolean restarted;
        try {
            restarted = operations.rebaseline(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        } catch (CdcNotHolderException e) {
            return conflict(e);
        } catch (com.qqmu.jync.service.cdc.DmRlogAppendLogicException e) {
            return dmRlogConflict(e);
        } catch (CdcRestartFailedException e) {
            return unavailable(e);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("success", true);
        // A disabled task is reset, not restarted: say so instead of the running-task
        // "rebuilt" toast that would imply a baseline is loading right now.
        body.put("message", restarted ? "msg.cdc.rebaseline.done"
                : "msg.cdc.rebaseline.pending");
        return ResponseEntity.ok(body);
    }

    /**
     * Batch rebuild for PG/Kingbase CDC projects parked by a missing slot or a changed
     * source instance. Each project still goes through the same per-project rebaseline
     * (stop -> reset -> fresh baseline) and its own editable/lease checks; one failure
     * does not abort the rest, and the response reports the counts.
     */
    @PostMapping("/cdc-rebaseline-batch")
    public ResponseEntity<Map<String, Object>> rebaselineBatch() {
        List<Long> ids = operations.findPgSlotPurgeProjectIds();
        int restarted = 0;
        int reset = 0;
        List<Map<String, Object>> failures = new ArrayList<>();
        for (Long id : ids) {
            try {
                projectService.requireEditable(id, AccessGuard.current());
                boolean didRestart = operations.rebaseline(id);
                if (didRestart) {
                    restarted++;
                } else {
                    reset++;
                }
            } catch (RuntimeException e) {
                log.warn("Batch PG baseline rebuild failed for project {}: {}", id, e.getMessage());
                Map<String, Object> failure = new LinkedHashMap<>();
                failure.put("id", id);
                failure.put("error", String.valueOf(e.getMessage()));
                failures.add(failure);
            }
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", failures.isEmpty());
        body.put("success", true);
        body.put("total", ids.size());
        body.put("restarted", restarted);
        body.put("reset", reset);
        body.put("failed", failures.size());
        if (!failures.isEmpty()) {
            body.put("failures", failures);
            // Partial failure is still a completed request (the page must reload), but the
            // toast should not look like a full success.
            body.put("toastKind", "warn");
        }
        String key;
        Object[] args;
        if (ids.isEmpty()) {
            key = "msg.cdc.rebaseline.batchNone";
            args = new Object[] {0, 0, 0};
        } else if (failures.isEmpty()) {
            key = "msg.cdc.rebaseline.batchDone";
            args = new Object[] {restarted, reset, 0};
        } else {
            key = "msg.cdc.rebaseline.batchPartial";
            args = new Object[] {restarted, reset, failures.size()};
        }
        body.put("message", localized(key, args));
        return ResponseEntity.ok(body);
    }

    private String localized(String key, Object[] args) {
        Locale locale = LocaleContextHolder.getLocale();
        if (messageSource != null) {
            return messageSource.getMessage(key, args, key, locale);
        }
        return MessageFormat.format(key, args);
    }

    /**
     * Releases a stopped PG-family project's replication slot (and its baseline state).
     * The next start rebuilds the baseline; the UI only offers this for disabled tasks.
     * When the local reset succeeded but the source slot could not be confirmed dropped
     * (still active, unreachable, permission), answer with a warning toast instead of
     * claiming the slot is gone so the operator can retry or drop it by hand.
     */
    @PostMapping("/{id}/cdc-release-slot")
    public ResponseEntity<Map<String, Object>> releaseSlot(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        CdcOperationsService.PgSlotRelease outcome;
        try {
            outcome = operations.releaseSlot(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        } catch (CdcNotHolderException e) {
            return conflict(e);
        }
        boolean released = outcome == null || outcome.released();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("success", true);
        body.put("released", released);
        if (released) {
            body.put("message", "msg.cdc.slot.released");
        } else {
            body.put("message", "msg.cdc.slot.releasePending");
            body.put("toastKind", "warn");
            if (outcome.slotName() != null && !outcome.slotName().isBlank()) {
                body.put("summary", outcome.slotName());
            }
        }
        return ResponseEntity.ok(body);
    }

    /**
     * Repairs the table scope of an external baseline adopted before the scope was stored.
     * This only writes metadata; the source position and baseline flag stay untouched.
     */
    /** Re-runs the structural verification of an adopted external baseline. */
    @PostMapping("/{id}/cdc/verify-baseline")
    public ResponseEntity<Map<String, Object>> verifyExternalBaseline(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
            operations.reverifyExternalBaseline(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        } catch (IllegalStateException e) {
            return badRequest(new IllegalArgumentException(String.valueOf(e.getMessage())));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("success", true);
        body.put("message", "msg.cdc.verify.started");
        return ResponseEntity.ok(body);
    }

    @PostMapping("/{id}/cdc/backfill-external-scope")
    public ResponseEntity<Map<String, Object>> backfillExternalScope(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
            operations.backfillExternalBaselineScope(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        } catch (IllegalStateException e) {
            return badRequest(new IllegalArgumentException(String.valueOf(e.getMessage())));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("success", true);
        body.put("message", "msg.cdc.external.backfill.done");
        return ResponseEntity.ok(body);
    }

    @PostMapping("/{id}/cdc-resume-baseline")
    public ResponseEntity<Map<String, Object>> resumeBaseline(@PathVariable Long id) {
        try {
            projectService.requireEditable(id, AccessGuard.current());
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        }
        boolean restarted;
        try {
            restarted = operations.resumeBaseline(id);
        } catch (IllegalArgumentException e) {
            return badRequest(e);
        } catch (CdcNotHolderException e) {
            return conflict(e);
        } catch (com.qqmu.jync.service.cdc.DmRlogAppendLogicException e) {
            return dmRlogConflict(e);
        } catch (CdcRestartFailedException e) {
            return unavailable(e);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("success", true);
        body.put("message", restarted ? "msg.cdc.resume.done" : "msg.cdc.resume.pending");
        return ResponseEntity.ok(body);
    }

    private static boolean hasServerIdConflict(CdcProbeResult result) {
        for (CdcProbeResult.Check check : result.getChecks()) {
            if (CdcProbeResult.SERVER_ID.equals(check.getName()) && !check.isPassed()
                    && check.getDetail() != null
                    && check.getDetail().contains(SERVER_ID_COLLISION_MARKER)) {
                return true;
            }
        }
        return false;
    }

    private static ResponseEntity<Map<String, Object>> badRequest(IllegalArgumentException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", String.valueOf(e.getMessage()));
        // Same dual shape as the success body: {error} per contract, {success,message} so
        // the shared api-btn toast can localize the refusal without any new JS branch.
        body.put("success", false);
        body.put("message", String.valueOf(e.getMessage()));
        return ResponseEntity.badRequest().body(body);
    }

    /** 409 twin of {@link #badRequest}: same dual body shape, conflict status (FIX 1). */
    private static ResponseEntity<Map<String, Object>> conflict(CdcNotHolderException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", String.valueOf(e.getMessage()));
        body.put("success", false);
        body.put("message", String.valueOf(e.getMessage()));
        return ResponseEntity.status(HttpStatus.CONFLICT).body(body);
    }

    /**
     * 503 twin for a reset that committed but could not restart the consumer: the request
     * was not malformed and nothing conflicts — the dependency is momentarily unable to
     * serve. Same dual body shape so the shared api-btn toast localizes the key.
     */
    private static ResponseEntity<Map<String, Object>> unavailable(CdcRestartFailedException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", String.valueOf(e.getMessage()));
        body.put("success", false);
        body.put("message", String.valueOf(e.getMessage()));
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(body);
    }

    /** DM RLOG_APPEND_LOGIC refusal: the browser opens the fix-command dialog from code/current. */
    private static ResponseEntity<Map<String, Object>> dmRlogConflict(
            com.qqmu.jync.service.cdc.DmRlogAppendLogicException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", String.valueOf(e.getMessage()));
        body.put("success", false);
        body.put("message", String.valueOf(e.getMessage()));
        body.put("code", com.qqmu.jync.service.cdc.DmRlogAppendLogicException.CODE);
        body.put("current", e.currentValue());
        return ResponseEntity.status(HttpStatus.CONFLICT).body(body);
    }
}
