package com.qqmu.jync.service.alert;

import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.service.openapi.OpenApiEvent;
import com.qqmu.jync.util.DurationFormat;

import lombok.extern.slf4j.Slf4j;

/**
 * Human-channel "completed" notices. Listens on the Open API's run-lifecycle events (the
 * engines already publish one per finished baseline / ETL run / ETL batch / workflow run /
 * changed polling cycle), and forwards a success to the same chat/email channels the alerts
 * use — only when the matching box on the 完成通知 tab is ticked (default off).
 *
 * <p>Batch members and workflow TASK nodes publish their own ETL_RUN_FINISHED event for the
 * Open API, but a human gets one notice for the enclosing batch or workflow: the member/node
 * event is suppressed here so a 20-table batch does not produce 21 messages. Batch members are
 * identified by {@code data.batchRunId}; workflow nodes by {@code data.trigger=WORKFLOW}.
 *
 * <p>A changed polling cycle publishes PROJECT_RUN_FINISHED every couple of seconds on a
 * busy project, so the event alone is not a throttle. Each (entity, kind, run) gets at most
 * one notice per {@link #WINDOW_MS} window: without it the shared single-thread queue in
 * {@link AlertNotifier} would be flooded and real failure alerts would sit behind hundreds
 * of "completed" messages. Failures stay with the alert categories and are not duplicated
 * here.
 */
@Component
@Slf4j
public class AlertCompletionNotifier {

    /** One notice per (entity, kind, run) per window; polling cycles publish far more often. */
    static final long WINDOW_MS = 5 * 60_000L;

    private final AlertConfigService configService;
    private final AlertNotifier notifier;
    private final AlertEmailNotifier emailNotifier;
    private final MessageSource messages;

    /** Optional so the hand-built notifier test keeps its constructor. */
    @Autowired(required = false)
    private com.qqmu.jync.repository.ProjectRepository projectRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlTaskRepository etlTaskRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlBatchRepository etlBatchRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowRepository etlWorkflowRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.MigrationTaskRepository migrationTaskRepository;
    /** entityType:entityId:kind:runToken -> last sent at (epoch ms); old entries trimmed by age. */
    private final java.util.concurrent.ConcurrentHashMap<String, Long> lastSent =
            new java.util.concurrent.ConcurrentHashMap<>();

    public AlertCompletionNotifier(AlertConfigService configService, AlertNotifier notifier,
                                   AlertEmailNotifier emailNotifier, MessageSource messages) {
        this.configService = configService;
        this.notifier = notifier;
        this.emailNotifier = emailNotifier;
        this.messages = messages;
    }

    @EventListener
    public void on(OpenApiEvent event) {
        try {
            AlertCompletionKind kind = AlertCompletionKind.of(event.type());
            if (kind == null || !Boolean.TRUE.equals(event.success())) {
                return;
            }
            // A batch member belongs to the batch notice; a workflow TASK node belongs to the
            // workflow notice. Both events stay on the Open API, but a human channel would
            // otherwise receive one message per member/node plus the aggregate one.
            if (isSuppressedChild(kind, event)) {
                return;
            }
            // Dedupe first: a busy polling project publishes every couple of seconds, and
            // the row read is not worth paying for events that are certainly dropped. The
            // run id is part of the key: two distinct ETL/workflow runs of one task inside
            // five minutes are two notices, not one. Batch runs are identified by their
            // string batchRunId kept in data (OpenApiEvent.runId is numeric).
            String windowKey = event.entityType() + ":" + event.entityId() + ":"
                    + kind.name() + ":" + dedupeRunToken(kind, event);
            long now = System.currentTimeMillis();
            // Atomic reservation: get-then-put let two engine threads finishing the same
            // entity send the same notice twice. The lambda runs under the map's lock.
            boolean[] acquired = {false};
            lastSent.compute(windowKey, (k, previous) -> {
                if (previous != null && now - previous < WINDOW_MS) {
                    return previous;
                }
                acquired[0] = true;
                return now;
            });
            if (!acquired[0]) {
                return;
            }
            // Trim before the disabled-channel early return: completion notices are off by
            // default, and trimming only when a notice was actually sent let one entry per
            // finished run accumulate forever.
            if (lastSent.size() > 512) {
                lastSent.entrySet().removeIf(e -> now - e.getValue() >= WINDOW_MS);
            }
            AlertConfigService.Snapshot snapshot = configService.snapshot();
            AlertConfig config = snapshot.config();
            if (!config.isEnabled() || !config.completionEventsOrEmpty().contains(kind)) {
                // Keep the reservation: repeated events are suppressed for one window even
                // when the operator has this notice switched off.
                return;
            }
            Locale locale = config.alertLocale();
            // A short, human label ("基线完成", "ETL 完成") instead of the Open API's
            // developer-facing event name, and the entity's real name instead of "project #10".
            String category = messages.getMessage(completionLabelKey(kind), null, locale);
            String subject = entityName(event);
            String detail = detail(event, kind, locale);
            String projectId = "PROJECT".equalsIgnoreCase(event.entityType())
                    && event.entityId() != null ? String.valueOf(event.entityId()) : "";
            String custom = AlertMessageTemplates.render(config.getWebhookMessageTemplate(),
                    messages.getMessage("alert.kind.completion", null, locale),
                    "COMPLETION", category, kind.name(), "", projectId, subject, "", detail,
                    Instant.now(), ZoneId.systemDefault());
            String text = custom != null ? custom
                    : messages.getMessage("alert.webhook.completion",
                            new Object[]{category, subject, detail}, locale);

            // Each channel is resolved and queued independently: an unreadable webhook
            // credential (crypto key changed) must not prevent the working email channel
            // from receiving the same completion notice.
            try {
                String url = snapshot.webhookUrlOrNull();
                if (url != null) {
                    notifier.send(url, config.formatOrDefault(),
                            snapshot.webhookSignSecretOrNull(), text);
                }
            } catch (RuntimeException e) {
                log.warn("Completion webhook for {} {} skipped: {}", event.entityType(),
                        event.entityId(), e.toString());
            }
            try {
                SmtpSettings email = snapshot.emailSettingsOrNull();
                if (email != null) {
                    emailNotifier.send(email,
                            messages.getMessage("alert.email.completionSubject",
                                    new Object[]{category, subject}, locale),
                            text);
                }
            } catch (RuntimeException e) {
                log.warn("Completion email for {} {} skipped: {}", event.entityType(),
                        event.entityId(), e.toString());
            }
        } catch (RuntimeException e) {
            // A notification failure must never travel back into the engine that finished
            // the run; the notifier already records its own delivery outcome.
            log.warn("Completion notification for event {} failed: {}", event.type(),
                    e.toString());
        }
    }

    private static boolean isSuppressedChild(AlertCompletionKind kind, OpenApiEvent event) {
        if (kind == AlertCompletionKind.ETL_BATCH_RUN_FINISHED
                && "WORKFLOW".equalsIgnoreCase(text(event, "trigger"))) {
            return true;
        }
        if (kind != AlertCompletionKind.ETL_RUN_FINISHED) {
            return false;
        }
        String batchRunId = text(event, "batchRunId");
        return (batchRunId != null && !batchRunId.isBlank())
                || "WORKFLOW".equalsIgnoreCase(text(event, "trigger"));
    }

    private static String dedupeRunToken(AlertCompletionKind kind, OpenApiEvent event) {
        if (kind == AlertCompletionKind.ETL_BATCH_RUN_FINISHED) {
            String batchRunId = text(event, "batchRunId");
            if (batchRunId != null && !batchRunId.isBlank()) {
                return batchRunId;
            }
        }
        return event.runId() == null ? "-" : String.valueOf(event.runId());
    }

    private static String completionLabelKey(AlertCompletionKind kind) {
        return switch (kind) {
            case BASELINE_DONE -> "alert.completion.baselineDone";
            case ETL_RUN_FINISHED -> "alert.completion.etlRun";
            case ETL_BATCH_RUN_FINISHED -> "alert.completion.etlBatchRun";
            case WORKFLOW_RUN_FINISHED -> "alert.completion.workflowRun";
            case PROJECT_RUN_FINISHED -> "alert.completion.projectRun";
            case MIGRATION_RUN_FINISHED -> "alert.completion.migrationRun";
        };
    }

    /**
     * Builds the short human summary from the event's {@code data} map. Engines may add fields
     * over time; an absent field simply drops that clause instead of printing "null".
     */
    private String detail(OpenApiEvent event, AlertCompletionKind kind, Locale locale) {
        List<String> parts = new ArrayList<>();
        if (event.runId() != null) {
            parts.add(messages.getMessage("alert.completion.run",
                    new Object[]{event.runId()}, locale));
        }
        switch (kind) {
            case ETL_RUN_FINISHED -> addEtlSummary(parts, event, locale);
            case ETL_BATCH_RUN_FINISHED -> addBatchSummary(parts, event, locale);
            case PROJECT_RUN_FINISHED -> addProjectSummary(parts, event, locale);
            case WORKFLOW_RUN_FINISHED -> addWorkflowSummary(parts, event, locale);
            case MIGRATION_RUN_FINISHED -> addMigrationSummary(parts, event, locale);
            case BASELINE_DONE -> addBaselineSummary(parts, event, locale);
        }
        if (parts.isEmpty()) {
            return "";
        }
        String separator = "zh".equals(locale.getLanguage()) ? "；" : "; ";
        return messages.getMessage("alert.completion.detail",
                new Object[]{String.join(separator, parts)}, locale);
    }

    private void addEtlSummary(List<String> parts, OpenApiEvent event, Locale locale) {
        Long read = number(event, "rowsRead");
        Long written = number(event, "rowsWritten");
        if (read == null || written == null) {
            return;
        }
        String trigger = triggerLabel(text(event, "trigger"), locale);
        if (trigger != null) {
            parts.add(messages.getMessage("alert.completion.etlSummaryWithTrigger",
                    new Object[]{trigger, read, written}, locale));
        } else {
            parts.add(messages.getMessage("alert.completion.etlSummary",
                    new Object[]{read, written}, locale));
        }
    }

    private void addBatchSummary(List<String> parts, OpenApiEvent event, Locale locale) {
        Long members = number(event, "members");
        Long ok = number(event, "ok");
        Long read = number(event, "rowsRead");
        Long written = number(event, "rowsWritten");
        if (members == null || ok == null || read == null || written == null) {
            return;
        }
        long failed = valueOrZero(number(event, "failed"));
        long skipped = valueOrZero(number(event, "skipped"));
        parts.add(messages.getMessage("alert.completion.batchSummary",
                new Object[]{ok, members, failed, skipped, read, written}, locale));
    }

    private void addProjectSummary(List<String> parts, OpenApiEvent event, Locale locale) {
        Long inserted = number(event, "rowsInserted");
        Long deleted = number(event, "rowsDeleted");
        if (inserted == null && deleted == null) {
            return;
        }
        parts.add(messages.getMessage("alert.completion.projectSummary",
                new Object[]{valueOrZero(inserted), valueOrZero(deleted)}, locale));
    }

    private void addWorkflowSummary(List<String> parts, OpenApiEvent event, Locale locale) {
        Long nodes = number(event, "nodes");
        if (nodes == null) {
            return;
        }
        Long succeeded = number(event, "succeededNodes");
        long failed = valueOrZero(number(event, "failedNodes"));
        long okNodes = succeeded != null ? Math.max(0L, succeeded)
                : Math.max(0L, nodes - failed);
        Long durationMs = number(event, "durationMs");
        if (durationMs != null) {
            parts.add(messages.getMessage("alert.completion.workflowSummary",
                    new Object[]{okNodes,
                            DurationFormat.formatAdaptive(Math.max(0L, durationMs))}, locale));
        } else {
            parts.add(messages.getMessage("alert.completion.workflowSummaryNoDuration",
                    new Object[]{okNodes}, locale));
        }
    }

    private void addMigrationSummary(List<String> parts, OpenApiEvent event, Locale locale) {
        Long total = number(event, "indicesTotal");
        Long succeeded = number(event, "indicesSucceeded");
        Long read = number(event, "documentsRead");
        Long written = number(event, "documentsWritten");
        if (total == null || succeeded == null || read == null || written == null) {
            return;
        }
        parts.add(messages.getMessage("alert.completion.migrationSummary",
                new Object[]{succeeded, total, read, written}, locale));
    }

    private void addBaselineSummary(List<String> parts, OpenApiEvent event, Locale locale) {
        Long tableCount = number(event, "tableCount");
        if (tableCount != null) {
            parts.add(messages.getMessage("alert.completion.baselineSummary",
                    new Object[]{tableCount}, locale));
        }
    }

    private String triggerLabel(String trigger, Locale locale) {
        if (trigger == null || trigger.isBlank()) {
            return null;
        }
        String key = "etl.run.trigger." + trigger.trim().toUpperCase(Locale.ROOT);
        try {
            String label = messages.getMessage(key, null, locale);
            return label == null || label.equals(key) ? null : label;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static long valueOrZero(Long value) {
        return value == null ? 0L : value;
    }

    private static String text(OpenApiEvent event, String key) {
        Map<String, Object> data = event.data();
        if (data == null) {
            return null;
        }
        Object value = data.get(key);
        return value == null ? null : String.valueOf(value);
    }

    private static Long number(OpenApiEvent event, String key) {
        Map<String, Object> data = event.data();
        if (data == null) {
            return null;
        }
        Object value = data.get(key);
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof String text && !text.isBlank()) {
            try {
                return Long.parseLong(text.trim());
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    /**
     * The project/task/batch/workflow's own name, or a readable fallback when it was deleted
     * or the lookup is unavailable. The Open API event only carries the entity type and id.
     */
    private String entityName(OpenApiEvent event) {
        String type = event.entityType();
        Long id = event.entityId();
        String fallback = (type == null ? "-" : type) + (id == null ? "" : " #" + id);
        if (id == null) {
            return fallback;
        }
        try {
            if ("project".equals(type) && projectRepository != null) {
                return projectRepository.findById(id)
                        .map(com.qqmu.jync.model.Project::getName).orElse(fallback);
            }
            if ("etl-task".equals(type) && etlTaskRepository != null) {
                return etlTaskRepository.findById(id)
                        .map(com.qqmu.jync.model.EtlTask::getName).orElse(fallback);
            }
            if ("etl-batch".equals(type) && etlBatchRepository != null) {
                return etlBatchRepository.findById(id)
                        .map(com.qqmu.jync.model.EtlBatch::getName).orElse(fallback);
            }
            if ("workflow".equals(type) && etlWorkflowRepository != null) {
                return etlWorkflowRepository.findById(id)
                        .map(com.qqmu.jync.model.EtlWorkflow::getName).orElse(fallback);
            }
            if ("migration-task".equals(type) && migrationTaskRepository != null) {
                return migrationTaskRepository.findById(id)
                        .map(com.qqmu.jync.model.MigrationTask::getName).orElse(fallback);
            }
        } catch (RuntimeException e) {
            log.debug("Could not resolve the name of {} #{}: {}", type, id, e.toString());
        }
        return fallback;
    }
}
