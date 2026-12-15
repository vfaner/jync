package com.qqmu.jync.service.alert;

import java.time.Instant;
import java.time.ZoneId;
import java.util.Locale;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.service.openapi.OpenApiEvent;

import lombok.extern.slf4j.Slf4j;

/**
 * Human-channel "completed" notices. Listens on the Open API's run-lifecycle events (the
 * engines already publish one per finished baseline / ETL run / workflow run / changed
 * polling cycle), and forwards a success to the same chat/email channels the alerts use —
 * only when the matching box on the 完成通知 tab is ticked (default off).
 *
 * <p>A changed polling cycle publishes PROJECT_RUN_FINISHED every couple of seconds on a
 * busy project, so the event alone is not a throttle. Each (entity, kind) pair gets at most
 * one notice per {@link #WINDOW_MS} window: without it the shared single-thread queue in
 * {@link AlertNotifier} would be flooded and real failure alerts would sit behind hundreds
 * of "completed" messages. Failures stay with the alert categories and are not duplicated
 * here.
 */
@Component
@Slf4j
public class AlertCompletionNotifier {

    /** One notice per (entity, kind) per window; polling cycles publish far more often. */
    static final long WINDOW_MS = 5 * 60_000L;

    private final AlertConfigService configService;
    private final AlertNotifier notifier;
    private final AlertEmailNotifier emailNotifier;
    private final MessageSource messages;

    /** Optional so the hand-built notifier test keeps its constructor. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.ProjectRepository projectRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlTaskRepository etlTaskRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowRepository etlWorkflowRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.MigrationTaskRepository migrationTaskRepository;
    /** entityType:entityId:kind:runId -> last sent at (epoch ms); old entries trimmed by age. */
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
            // Dedupe first: a busy polling project publishes every couple of seconds, and
            // the row read is not worth paying for events that are certainly dropped. The
            // run id is part of the key: two distinct ETL/workflow runs of one task inside
            // five minutes are two notices, not one.
            String windowKey = event.entityType() + ":" + event.entityId() + ":"
                    + kind.name() + ":" + (event.runId() == null ? "-" : event.runId());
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
            AlertConfig config = configService.load();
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
            String detail = event.runId() == null ? ""
                    : messages.getMessage("alert.completion.run",
                            new Object[]{event.runId()}, locale);
            String custom = AlertMessageTemplates.render(config.getWebhookMessageTemplate(),
                    messages.getMessage("alert.kind.completion", null, locale),
                    category, subject, "", detail, Instant.now(), ZoneId.systemDefault());
            String text = custom != null ? custom
                    : messages.getMessage("alert.webhook.completion",
                            new Object[]{category, subject, detail}, locale);

            // Each channel is resolved and queued independently: an unreadable webhook
            // credential (crypto key changed) must not prevent the working email channel
            // from receiving the same completion notice.
            try {
                String url = configService.webhookUrlOrNull();
                if (url != null) {
                    notifier.send(url, config.formatOrDefault(),
                            configService.webhookSignSecretOrNull(), text);
                }
            } catch (RuntimeException e) {
                log.warn("Completion webhook for {} {} skipped: {}", event.entityType(),
                        event.entityId(), e.toString());
            }
            try {
                SmtpSettings email = configService.emailSettingsOrNull();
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

    private static String completionLabelKey(AlertCompletionKind kind) {
        return switch (kind) {
            case BASELINE_DONE -> "alert.completion.baselineDone";
            case ETL_RUN_FINISHED -> "alert.completion.etlRun";
            case WORKFLOW_RUN_FINISHED -> "alert.completion.workflowRun";
            case PROJECT_RUN_FINISHED -> "alert.completion.projectRun";
            case MIGRATION_RUN_FINISHED -> "alert.completion.migrationRun";
        };
    }

    /**
     * The project/task/workflow's own name, or a readable fallback when it was deleted or the
     * lookup is unavailable. The Open API event only carries the entity type and id.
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
