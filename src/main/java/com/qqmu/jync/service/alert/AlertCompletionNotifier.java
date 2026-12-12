package com.qqmu.jync.service.alert;

import java.time.Instant;
import java.time.ZoneId;
import java.util.Locale;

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
    /** entityType:entityId:kind -> last sent at (epoch ms); bounded by the entity count. */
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
            // the row read is not worth paying for events that are certainly dropped.
            String windowKey = event.entityType() + ":" + event.entityId() + ":" + kind.name();
            long now = System.currentTimeMillis();
            // Read first, write only when actually sending. Writing on every suppressed
            // event made the window slide: a project publishing every 2 s refreshed the
            // timestamp forever and never sent a second notice.
            Long previous = lastSent.get(windowKey);
            if (previous != null && now - previous < WINDOW_MS) {
                return;
            }
            AlertConfig config = configService.load();
            if (!config.isEnabled() || !config.completionEventsOrEmpty().contains(kind)) {
                return;
            }
            lastSent.put(windowKey, now);
            if (lastSent.size() > 512) {
                lastSent.entrySet().removeIf(e -> now - e.getValue() >= WINDOW_MS);
            }
            Locale locale = config.alertLocale();
            String category = messages.getMessage("openapi.event." + event.type(), null, locale);
            String object = (event.entityType() == null ? "-" : event.entityType())
                    + (event.entityId() == null ? "" : " #" + event.entityId());
            String detail = event.runId() == null ? ""
                    : messages.getMessage("alert.completion.run",
                            new Object[]{event.runId()}, locale);
            String custom = AlertMessageTemplates.render(config.getWebhookMessageTemplate(),
                    messages.getMessage("alert.kind.completion", null, locale),
                    category, event.entityType(), object, detail, Instant.now(),
                    ZoneId.systemDefault());
            String text = custom != null ? custom
                    : messages.getMessage("alert.webhook.completion",
                            new Object[]{category, object, detail}, locale);

            String url = configService.webhookUrlOrNull();
            if (url != null) {
                notifier.send(url, config.formatOrDefault(),
                        configService.webhookSignSecretOrNull(), text);
            }
            SmtpSettings email = configService.emailSettingsOrNull();
            if (email != null) {
                emailNotifier.send(email,
                        messages.getMessage("alert.email.completionSubject",
                                new Object[]{category}, locale),
                        text);
            }
        } catch (RuntimeException e) {
            // A notification failure must never travel back into the engine that finished
            // the run; the notifier already records its own delivery outcome.
            log.warn("Completion notification for event {} failed: {}", event.type(),
                    e.toString());
        }
    }
}
