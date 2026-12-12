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
 * <p>The event itself is the throttle: polling cycles without changes are suppressed
 * upstream (SyncTaskStore), and a finished run happens once. Failures stay with the alert
 * categories and are not duplicated here.
 */
@Component
@Slf4j
public class AlertCompletionNotifier {

    private final AlertConfigService configService;
    private final AlertNotifier notifier;
    private final AlertEmailNotifier emailNotifier;
    private final MessageSource messages;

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
            AlertConfig config = configService.load();
            if (!config.isEnabled() || !config.completionEventsOrEmpty().contains(kind)) {
                return;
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
