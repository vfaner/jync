package com.qqmu.jync.service.alert;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.qqmu.jync.model.AlertCategory;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertState;
import com.qqmu.jync.repository.AlertStateRepository;

import lombok.extern.slf4j.Slf4j;

/**
 * Compares the collector's current faults with {@code alert_state} and decides what to send.
 *
 * <p>A condition that starts is announced once, repeated after the configured cooldown while it
 * lasts, and answered with a recovery message when it clears. An event category (data drift) is
 * announced once per distinct event and has no recovery.
 *
 * <p>States live in the database, but a shared row is not enough to stop two nodes from both
 * sending: both read the same values before either writes. Every announcement therefore goes
 * through a conditional update on the row (see {@link AlertStateRepository}), and a node that
 * loses that update stays quiet. The insert path relies on the unique key for the same reason.
 *
 * <p>Every failure is contained: the scheduled run must survive a collector exception, an
 * undecryptable URL or a single unsaveable row.
 */
@Service
@Slf4j
public class AlertEvaluator {

    private final AlertConfigService configService;
    private final AlertSignalCollector collector;
    private final AlertNotifier notifier;
    private final AlertEmailNotifier emailNotifier;
    private final AlertStateRepository stateRepository;
    private final MessageSource messages;
    private final Clock clock;

    /** The delivery targets resolved once per round; either may be null, both null means "stay quiet". */
    record Channels(String webhookUrl, String webhookSignSecret, SmtpSettings email) {
        boolean isEmpty() {
            return webhookUrl == null && email == null;
        }
    }

    /** Spring wires the wall clock; the test seam pins it. */
    @Autowired
    public AlertEvaluator(AlertConfigService configService,
                          AlertSignalCollector collector,
                          AlertNotifier notifier,
                          AlertEmailNotifier emailNotifier,
                          AlertStateRepository stateRepository,
                          MessageSource messages) {
        this(configService, collector, notifier, emailNotifier, stateRepository, messages,
                Clock.systemUTC());
    }

    AlertEvaluator(AlertConfigService configService,
                   AlertSignalCollector collector,
                   AlertNotifier notifier,
                   AlertEmailNotifier emailNotifier,
                   AlertStateRepository stateRepository,
                   MessageSource messages,
                   Clock clock) {
        this.configService = configService;
        this.collector = collector;
        this.notifier = notifier;
        this.emailNotifier = emailNotifier;
        this.stateRepository = stateRepository;
        this.messages = messages;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${sync.alert.evaluate-interval-ms:60000}",
            initialDelayString = "${sync.alert.initial-delay-ms:45000}")
    public void evaluate() {
        AlertConfig config;
        AlertConfigService.Snapshot snapshot;
        try {
            snapshot = configService.snapshot();
            config = snapshot.config();
            if (!config.isEnabled()) {
                // Notifications are off: stop tracking condition faults instead of keeping
                // rows that would later produce a recovery for a message nobody received.
                // Re-enabling starts a fresh announcement if the fault is still present.
                clearActiveConditions();
                return;
            }
        } catch (RuntimeException e) {
            log.warn("Alert settings could not be read: {}", e.toString());
            return;
        }
        // Each channel is resolved on its own: a secret stored under a foreign crypto key
        // disables just that channel, not the other one that still works. Only decrypt the
        // webhook signing secret when a webhook URL exists (email-only setups skip it).
        String webhookUrl = webhookUrlOrNull(snapshot);
        String webhookSignSecret = webhookUrl == null ? null
                : snapshot.webhookSignSecretOrNull();
        Channels channels = new Channels(webhookUrl, webhookSignSecret,
                emailSettingsOrNull(snapshot));
        if (channels.isEmpty()) {
            return;
        }

        List<AlertEvent> events;
        try {
            // Scheduler threads carry no request locale: the configured alert language decides
            // how the message text reads, including the health verdicts collected here.
            events = collector.collect(config.alertLocale());
        } catch (RuntimeException e) {
            // One broken signal source must not silence every other alert this minute.
            log.warn("Alert signal collection failed: {}", e.toString());
            return;
        }

        Instant now = clock.instant();
        Set<AlertCategory> enabled = config.enabledCategorySet();
        Map<String, AlertEvent> current = new LinkedHashMap<>();
        for (AlertEvent event : events) {
            if (event != null && enabled.contains(event.category())) {
                current.put(event.dedupKey(), event);
            }
        }

        Map<String, AlertState> states = new LinkedHashMap<>();
        for (AlertState state : stateRepository.findAll()) {
            states.put(key(state), state);
        }

        for (AlertEvent event : current.values()) {
            try {
                AlertState state = states.get(event.dedupKey());
                if (state == null) {
                    state = stateRepository.findByCategoryAndProjectIdAndObjectKey(
                                    event.category(), event.projectId(), event.object())
                            .orElse(null);
                }
                if (state == null) {
                    announceNew(event, config, channels, now);
                } else {
                    handleActive(event, state, config, channels, now);
                }
            } catch (RuntimeException e) {
                log.warn("Alert state for {} could not be updated: {}",
                        event.dedupKey(), e.toString());
            }
        }

        for (AlertState state : states.values()) {
            if (!state.isActive() || current.containsKey(key(state))) {
                continue;
            }
            try {
                clearance(state, enabled, channels, config, now);
            } catch (RuntimeException e) {
                log.warn("Alert state {} could not be cleared: {}", key(state), e.toString());
            }
        }

        try {
            stateRepository.deleteInactive();
        } catch (RuntimeException e) {
            // Housekeeping only: the next run tries again, and no alert depends on it.
            log.debug("Cleared alert states could not be pruned: {}", e.toString());
        }
    }

    private String webhookUrlOrNull(AlertConfigService.Snapshot snapshot) {
        try {
            return snapshot.webhookUrlOrNull();
        } catch (RuntimeException e) {
            log.warn("Stored webhook URL cannot be read; the webhook channel is off: {}",
                    e.toString());
            return null;
        }
    }

    private SmtpSettings emailSettingsOrNull(AlertConfigService.Snapshot snapshot) {
        try {
            return snapshot.emailSettingsOrNull();
        } catch (RuntimeException e) {
            log.warn("Stored SMTP password cannot be read; the email channel is off: {}",
                    e.toString());
            return null;
        }
    }

    /**
     * The first announcement of a fault. The insert is the claim: the unique key lets exactly
     * one node through, and the loser's save fails — it must not send.
     */
    private void announceNew(AlertEvent event, AlertConfig config, Channels channels, Instant now) {
        AlertState state = new AlertState();
        state.setCategory(event.category());
        state.setProjectId(event.projectId());
        state.setObjectKey(event.object());
        state.setSubject(event.subject());
        state.setActive(true);
        state.setFirstSeenAt(now);
        state.setLastNotifiedAt(now);
        if (event.category().isEvent()) {
            state.setLastEventAt(event.occurredAt());
        }
        if (!save(state)) {
            return;
        }
        Locale locale = config.alertLocale();
        String messageText = message(event, config, locale, now);
        dispatch(config, channels, messageText, alertEmailSubject(event, locale));
    }

    /**
     * Hands one announcement to every configured channel. Each channel is fire-and-forget in
     * its own notifier; one being down never keeps the other from receiving the alert.
     */
    private void dispatch(AlertConfig config, Channels channels, String text,
                          String emailSubject) {
        if (channels.webhookUrl() != null) {
            notifier.send(channels.webhookUrl(), config.formatOrDefault(),
                    channels.webhookSignSecret(), text);
        }
        if (channels.email() != null) {
            emailNotifier.send(channels.email(), emailSubject, text);
        }
    }

    private void handleActive(AlertEvent event, AlertState state, AlertConfig config,
                              Channels channels, Instant now) {
        Locale locale = config.alertLocale();
        if (!state.isActive()) {
            boolean eventCategory = event.category().isEvent();
            Instant lastEventAt = eventCategory ? event.occurredAt() : null;
            if (stateRepository.claimStart(state.getId(), now, event.subject(), now,
                    lastEventAt) == 0) {
                return;
            }
            state.setActive(true);
            state.setFirstSeenAt(now);
            state.setSubject(event.subject());
            state.setLastNotifiedAt(now);
            state.setLastEventAt(lastEventAt);
        } else if (event.category().isEvent()) {
            // An event is news, not a condition: only a row newer than the one already
            // announced is worth another message, and only one node may announce it.
            Instant last = state.getLastEventAt();
            if (last != null && !event.occurredAt().isAfter(last)) {
                return;
            }
            if (stateRepository.claimEvent(state.getId(), now, event.occurredAt()) == 0) {
                return;
            }
            state.setLastNotifiedAt(now);
            state.setLastEventAt(event.occurredAt());
        } else {
            int baseMinutes = config.cooldownMinutesOrDefault();
            if (baseMinutes <= 0) {
                // 0 = only the first announcement and the recovery; no repeat while active.
                return;
            }
            long intervalMs = repeatIntervalMs(baseMinutes, state.getFirstSeenAt(), now);
            Instant last = state.getLastNotifiedAt();
            if (last != null && now.toEpochMilli() - last.toEpochMilli() < intervalMs) {
                return;
            }
            if (stateRepository.claimRepeat(state.getId(), now,
                    now.minusMillis(intervalMs)) == 0) {
                return;
            }
            state.setLastNotifiedAt(now);
        }
        String messageText = message(event, config, locale, now);
        dispatch(config, channels, messageText, alertEmailSubject(event, locale));
    }

    /** Category + subject make the mailbox scannable; a generic "Alert" subject does not. */
    private String alertEmailSubject(AlertEvent event, Locale locale) {
        return messages.getMessage("alert.email.subject",
                new Object[]{categoryLabel(event.category(), locale), event.subject()}, locale);
    }

    /** Optional so existing unit tests construct without a recovery-history repository. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.AlertRecoveryRepository alertRecoveryRepository;

    private void clearance(AlertState state, Set<AlertCategory> enabled, Channels channels,
                           AlertConfig config, Instant now) {
        if (stateRepository.claimClearance(state.getId()) == 0) {
            // Another node cleared it in the same minute and sends the recovery, if any.
            return;
        }
        state.setActive(false);
        if (!enabled.contains(state.getCategory()) || state.getCategory().isEvent()) {
            return;
        }
        recordRecovery(state, now);
        Locale locale = config.alertLocale();
        String recoveryText;
        if (config.getWebhookMessageTemplate() != null
                && !config.getWebhookMessageTemplate().isBlank()) {
            recoveryText = AlertMessageTemplates.render(config.getWebhookMessageTemplate(),
                    render("alert.kind.recovery", new Object[0], locale),
                    "RECOVERY",
                    categoryLabel(state.getCategory(), locale),
                    state.getCategory().name(),
                    state.getCategory().group().name(),
                    state.getProjectId() != null && state.getProjectId() > 0
                            ? String.valueOf(state.getProjectId()) : "",
                    state.getSubject() == null ? "-" : state.getSubject(),
                    display(state.getObjectKey()), "", now,
                    java.time.ZoneId.systemDefault());
        } else {
            recoveryText = messages.getMessage("alert.webhook.recovery",
                    new Object[]{categoryLabel(state.getCategory(), locale),
                            state.getSubject() == null ? "-" : state.getSubject(),
                            display(state.getObjectKey())},
                    locale);
        }
        dispatch(config, channels, recoveryText,
                messages.getMessage("alert.email.recoverySubject",
                        new Object[]{categoryLabel(state.getCategory(), locale),
                                state.getSubject() == null ? "-" : state.getSubject()},
                        locale));
    }

    private void recordRecovery(AlertState state, Instant at) {
        if (alertRecoveryRepository == null) {
            return;
        }
        try {
            com.qqmu.jync.model.AlertRecovery recovery = new com.qqmu.jync.model.AlertRecovery();
            recovery.setCategory(state.getCategory() == null ? "UNKNOWN"
                    : state.getCategory().name());
            recovery.setProjectId(state.getProjectId() == null ? 0L : state.getProjectId());
            recovery.setObjectKey(state.getObjectKey() == null ? "" : state.getObjectKey());
            recovery.setSubject(state.getSubject());
            recovery.setRecoveredAt(at == null ? Instant.now() : at);
            alertRecoveryRepository.save(recovery);
        } catch (RuntimeException e) {
            log.debug("Alert recovery history could not be saved: {}", e.toString());
        }
    }

    private String message(AlertEvent event, AlertConfig config, Locale locale, Instant at) {
        String template = config.getWebhookMessageTemplate();
        String detail = render(event.detailKey(), event.detailArgs(), locale);
        if (template != null && !template.isBlank()) {
            return AlertMessageTemplates.render(template,
                    render("alert.kind.alert", new Object[0], locale),
                    "ALERT",
                    categoryLabel(event.category(), locale),
                    event.category().name(),
                    event.category().group().name(),
                    event.projectId() > 0 ? String.valueOf(event.projectId()) : "",
                    event.subject(), display(event.object()), detail, at,
                    java.time.ZoneId.systemDefault());
        }
        return messages.getMessage("alert.webhook.message",
                new Object[]{categoryLabel(event.category(), locale), event.subject(),
                        display(event.object()), detail},
                locale);
    }

    private String categoryLabel(AlertCategory category, Locale locale) {
        return render(category.messageKey(), new Object[0], locale);
    }

    private String render(String key, Object[] args, Locale locale) {
        try {
            return messages.getMessage(key, args, locale);
        } catch (RuntimeException e) {
            // A missing translation must not cost the alert itself.
            return key;
        }
    }

    private static String display(String object) {
        return object == null || object.isEmpty() ? "-" : object;
    }

    /**
     * Repeat interval for a still-active condition. It starts at the configured interval and
     * doubles for every eight intervals the fault has lasted, capped at 16x and at 24 hours:
     * a five-minute blip still retries soon, while a fault that has been open for a day does
     * not repeat every half hour forever.
     */
    static long repeatIntervalMs(int baseMinutes, Instant firstSeenAt, Instant now) {
        if (baseMinutes <= 0) {
            return 0L;
        }
        long base = baseMinutes * 60_000L;
        long age = firstSeenAt == null ? 0L
                : Math.max(0L, Duration.between(firstSeenAt, now).toMillis());
        long steps = age / (base * 8L);
        int doublings = (int) Math.min(4L, steps);
        return Math.min(base << doublings, Duration.ofHours(24).toMillis());
    }

    /**
     * When notifications are switched off there is nobody to recover: drop active condition
     * states (event states keep their last-event marker) so re-enabling either announces the
     * current fault afresh or stays quiet if it has already cleared.
     */
    private void clearActiveConditions() {
        try {
            List<AlertState> drop = new ArrayList<>();
            for (AlertState state : stateRepository.findAll()) {
                if (state.isActive() && state.getCategory() != null
                        && !state.getCategory().isEvent()) {
                    drop.add(state);
                }
            }
            if (!drop.isEmpty()) {
                stateRepository.deleteAll(drop);
            }
            stateRepository.deleteInactive();
        } catch (RuntimeException e) {
            log.debug("Cleared alert states could not be pruned: {}", e.toString());
        }
    }

    private static String key(AlertState state) {
        return state.getCategory().name() + ":" + state.getProjectId() + ":"
                + state.getObjectKey();
    }

    /**
     * @return true when this node inserted the row, false when another node got there first
     *         (the unique key refused the insert) or storage failed — in both cases the caller
     *         must not send, because it does not own the announcement
     */
    private boolean save(AlertState state) {
        try {
            stateRepository.save(state);
            return true;
        } catch (RuntimeException e) {
            log.debug("Alert state could not be saved: {}", e.toString());
            return false;
        }
    }
}
