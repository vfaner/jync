package com.qqmu.jync.service.ai;

import java.time.Instant;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.context.MessageSource;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AiProvider;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertState;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncTaskRepository;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertEmailNotifier;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.alert.SmtpSettings;
import com.qqmu.jync.service.settings.SystemSettingService;

import lombok.extern.slf4j.Slf4j;

/**
 * 每日运维摘要：把过去 24 小时的项目状态、变更日志与未恢复告警整理成事实，交给已启用
 * 的 AI 端点写成一段摘要，再推送到已配置的 Webhook / 邮件通道。
 *
 * <p>定位是「出站」能力，不引入任何新的入站端点：它复用通知体系已有的通道、格式与
 * 加签，AI 不可用或调用失败时退回原始事实，绝不因为一次 AI 调用失败而漏发。
 *
 * <p>多实例：发送日期记录在元数据库（{@code ai.digest.last-sent}），同一天不重复；
 * 检查与写入并非原子，极端并发下最坏是多发一条，按日粒度可以接受。
 */
@Component
@Slf4j
public class AiOpsDigestService {

    /** Once-per-day marker; a plain key outside the boolean setting enum. */
    static final String LAST_SENT_KEY = "ai.digest.last-sent";

    /** Bound on how many failing objects / open alerts are spelled out in the facts. */
    private static final int TOP_LIST = 5;

    public record Result(boolean sent, String messageKey) {
    }

    private final SyncProperties properties;
    private final AiProviderService providers;
    private final AiChatClient chat;
    private final ProjectRepository projects;
    private final SyncTaskRepository syncTasks;
    private final ChangeLogRepository changeLogs;
    private final AlertStateRepository alertStates;
    private final EtlRunRepository etlRuns;
    private final AlertConfigService alertConfig;
    private final AlertNotifier notifier;
    private final AlertEmailNotifier emailNotifier;
    private final SystemSettingService settings;
    private final MessageSource messages;

    /**
     * The AI call can take tens of seconds; it must never occupy the shared scheduler (four
     * threads that also drive CDC supervision, ETL control and alert evaluation). One daemon
     * thread is enough — digests are daily.
     */
    private final java.util.concurrent.ExecutorService workers =
            java.util.concurrent.Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "jync-ai-digest");
                thread.setDaemon(true);
                return thread;
            });

    public AiOpsDigestService(SyncProperties properties, AiProviderService providers,
                              AiChatClient chat, ProjectRepository projects,
                              SyncTaskRepository syncTasks, ChangeLogRepository changeLogs,
                              AlertStateRepository alertStates, EtlRunRepository etlRuns,
                              AlertConfigService alertConfig, AlertNotifier notifier,
                              AlertEmailNotifier emailNotifier, SystemSettingService settings,
                              MessageSource messages) {
        this.properties = properties;
        this.providers = providers;
        this.chat = chat;
        this.projects = projects;
        this.syncTasks = syncTasks;
        this.changeLogs = changeLogs;
        this.alertStates = alertStates;
        this.etlRuns = etlRuns;
        this.alertConfig = alertConfig;
        this.notifier = notifier;
        this.emailNotifier = emailNotifier;
        this.settings = settings;
        this.messages = messages;
    }

    @Scheduled(cron = "${sync.ai.digest-cron:0 30 9 * * *}",
            zone = "${sync.ai.digest-zone:Asia/Shanghai}")
    public void scheduled() {
        if (!properties.getAi().isDigestEnabled()) {
            return;
        }
        try {
            workers.submit(() -> {
                try {
                    Result result = sendDigest(false);
                    if (!result.sent()) {
                        log.debug("AI digest not sent: {}", result.messageKey());
                    }
                } catch (RuntimeException e) {
                    log.warn("AI digest failed: {}", e.toString());
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException e) {
            log.warn("AI digest skipped: worker unavailable");
        }
    }

    @jakarta.annotation.PreDestroy
    void shutdown() {
        workers.shutdownNow();
    }

    /**
     * One digest, now. The daily marker is honoured unless {@code force} (the admin's manual
     * trigger): the flag next to it only governs the schedule, not an explicit request.
     */
    public Result sendDigest(boolean force) {
        AiProvider provider = providers.activeProvider().orElse(null);
        if (provider == null) {
            return new Result(false, "ai.digest.unavailable");
        }
        String today = LocalDate.now(zone()).toString();
        if (!force && settings.findValue(LAST_SENT_KEY).map(today::equals).orElse(false)) {
            return new Result(false, "ai.digest.alreadySent");
        }
        AlertConfigService.Snapshot snapshot = alertConfig.snapshot();
        AlertConfig config = snapshot.config();
        Locale locale = config.alertLocale();
        // Resolve the channels BEFORE paying for the model and the scans: an install with
        // neither channel configured should not burn an AI call to discover that.
        String url = safeWebhookUrl(snapshot);
        String signSecret;
        try {
            signSecret = snapshot.webhookSignSecretOrNull();
        } catch (RuntimeException e) {
            signSecret = null;
        }
        SmtpSettings email;
        try {
            email = snapshot.emailSettingsOrNull();
        } catch (RuntimeException e) {
            // SMTP password unreadable under the current key: the webhook may still work.
            log.warn("AI digest: SMTP settings unreadable ({})", e.toString());
            email = null;
        }
        if (url == null && email == null) {
            return new Result(false, "ai.digest.noChannel");
        }
        String facts = facts(locale, config);
        String body = aiText(provider, locale, facts);
        String header = messages.getMessage("ai.digest.header", null, locale);
        String text = header + " · " + today + "\n" + body;

        // Synchronous delivery: the day marker may only be written when a channel really
        // accepted the message (the async send would report nothing and lose the day on a
        // channel outage). One channel failing must not cancel the other.
        boolean delivered = false;
        if (url != null) {
            try {
                delivered |= notifier.deliverQuiet(url, config.formatOrDefault(), signSecret,
                        text).ok();
            } catch (RuntimeException e) {
                log.warn("AI digest webhook dispatch failed: {}", e.toString());
            }
        }
        if (email != null) {
            try {
                delivered |= emailNotifier.deliverQuiet(email, header, text).ok();
            } catch (RuntimeException e) {
                log.warn("AI digest e-mail dispatch failed: {}", e.toString());
            }
        }
        if (!delivered) {
            return new Result(false, "ai.digest.dispatchFailed");
        }
        if (!force) {
            // A manual test must not swallow the day's real digest.
            settings.putValue(LAST_SENT_KEY, today);
        }
        return new Result(true, "ai.digest.sent");
    }

    /** The AI's prose, or the raw facts when the endpoint cannot produce one. */
    private String aiText(AiProvider provider, Locale locale, String facts) {
        String key = providers.decryptKey(provider);
        if (key == null) {
            return fallbackText(locale, facts);
        }
        AiChatClient.ChatResult result = chat.complete(provider, key,
                messages.getMessage("ai.digest.system", null, locale),
                messages.getMessage("ai.digest.ask", null, locale) + "\n\n" + facts, 700);
        if (result == null || !result.isSuccess()
                || result.getText() == null || result.getText().isBlank()) {
            log.info("AI digest completion failed: {}", result == null ? "null" : result.getMessage());
            return fallbackText(locale, facts);
        }
        return result.getText().trim();
    }

    private String fallbackText(Locale locale, String facts) {
        return messages.getMessage("ai.digest.fallback", null, locale) + "\n" + facts;
    }

    /** Compact, bounded facts: what the model may talk about, and what goes out on failure. */
    String facts(Locale locale) {
        return facts(locale, alertConfig.load());
    }

    private String facts(Locale locale, AlertConfig config) {
        StringBuilder sb = new StringBuilder();
        // Counts and bounded lists only: Project.syncConfig and SyncTask.lastSyncResult are
        // large text columns, and findAll() dragged every one of them into a daily job.
        long totalProjects = projects.count();
        long enabledProjects = projects.countByEnabledTrue();
        List<SyncTask> errorTasks = syncTasks.findByStatus(TaskStatus.ERROR);
        Map<Long, String> names = new LinkedHashMap<>();
        if (!errorTasks.isEmpty()) {
            projects.findAllById(errorTasks.stream().map(SyncTask::getProjectId).toList())
                    .forEach(project -> names.put(project.getId(), project.getName()));
        }
        List<String> errorProjects = errorTasks.stream()
                .map(task -> names.getOrDefault(task.getProjectId(),
                        "#" + task.getProjectId()))
                .limit(TOP_LIST)
                .toList();
        sb.append(messages.getMessage("ai.digest.projects",
                new Object[]{totalProjects, enabledProjects, errorTasks.size()}, locale))
                .append('\n');
        if (!errorProjects.isEmpty()) {
            sb.append(messages.getMessage("ai.digest.projectErrors",
                    new Object[]{String.join(", ", errorProjects)}, locale)).append('\n');
        }

        Instant since = Instant.now().minus(24, ChronoUnit.HOURS);
        long ok = 0;
        long failed = 0;
        for (Object[] row : changeLogs.countBySuccessSince(since)) {
            long count = ((Number) row[1]).longValue();
            if (Boolean.TRUE.equals(row[0])) {
                ok += count;
            } else {
                failed += count;
            }
        }
        sb.append(messages.getMessage("ai.digest.changes24h",
                new Object[]{ok, failed}, locale)).append('\n');
        List<ChangeLog> failures = changeLogs
                .findTop20BySuccessFalseAndOccurredAtAfterOrderByOccurredAtDesc(since);
        if (!failures.isEmpty()) {
            Map<String, Integer> counts = new LinkedHashMap<>();
            for (ChangeLog failure : failures) {
                String name = failure.getObjectName() == null ? "?" : failure.getObjectName();
                counts.merge(name, 1, Integer::sum);
            }
            String top = counts.entrySet().stream()
                    .sorted((a, b) -> Integer.compare(b.getValue(), a.getValue()))
                    .limit(TOP_LIST)
                    .map(e -> e.getKey() + " x" + e.getValue())
                    .reduce((a, b) -> a + ", " + b)
                    .orElse("");
            sb.append(messages.getMessage("ai.digest.failedObjects",
                    new Object[]{top}, locale)).append('\n');
        }

        List<AlertState> open = List.of();
        if (config != null && config.isEnabled()) {
            var enabled = config.enabledCategorySet();
            open = alertStates.findByActiveTrueOrderByFirstSeenAtDesc().stream()
                    .filter(a -> a.getCategory() != null && enabled.contains(a.getCategory()))
                    .toList();
        }
        sb.append(messages.getMessage("ai.digest.alerts",
                new Object[]{open.size()}, locale)).append('\n');
        if (!open.isEmpty()) {
            String list = open.stream()
                    .limit(TOP_LIST)
                    .map(a -> a.getCategory() + " " + (a.getSubject() == null
                            ? a.getObjectKey() : a.getSubject()))
                    .reduce((a, b) -> a + "; " + b)
                    .orElse("");
            sb.append(messages.getMessage("ai.digest.alertList",
                    new Object[]{list}, locale)).append('\n');
        }

        long etlFailed = etlRuns.countBySuccessFalseAndOccurredAtAfter(since);
        sb.append(messages.getMessage("ai.digest.etlFailures",
                new Object[]{etlFailed}, locale)).append('\n');
        return sb.toString().trim();
    }

    private java.time.ZoneId zone() {
        try {
            return java.time.ZoneId.of(properties.getAi().getDigestZone());
        } catch (RuntimeException e) {
            return java.time.ZoneId.systemDefault();
        }
    }

    private String safeWebhookUrl(AlertConfigService.Snapshot snapshot) {
        try {
            return snapshot.webhookUrlOrNull();
        } catch (IllegalStateException e) {
            // Key changed since the URL was saved; the email channel may still work.
            return null;
        }
    }
}
