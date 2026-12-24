package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/**
 * One user-defined scheduled operations report. Each row is an independent schedule:
 * daily/weekly/monthly cadence, optional scope (all activity or one sync project / ETL
 * task / batch / workflow), channel selection and optional message templates.
 */
@Entity
@Table(name = "scheduled_report")
@Getter
@Setter
public class ScheduledReport {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    @Column(length = 512)
    private String description;

    @Column(nullable = false)
    private Boolean enabled = true;

    /** DAILY / WEEKLY / MONTHLY. */
    @Column(nullable = false, length = 16)
    private String period = "DAILY";

    /** Local send time HH:mm. */
    @Column(name = "send_time", nullable = false, length = 5)
    private String sendTime = "09:00";

    /** ISO weekday 1–7 for WEEKLY. */
    @Column(name = "weekday")
    private Integer weekday = 1;

    /** Day 1–28 for MONTHLY. */
    @Column(name = "month_day")
    private Integer monthDay = 1;

    /** Optional IANA zone; blank uses sync.ai.digest-zone. */
    @Column(length = 64)
    private String zone;

    /** ALL / PROJECT / ETL_TASK / ETL_BATCH / ETL_WORKFLOW. */
    @Column(name = "scope_type", nullable = false, length = 24)
    private String scopeType = "ALL";

    @Column(name = "scope_id")
    private Long scopeId;

    @Column(name = "webhook_enabled", nullable = false)
    private Boolean webhookEnabled = true;

    @Column(name = "email_enabled", nullable = false)
    private Boolean emailEnabled = false;

    @Column(name = "ai_enabled", nullable = false)
    private Boolean aiEnabled = false;

    /** Optional body template, used for webhook and as fallback email body. */
    @Column(name = "message_template", length = 2000)
    private String messageTemplate;

    /** Optional report sections; all included by default. */
    @Column(name = "include_sync")
    private Boolean includeSync = true;

    @Column(name = "include_etl")
    private Boolean includeEtl = true;

    @Column(name = "include_alerts")
    private Boolean includeAlerts = true;

    @Column(name = "last_sent_at")
    private Instant lastSentAt;

    /** Last delivery result as an i18n key, e.g. ai.report.sent / ai.report.dispatchFailed. */
    @Column(name = "last_result", length = 64)
    private String lastResult;

    /** Number of retry attempts already scheduled for the current period token. */
    @Column(name = "retry_count")
    private Integer retryCount = 0;

    /** When the next automatic retry is allowed; null means no pending retry. */
    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    /** Period token the retry counter belongs to (date / ISO week / previous month). */
    @Column(name = "retry_token", length = 32)
    private String retryToken;

    /**
     * Channels still undelivered for {@link #retryToken}: comma-separated {@code WEBHOOK} /
     * {@code EMAIL}. Null/blank means the whole delivery failed and every configured channel
     * should be retried; a specific subset is used after a partial multi-channel delivery.
     */
    @Column(name = "retry_channels", length = 32)
    private String retryChannels;

    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "updated_at")
    private Instant updatedAt;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        if (createdAt == null) createdAt = now;
        updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        updatedAt = Instant.now();
    }

    public boolean enabledOrFalse() {
        return Boolean.TRUE.equals(enabled);
    }

    public boolean webhookEnabledOrFalse() {
        return Boolean.TRUE.equals(webhookEnabled);
    }

    public boolean emailEnabledOrFalse() {
        return Boolean.TRUE.equals(emailEnabled);
    }

    public boolean aiEnabledOrFalse() {
        return Boolean.TRUE.equals(aiEnabled);
    }

    public String periodOrDefault() {
        if ("WEEKLY".equalsIgnoreCase(period)) return "WEEKLY";
        if ("MONTHLY".equalsIgnoreCase(period)) return "MONTHLY";
        return "DAILY";
    }

    public String sendTimeOrDefault() {
        return sendTime != null && sendTime.matches("([01]\\d|2[0-3]):[0-5]\\d")
                ? sendTime : "09:00";
    }

    public int weekdayOrDefault() {
        return weekday != null && weekday >= 1 && weekday <= 7 ? weekday : 1;
    }

    public int monthDayOrDefault() {
        return monthDay != null && monthDay >= 1 && monthDay <= 28 ? monthDay : 1;
    }

    public String zoneOrDefault(String fallback) {
        return zone != null && !zone.isBlank() ? zone.trim() : fallback;
    }

    public String scopeTypeOrDefault() {
        return scopeType == null || scopeType.isBlank() ? "ALL" : scopeType.trim().toUpperCase();
    }

    public boolean includeSyncOrTrue() {
        return !Boolean.FALSE.equals(includeSync);
    }

    public boolean includeEtlOrTrue() {
        return !Boolean.FALSE.equals(includeEtl);
    }

    public boolean includeAlertsOrTrue() {
        return !Boolean.FALSE.equals(includeAlerts);
    }

    public int retryCountOrDefault() {
        return retryCount == null || retryCount < 0 ? 0 : retryCount;
    }

    /** Channels that still need delivery for the pending retry; empty means every channel. */
    public java.util.Set<String> retryChannelsOrEmpty() {
        if (retryChannels == null || retryChannels.isBlank()) {
            return java.util.Set.of();
        }
        java.util.Set<String> out = new java.util.LinkedHashSet<>();
        for (String token : retryChannels.split(",")) {
            String trimmed = token.trim().toUpperCase(java.util.Locale.ROOT);
            if ("WEBHOOK".equals(trimmed) || "EMAIL".equals(trimmed)) {
                out.add(trimmed);
            }
        }
        return java.util.Set.copyOf(out);
    }

    /** Clears pending retry state after a successful send or a new period. */
    public void clearRetry() {
        retryCount = 0;
        nextRetryAt = null;
        retryToken = null;
        retryChannels = null;
    }
}
