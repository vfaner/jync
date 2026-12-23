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

    @Column(name = "last_sent_at")
    private Instant lastSentAt;

    /** Last delivery result as an i18n key, e.g. ai.report.sent / ai.report.dispatchFailed. */
    @Column(name = "last_result", length = 64)
    private String lastResult;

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
}
