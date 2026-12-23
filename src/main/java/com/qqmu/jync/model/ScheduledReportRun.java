package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/** One attempted delivery of a scheduled report (success or failure). */
@Entity
@Table(name = "scheduled_report_run", indexes = {
        @Index(name = "idx_scheduled_report_run_report_id",
                columnList = "report_id, id"),
        @Index(name = "idx_scheduled_report_run_started_at", columnList = "started_at")
})
@Getter
@Setter
public class ScheduledReportRun {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "report_id", nullable = false)
    private Long reportId;

    @Column(name = "report_name", length = 128)
    private String reportName;

    @Column(nullable = false, length = 16)
    private String period;

    /** Period token (e.g. 2026-12-23 / 2026-W52 / 2026-11). */
    @Column(length = 32)
    private String token;

    /** SCHEDULE / RETRY / MANUAL. */
    @Column(name = "trigger_type", nullable = false, length = 16)
    private String triggerType;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "finished_at", nullable = false)
    private Instant finishedAt;

    @Column(nullable = false)
    private Boolean success = false;

    /** Delivery result as an i18n key (ai.report.sent / dispatchFailed / noChannel). */
    @Column(name = "result_key", length = 64)
    private String resultKey;

    /** Sanitized failure detail (webhook/SMTP reason), bounded for display. */
    @Column(name = "result_detail", length = 1000)
    private String resultDetail;
}
