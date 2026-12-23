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

/** Historical record of one recovered alert condition, used by scheduled reports. */
@Entity
@Table(name = "alert_recovery", indexes = {
        @Index(name = "idx_alert_recovery_time", columnList = "recovered_at"),
        @Index(name = "idx_alert_recovery_project", columnList = "project_id, recovered_at")
})
@Getter
@Setter
public class AlertRecovery {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 32)
    private String category;

    @Column(name = "project_id", nullable = false)
    private Long projectId = 0L;

    @Column(name = "object_key", nullable = false, length = 256)
    private String objectKey = "";

    @Column(length = 256)
    private String subject;

    @Column(name = "recovered_at", nullable = false)
    private Instant recoveredAt;
}
