package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/**
 * An outbound push subscription for run lifecycle events.
 *
 * <p>Every delivery signs the raw body with the stored secret (HMAC-SHA256, header
 * {@code X-Jync-Signature}) so the receiver can reject forged calls. Failures retry a few
 * times in the sender thread; there is no durable outbox — a receiver that stays down misses
 * the event and can reconcile through the read APIs, which is the documented contract.
 */
@Entity
@Table(name = "api_webhook")
@Getter
@Setter
public class ApiWebhook {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 512)
    private String url;

    /** Comma-separated event names; {@code *} subscribes to all. */
    @Column(nullable = false, length = 256)
    private String events;

    @Column(name = "secret_enc", length = 512)
    private String secretEnc;

    @Column(nullable = false)
    private Boolean enabled = true;

    @Column(name = "owner_username", length = 64)
    private String ownerUsername;

    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "last_sent_at")
    private Instant lastSentAt;

    @Column(name = "last_status")
    private Integer lastStatus;

    @Column(name = "last_error", length = 512)
    private String lastError;
}
