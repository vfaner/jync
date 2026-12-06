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
 * A bearer credential for machine-to-machine callers of {@code /open-api/v1}.
 *
 * <p>Only the SHA-256 of the secret is stored; the plaintext is shown once at creation. The
 * token acts as its owner: the request principal carries the owner's name and role, so every
 * existing ownership and audit rule applies unchanged, and the {@code openapi} scopes decide
 * which Open API verbs the call may use.
 */
@Entity
@Table(name = "api_token")
@Getter
@Setter
public class ApiToken {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    /** First characters of the secret, enough to tell two tokens apart in a list. */
    @Column(nullable = false, length = 12)
    private String prefix;

    @Column(name = "token_hash", nullable = false, length = 64)
    private String tokenHash;

    /** Comma-separated subset of read,run,write. */
    @Column(nullable = false, length = 64)
    private String scopes;

    @Column(name = "owner_username", length = 64)
    private String ownerUsername;

    /** The owner's role at creation time is re-read on every call, not frozen here. */
    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "last_used_at")
    private Instant lastUsedAt;

    @Column(name = "expires_at")
    private Instant expiresAt;

    @Column(nullable = false)
    private Boolean revoked = false;

    @Column(length = 512)
    private String description;
}
