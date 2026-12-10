package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

/**
 * A user who may sign in to the tool.
 *
 * <p>The table is named {@code app_user} because {@code USER} is a reserved word in several of the
 * databases this project targets, and the metadata store is H2 today but need not stay that way.
 *
 * <p><strong>The password is hashed, not encrypted.</strong> That is the opposite of how
 * {@link DatabaseConfig} and {@link AiProvider} store their credentials, and the difference is the
 * point: those have to be handed to a JDBC driver or an HTTP client in the clear, so they use the
 * reversible {@link com.qqmu.jync.util.CryptoUtil}. A login password only ever needs to be
 * <em>compared</em>, so storing something reversible would be giving away recoverability the
 * feature never asked for.
 */
@Entity
@Table(name = "app_user")
@Getter
@Setter
public class AppUser {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 64)
    private String username;

    /** BCrypt hash. Never the plaintext, never a reversible ciphertext. */
    @Column(name = "password_hash", nullable = false, length = 100)
    private String passwordHash;

    /**
     * Stored as text, never as the database's native ENUM: Hibernate pins a native ENUM to the
     * constants of the release that created it, so a later release's new role would be rejected
     * by a store created by an earlier one.
     */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(nullable = false, length = 16)
    private UserRole role = UserRole.VIEWER;

    /**
     * When the password was last set. Rotation policy (系统配置 → 安全加固) measures from
     * here; null means "written before this column existed", treated as expired when rotation
     * is on so every account re-sets once after upgrading.
     */
    @Column(name = "password_changed_at")
    private Instant passwordChangedAt;

    /** TOTP secret, encrypted with {@code CryptoUtil} (enc:/enc:sm4:); null until enrolled. */
    @Column(name = "totp_secret", length = 512)
    private String totpSecret;

    /**
     * Nullable on purpose: {@code ddl-auto=update} adds this column to tables that already
     * hold rows, and an ADD COLUMN ... NOT NULL without a default is refused by H2/MySQL on
     * a non-empty table — which left upgraded installs unable to sign in. A missing value
     * reads as "not enrolled".
     */
    @Column(name = "totp_enabled")
    private Boolean totpEnabled;

    public boolean isTotpEnabled() {
        return Boolean.TRUE.equals(totpEnabled);
    }

    /** Comma-separated SHA-256 digests of unused recovery codes; never the codes. */
    @Column(name = "recovery_hashes", length = 1024)
    private String recoveryHashes;

    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "updated_at")
    private Instant updatedAt;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }
}
