package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Cross-node claim for one scheduled-report period token. The primary key is the mutual
 * exclusion; the expiry lets another node take over after a crash while the owner is gone.
 *
 * <p>A successful scheduled delivery leaves the row with {@code sentAt} set, so even if writing
 * the period marker failed another node refuses to send the same token twice. A failed attempt
 * releases the row so its scheduled retry can claim it again.
 */
@Entity
@Table(name = "scheduled_report_claim")
@Getter
@Setter
@NoArgsConstructor
public class ScheduledReportClaim {

    /** {@code "report:<id>:<period-token>"}; length leaves room for a long token. */
    @Id
    @Column(name = "claim_key", nullable = false, length = 96)
    private String claimKey;

    @Column(name = "report_id", nullable = false)
    private Long reportId;

    @Column(nullable = false, length = 32)
    private String token;

    /** Process identity ({@code NodeIdentity.id()}) holding the lease. */
    @Column(name = "owner_id", nullable = false, length = 160)
    private String ownerId;

    @Column(name = "expires_at", nullable = false)
    private Instant expiresAt;

    /** Non-null once the period was delivered; acts as a durable fallback for the marker. */
    @Column(name = "sent_at")
    private Instant sentAt;

    /** Forces a real INSERT for a new claim instead of a merge of another node's row. */
    @Version
    @Column(name = "version", nullable = false)
    private Long version;
}
