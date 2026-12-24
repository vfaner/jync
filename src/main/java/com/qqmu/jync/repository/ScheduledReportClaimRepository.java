package com.qqmu.jync.repository;

import java.time.Instant;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ScheduledReportClaim;

@Transactional(readOnly = true)
public interface ScheduledReportClaimRepository extends JpaRepository<ScheduledReportClaim, String> {

    @Transactional
    void deleteByReportId(Long reportId);

    /** Takes over an unsent claim whose previous owner's lease has expired. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update ScheduledReportClaim c set c.ownerId = :owner, c.expiresAt = :expiresAt "
            + "where c.claimKey = :key and c.sentAt is null and c.expiresAt < :now")
    int claimExpired(@Param("key") String key,
                     @Param("owner") String owner,
                     @Param("expiresAt") Instant expiresAt,
                     @Param("now") Instant now);

    /** Extends an in-flight claim while the delivery is still running. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update ScheduledReportClaim c set c.expiresAt = :expiresAt "
            + "where c.claimKey = :key and c.ownerId = :owner and c.sentAt is null")
    int renew(@Param("key") String key,
              @Param("owner") String owner,
              @Param("expiresAt") Instant expiresAt);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update ScheduledReportClaim c set c.sentAt = :now, c.expiresAt = :expiresAt "
            + "where c.claimKey = :key and c.ownerId = :owner and c.sentAt is null")
    int markSent(@Param("key") String key,
                 @Param("owner") String owner,
                 @Param("now") Instant now,
                 @Param("expiresAt") Instant expiresAt);

    /** Releases a failed/aborted attempt without erasing an already-delivered claim. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("delete from ScheduledReportClaim c "
            + "where c.claimKey = :key and c.ownerId = :owner and c.sentAt is null")
    int release(@Param("key") String key, @Param("owner") String owner);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("delete from ScheduledReportClaim c where c.expiresAt < :cutoff")
    int deleteExpiredBefore(@Param("cutoff") Instant cutoff);
}
