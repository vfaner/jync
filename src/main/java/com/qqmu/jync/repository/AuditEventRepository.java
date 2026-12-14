package com.qqmu.jync.repository;

import java.time.Instant;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

import com.qqmu.jync.model.AuditEvent;

/**
 * Persistence for the admin audit trail.
 *
 * <p>Extends the marker {@link Repository} instead of {@code CrudRepository}/{@code JpaRepository}
 * so that no generic delete exists to call by accident. The trail is append-only by default;
 * the single exception is the administrator's explicit date-based purge below, which always
 * keeps today's rows and whose own act is recorded as a new audit event — so a purge can trim
 * history but never erase the record of itself.
 */
@Transactional(readOnly = true)
public interface AuditEventRepository extends Repository<AuditEvent, Long> {

    @Transactional
    AuditEvent save(AuditEvent event);

    /** Tip of the hash chain (null when the chain has never been enabled). */
    java.util.Optional<AuditEvent> findFirstByEntryHashIsNotNullOrderByIdDesc();

    /** Most recent chained rows, newest first, for the verification endpoint. */
    java.util.List<AuditEvent> findByEntryHashIsNotNullOrderByIdDesc(Pageable pageable);

    /** Latest audit row for one project (the detail starts with the project id argument). */
    java.util.Optional<AuditEvent> findFirstByActionAndDetailContainingOrderByOccurredAtDesc(
            com.qqmu.jync.model.AuditAction action, String detail);

    Page<AuditEvent> findAll(Pageable pageable);

    /** Content-only newest window; avoids the full-table COUNT a Page return would run. */
    @Query("select a from AuditEvent a order by a.occurredAt desc")
    java.util.List<AuditEvent> pageContentAll(Pageable pageable);

    long count();

    /**
     * The page's date filter; a null bound is open-ended so one query serves "from only",
     * "to only" and "both". Same shape the change-log filters use.
     */
    @Query("select a from AuditEvent a where (:from is null or a.occurredAt >= :from) "
            + "and (:to is null or a.occurredAt < :to)")
    Page<AuditEvent> findInRange(@Param("from") Instant from, @Param("to") Instant to,
                                 Pageable pageable);

    @Query("select count(a) from AuditEvent a "
            + "where (:from is null or a.occurredAt >= :from) "
            + "and (:to is null or a.occurredAt < :to)")
    long countInRange(@Param("from") Instant from, @Param("to") Instant to);

    /**
     * The admin date purge: everything strictly before the cutoff (the start of the day after
     * the selected day). Bulk, not a derived delete — the detail column is large text and loading
     * every row just to remove it would pay for contents nobody reads.
     *
     * <p>{@code @Transactional} here is load-bearing: the scheduled pruner calls this outside
     * any transaction, and a bulk delete without a transaction throws and is swallowed as a
     * warning — retention would silently never run. The sibling {@code ChangeLogRepository}
     * method carries the same annotation for the same reason.
     */
    @Modifying
    @Transactional
    @Query("delete from AuditEvent a where a.occurredAt < :cutoff")
    int deleteByOccurredAtBefore(@Param("cutoff") Instant cutoff);
}
