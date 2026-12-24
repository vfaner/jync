package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlProgress;

@Transactional(readOnly = true)
public interface EtlProgressRepository extends JpaRepository<EtlProgress, String> {

    List<EtlProgress> findByHeartbeatAtAfterOrderByStartedAtAsc(Instant since);

    List<EtlProgress> findByHeartbeatAtBefore(Instant cutoff);

    @Transactional
    long deleteByHeartbeatAtBefore(Instant cutoff);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.cancelRequestedAt = :at, p.cancelReason = :reason "
            + "where p.batchId = :batchId and p.cancelRequestedAt is null")
    int requestCancelForBatch(@Param("batchId") Long batchId, @Param("at") Instant at,
                              @Param("reason") String reason);

    /** Token-scoped batch cancellation: a late request must not hit a newer batch run. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.cancelRequestedAt = :at, p.cancelReason = :reason "
            + "where p.progressKey = :key and p.runToken = :token "
            + "and p.cancelRequestedAt is null")
    int requestCancelBatchForToken(@Param("key") String key, @Param("token") String token,
                                   @Param("at") Instant at, @Param("reason") String reason);

    /**
     * Flags the members of one batch execution. The batch run id is unique per execution,
     * so a delayed cancel of an old run cannot stop a member started by the next run.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.cancelRequestedAt = :at, p.cancelReason = :reason "
            + "where p.batchId = :batchId and p.batchRunId = :batchRunId "
            + "and p.cancelRequestedAt is null")
    int requestCancelMembersForBatchRun(@Param("batchId") Long batchId,
                                        @Param("batchRunId") String batchRunId,
                                        @Param("at") Instant at,
                                        @Param("reason") String reason);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.rowsRead = :rowsRead, p.rowsWritten = :rowsWritten, "
            + "p.heartbeatAt = :at where p.progressKey = :key")
    int updateTaskCounters(@Param("key") String key, @Param("rowsRead") long rowsRead,
                           @Param("rowsWritten") long rowsWritten, @Param("at") Instant at);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.currentTaskId = :taskId, "
            + "p.rowsRead = case when p.rowsRead is null or p.rowsRead < coalesce(p.baseRowsRead, 0) + :rowsRead "
            + "then coalesce(p.baseRowsRead, 0) + :rowsRead else p.rowsRead end, "
            + "p.rowsWritten = case when p.rowsWritten is null or p.rowsWritten < coalesce(p.baseRowsWritten, 0) + :rowsWritten "
            + "then coalesce(p.baseRowsWritten, 0) + :rowsWritten else p.rowsWritten end, "
            + "p.heartbeatAt = :at where p.progressKey = :key")
    int updateBatchCurrent(@Param("key") String key, @Param("taskId") Long taskId,
                           @Param("rowsRead") long rowsRead, @Param("rowsWritten") long rowsWritten,
                           @Param("at") Instant at);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.currentTaskId = :currentTaskId, "
            + "p.completedMembers = case when p.completedMembers is null or p.completedMembers < :completedMembers "
            + "then :completedMembers else p.completedMembers end, "
            + "p.baseRowsRead = case when p.baseRowsRead is null or p.baseRowsRead < :rowsRead "
            + "then :rowsRead else p.baseRowsRead end, "
            + "p.baseRowsWritten = case when p.baseRowsWritten is null or p.baseRowsWritten < :rowsWritten "
            + "then :rowsWritten else p.baseRowsWritten end, "
            + "p.rowsRead = case when p.rowsRead is null or p.rowsRead < :rowsRead "
            + "then :rowsRead else p.rowsRead end, "
            + "p.rowsWritten = case when p.rowsWritten is null or p.rowsWritten < :rowsWritten "
            + "then :rowsWritten else p.rowsWritten end, p.heartbeatAt = :at "
            + "where p.progressKey = :key")
    int updateBatchBase(@Param("key") String key, @Param("currentTaskId") Long currentTaskId,
                        @Param("completedMembers") int completedMembers,
                        @Param("rowsRead") long rowsRead, @Param("rowsWritten") long rowsWritten,
                        @Param("at") Instant at);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.cancelRequestedAt = :at, p.cancelReason = :reason "
            + "where p.progressKey = :key and p.cancelRequestedAt is null")
    int requestCancelTask(@Param("key") String key, @Param("at") Instant at,
                          @Param("reason") String reason);

    /** Token-scoped task cancellation: a late request must not hit a newer task run. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.cancelRequestedAt = :at, p.cancelReason = :reason "
            + "where p.progressKey = :key and p.runToken = :token "
            + "and p.cancelRequestedAt is null")
    int requestCancelTaskForToken(@Param("key") String key, @Param("token") String token,
                                  @Param("at") Instant at, @Param("reason") String reason);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.heartbeatAt = :at where p.progressKey = :key")
    int touchHeartbeat(@Param("key") String key, @Param("at") Instant at);

    /**
     * Moves a queued row into its running phase without touching the cancel columns: a
     * cancel request written while the worker was being scheduled must survive the start.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.phase = :phase, p.startedAt = :startedAt, "
            + "p.heartbeatAt = :startedAt, p.batchRunId = :batchRunId, "
            + "p.rowsRead = 0, p.rowsWritten = 0, p.baseRowsRead = 0, p.baseRowsWritten = 0, "
            + "p.currentTaskId = null, p.completedMembers = 0 where p.progressKey = :key")
    int markStarted(@Param("key") String key, @Param("phase") String phase,
                    @Param("startedAt") Instant startedAt,
                    @Param("batchRunId") String batchRunId);

    boolean existsByBatchId(Long batchId);

    /**
     * Finish a progress row only when it still belongs to the execution that created it. A
     * stale node finishing after a lease takeover must not delete the new owner's live row
     * (that row is also how a cross-node cancel reaches the new owner).
     */
    /**
     * Claims a stale progress row for crash recovery by refreshing its heartbeat atomically.
     * Returns 1 only to the single caller that observed the stale heartbeat still present;
     * the row stays in place until the crash history is durably recorded.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.heartbeatAt = :claimedAt where p.progressKey = :key "
            + "and p.runToken = :runToken and (p.heartbeatAt is null or p.heartbeatAt < :cutoff)")
    int claimStaleWithToken(@Param("key") String key, @Param("runToken") String runToken,
                            @Param("cutoff") Instant cutoff, @Param("claimedAt") Instant claimedAt);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.heartbeatAt = :claimedAt where p.progressKey = :key "
            + "and (p.runToken is null or p.runToken = '') "
            + "and (p.heartbeatAt is null or p.heartbeatAt < :cutoff)")
    int claimStaleWithoutToken(@Param("key") String key, @Param("cutoff") Instant cutoff,
                               @Param("claimedAt") Instant claimedAt);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("delete from EtlProgress p where p.progressKey = :key and p.runToken = :runToken")
    int deleteByKeyAndToken(@Param("key") String key, @Param("runToken") String runToken);
}
