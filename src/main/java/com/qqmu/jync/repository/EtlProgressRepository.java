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

    @Transactional
    long deleteByHeartbeatAtBefore(Instant cutoff);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.cancelRequestedAt = :at, p.cancelReason = :reason "
            + "where p.batchId = :batchId and p.cancelRequestedAt is null")
    int requestCancelForBatch(@Param("batchId") Long batchId, @Param("at") Instant at,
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
            + "p.rowsRead = coalesce(p.baseRowsRead, 0) + :rowsRead, "
            + "p.rowsWritten = coalesce(p.baseRowsWritten, 0) + :rowsWritten, "
            + "p.heartbeatAt = :at where p.progressKey = :key")
    int updateBatchCurrent(@Param("key") String key, @Param("taskId") Long taskId,
                           @Param("rowsRead") long rowsRead, @Param("rowsWritten") long rowsWritten,
                           @Param("at") Instant at);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.currentTaskId = :currentTaskId, "
            + "p.completedMembers = :completedMembers, p.baseRowsRead = :rowsRead, "
            + "p.baseRowsWritten = :rowsWritten, p.rowsRead = :rowsRead, "
            + "p.rowsWritten = :rowsWritten, p.heartbeatAt = :at "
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

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlProgress p set p.heartbeatAt = :at where p.progressKey = :key")
    int touchHeartbeat(@Param("key") String key, @Param("at") Instant at);

    boolean existsByBatchId(Long batchId);
}
