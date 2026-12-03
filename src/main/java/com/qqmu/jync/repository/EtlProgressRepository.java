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
}
