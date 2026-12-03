package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlProgress;

@Transactional(readOnly = true)
public interface EtlProgressRepository extends JpaRepository<EtlProgress, String> {

    List<EtlProgress> findByHeartbeatAtAfterOrderByStartedAtAsc(Instant since);

    @Transactional
    long deleteByHeartbeatAtBefore(Instant cutoff);
}
