package com.qqmu.jync.repository;

import java.time.Instant;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AlertRecovery;

@Transactional(readOnly = true)
public interface AlertRecoveryRepository extends JpaRepository<AlertRecovery, Long> {

    Page<AlertRecovery> findAllByOrderByRecoveredAtDescIdDesc(Pageable pageable);

    @Query("select count(r) from AlertRecovery r "
            + "where r.recoveredAt >= :since and r.recoveredAt < :until "
            + "and (:projectId is null or r.projectId = :projectId)")
    long countBetweenScoped(@Param("since") Instant since,
                            @Param("until") Instant until,
                            @Param("projectId") Long projectId);

    @Transactional
    @Modifying
    @Query("delete from AlertRecovery r where r.recoveredAt < :cutoff")
    int deleteBefore(@Param("cutoff") Instant cutoff);
}
