package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlBatchRun;

@Transactional(readOnly = true)
public interface EtlBatchRunRepository extends JpaRepository<EtlBatchRun, String> {

    List<EtlBatchRun> findTop100ByOrderByStartedAtDesc();

    List<EtlBatchRun> findTop20ByBatchIdOrderByStartedAtDesc(Long batchId);

    List<EtlBatchRun> findByFinishedAtBetweenOrderByFinishedAtAsc(
            java.time.Instant from, java.time.Instant to);

    @Query("select coalesce(sum(r.rowsWritten), 0) from EtlBatchRun r "
            + "where r.batchId = :batchId and r.success = true")
    long sumSuccessfulRowsWritten(@Param("batchId") Long batchId);
}
