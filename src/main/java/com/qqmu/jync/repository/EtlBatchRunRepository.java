package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlBatchRun;

@Transactional(readOnly = true)
public interface EtlBatchRunRepository extends JpaRepository<EtlBatchRun, String>,
        JpaSpecificationExecutor<EtlBatchRun> {

    /** A List, not a Page: the caller already counted for the pager. */
    @Query("select r from EtlBatchRun r "
            + "where (:batchId is null or r.batchId = :batchId) "
            + "and (:success is null or r.success = :success) "
            + "order by r.startedAt desc")
    List<EtlBatchRun> search(@Param("batchId") Long batchId,
                             @Param("success") Boolean success, Pageable pageable);

    /** Same predicate as {@link #search}; the pager needs the count before the page query. */
    @Query("select count(r) from EtlBatchRun r "
            + "where (:batchId is null or r.batchId = :batchId) "
            + "and (:success is null or r.success = :success)")
    long countSearch(@Param("batchId") Long batchId, @Param("success") Boolean success);

    @Modifying
    @Transactional
    @Query("delete from EtlBatchRun r where r.startedAt < :cutoff "
            + "and r.batchId in :batchIds and (:success is null or r.success = :success)")
    int purgeBeforeIds(@Param("cutoff") java.time.Instant cutoff,
                       @Param("batchIds") List<Long> batchIds,
                       @Param("success") Boolean success);


    List<EtlBatchRun> findTop20ByBatchIdOrderByStartedAtDesc(Long batchId);

    List<EtlBatchRun> findTop100ByBatchIdAndStartedAtAfterOrderByStartedAtDesc(
            Long batchId, java.time.Instant since);

    /** Assistant failure view: finished failures, newest first; skipped triggers are not runs. */
    @Query("select r from EtlBatchRun r where r.success = false "
            + "and (r.skipped is null or r.skipped = false) "
            + "and r.finishedAt >= :since order by r.finishedAt desc")
    List<EtlBatchRun> recentFailures(@Param("since") java.time.Instant since, Pageable pageable);

    @Query("select new com.qqmu.jync.repository.EtlBatchSummary("
            + "count(r), coalesce(sum(case when r.success = true then 1 else 0 end), 0), "
            + "coalesce(sum(r.rowsWritten), 0)) "
            + "from EtlBatchRun r where r.batchId = :batchId "
            + "and r.finishedAt >= :from and r.finishedAt <= :to")
    EtlBatchSummary summaryForBatch(@Param("batchId") Long batchId,
                                    @Param("from") java.time.Instant from,
                                    @Param("to") java.time.Instant to);

    @Query("select new com.qqmu.jync.repository.EtlBatchSummary("
            + "count(r), coalesce(sum(case when r.success = true then 1 else 0 end), 0), "
            + "coalesce(sum(r.rowsWritten), 0)) from EtlBatchRun r "
            + "where r.finishedAt >= :from and r.finishedAt < :to "
            + "and (r.skipped is null or r.skipped = false) "
            + "and (:batchId is null or r.batchId = :batchId)")
    EtlBatchSummary summaryBetween(@Param("batchId") Long batchId,
                                   @Param("from") java.time.Instant from,
                                   @Param("to") java.time.Instant to);

    @Query("select coalesce(sum(r.rowsWritten), 0) from EtlBatchRun r "
            + "where r.batchId = :batchId and r.success = true")
    long sumSuccessfulRowsWritten(@Param("batchId") Long batchId);

    /** Operator purge from the change-log page, narrowed by the table's own filters. */
    @Modifying
    @Transactional
    @Query("delete from EtlBatchRun r where r.startedAt < :cutoff "
            + "and (:batchId is null or r.batchId = :batchId) "
            + "and (:success is null or r.success = :success)")
    int purgeBefore(@Param("cutoff") java.time.Instant cutoff, @Param("batchId") Long batchId,
                    @Param("success") Boolean success);

    /** One DELETE instead of the derived variant's row-by-row load-then-delete. */
    @Modifying
    @Transactional
    @Query("delete from EtlBatchRun r where r.finishedAt < :cutoff")
    int deleteExpired(@Param("cutoff") java.time.Instant cutoff);
}
