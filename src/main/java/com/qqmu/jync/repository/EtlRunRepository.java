package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlRun;

@Transactional(readOnly = true)
public interface EtlRunRepository extends JpaRepository<EtlRun, Long>,
        JpaSpecificationExecutor<EtlRun> {

    /**
     * The dashboard's ETL line, bucketed in SQL like the change-log series: at most 24 rows
     * for the 24-hour window instead of one entity per run. A dense deployment (many tasks on
     * short schedules) made the entity list the dashboard's largest 10-second poll cost.
     *
     * <p>Row shape: {@code (year, month, day, hour, count, affectedRows)} — the same shape
     * {@code ChangeLogRepository.hourlySeriesBetween} returns, so the caller shares one
     * hour-rebuilding helper. Hours with no run are absent; the caller fills the gaps.
     */
    @Query("select year(r.occurredAt), month(r.occurredAt), day(r.occurredAt), "
            + "hour(r.occurredAt), count(r), coalesce(sum(r.affectedRows), 0) "
            + "from EtlRun r where r.occurredAt >= :since and r.occurredAt <= :until "
            + "group by year(r.occurredAt), month(r.occurredAt), day(r.occurredAt), "
            + "hour(r.occurredAt) "
            + "order by year(r.occurredAt), month(r.occurredAt), day(r.occurredAt), "
            + "hour(r.occurredAt)")
    List<Object[]> hourlySeriesBetween(@Param("since") Instant since,
                                       @Param("until") Instant until);

    /**
     * The 24-hour tiles: how many runs happened and what they wrote. The list above would
     * answer the same question by loading every run entity into memory, once per ten-second
     * refresh of the dashboard.
     */
    long countByOccurredAtBetween(Instant from, Instant to);

    /** The digest needs the number, not two hundred entity rows. */
    long countBySuccessFalseAndOccurredAtAfter(Instant since);

    long countBySuccessFalseAndOccurredAtBetween(Instant from, Instant to);

    @Query("select new com.qqmu.jync.repository.EtlRunSummary("
            + "count(r), coalesce(sum(case when r.success = true then 1 else 0 end), 0), "
            + "coalesce(sum(r.affectedRows), 0)) from EtlRun r "
            + "where r.etlTaskId = :taskId and r.occurredAt >= :from and r.occurredAt <= :to")
    EtlRunSummary summaryForTask(@Param("taskId") Long taskId,
                                 @Param("from") Instant from, @Param("to") Instant to);

    @Query("select new com.qqmu.jync.repository.EtlRunSummary("
            + "count(r), coalesce(sum(case when r.success = true then 1 else 0 end), 0), "
            + "coalesce(sum(r.affectedRows), 0)) from EtlRun r "
            + "where r.occurredAt >= :from and r.occurredAt < :to "
            + "and (r.skipped is null or r.skipped = false) "
            + "and (:taskId is null or r.etlTaskId = :taskId)")
    EtlRunSummary summaryBetween(@Param("taskId") Long taskId,
                                  @Param("from") Instant from, @Param("to") Instant to);

    @Query("select r.etlTaskId, count(r) from EtlRun r "
            + "where r.success = false and r.occurredAt >= :from and r.occurredAt < :to "
            + "and (r.skipped is null or r.skipped = false) "
            + "and (:taskId is null or r.etlTaskId = :taskId) "
            + "group by r.etlTaskId order by count(r) desc")
    List<Object[]> topFailedTasksBetween(@Param("taskId") Long taskId,
                                          @Param("from") Instant from,
                                          @Param("to") Instant to,
                                          org.springframework.data.domain.Pageable pageable);

    /**
     * One task's run history for the AI diagnosis, newest first.
     *
     * <p>The task row only keeps the latest outcome, and a single "SUCCESS read=0 written=0"
     * cannot tell "the source has no new rows" from "the watermark moved past the data". A
     * bounded list shows whether the task has been failing all night, writing zero rows for
     * days, or simply firing on schedule with nothing to copy.
     */
    List<EtlRun> findTop20ByEtlTaskIdOrderByOccurredAtDesc(Long etlTaskId);

    /** The newest run of one task; a workflow node links its node run to it. */
    Optional<EtlRun> findFirstByEtlTaskIdOrderByIdDesc(Long etlTaskId);

    /** Member runs of one batch execution, for the batch drill-down page. */
    List<EtlRun> findByBatchRunIdOrderByIdAsc(String batchRunId);

    /** Assistant failure view: finished failures, newest first; skipped triggers are not runs. */
    @Query("select r from EtlRun r where r.success = false "
            + "and (r.skipped is null or r.skipped = false) "
            + "and r.occurredAt >= :since order by r.occurredAt desc")
    List<EtlRun> recentFailures(@Param("since") Instant since, Pageable pageable);

    List<EtlRun> findTop100ByEtlTaskIdAndOccurredAtAfterOrderByOccurredAtDesc(
            Long etlTaskId, Instant since);

    /**
     * Cross-task history with optional task/status filters. A List, not a Page: the caller
     * already counted the rows for the pager, and a Page would run the same count again.
     */
    @Query("select r from EtlRun r "
            + "where (:taskId is null or r.etlTaskId = :taskId) "
            + "and (:success is null or r.success = :success) "
            + "order by r.occurredAt desc")
    List<EtlRun> search(@Param("taskId") Long taskId, @Param("success") Boolean success,
                        Pageable pageable);

    /** Same predicate as {@link #search}; the pager needs the count before the page query. */
    @Query("select count(r) from EtlRun r "
            + "where (:taskId is null or r.etlTaskId = :taskId) "
            + "and (:success is null or r.success = :success)")
    long countSearch(@Param("taskId") Long taskId, @Param("success") Boolean success);

    @Modifying
    @Transactional
    @Query("delete from EtlRun r where coalesce(r.startedAt, r.occurredAt) < :cutoff "
            + "and r.etlTaskId in :taskIds and (:success is null or r.success = :success)")
    int purgeBeforeIds(@Param("cutoff") Instant cutoff, @Param("taskIds") List<Long> taskIds,
                       @Param("success") Boolean success);


    @Query("select coalesce(sum(r.affectedRows), 0) from EtlRun r "
            + "where r.occurredAt >= :from and r.occurredAt <= :to")
    long sumAffectedRowsBetween(@Param("from") Instant from, @Param("to") Instant to);

    /** Successful writes accumulated by one task; the detail page's cumulative tile. */
    @Query("select coalesce(sum(r.affectedRows), 0) from EtlRun r "
            + "where r.etlTaskId = :taskId and r.success = true")
    long sumSuccessfulAffectedRows(@Param("taskId") Long taskId);

    /**
     * Operator purge from the change-log page: everything that started on or before the
     * cutoff, narrowed by the same task/status filters the table is showing.
     */
    @Modifying
    @Transactional
    @Query("delete from EtlRun r where coalesce(r.startedAt, r.occurredAt) < :cutoff "
            + "and (:taskId is null or r.etlTaskId = :taskId) "
            + "and (:success is null or r.success = :success)")
    int purgeBefore(@Param("cutoff") Instant cutoff, @Param("taskId") Long taskId,
                    @Param("success") Boolean success);

    /**
     * Retention prune as one DELETE. The derived {@code deleteBy} loads every expired entity
     * first; after months of runs that is thousands of selects for rows about to vanish.
     */
    @Modifying
    @Transactional
    @Query("delete from EtlRun r where r.occurredAt < :cutoff")
    int deleteExpired(@Param("cutoff") Instant cutoff);
}
