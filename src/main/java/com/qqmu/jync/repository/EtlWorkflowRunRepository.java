package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;

@Transactional(readOnly = true)
public interface EtlWorkflowRunRepository extends JpaRepository<EtlWorkflowRun, Long>,
        JpaSpecificationExecutor<EtlWorkflowRun> {

    List<EtlWorkflowRun> findByWorkflowIdOrderByIdDesc(Long workflowId, Pageable pageable);

    /** Date-ranged trend window; rows with a null start (legacy/never-started) are excluded. */
    List<EtlWorkflowRun> findByWorkflowIdAndStartedAtGreaterThanEqualOrderByIdDesc(
            Long workflowId, Instant since, Pageable pageable);

    Optional<EtlWorkflowRun> findFirstByWorkflowIdOrderByIdDesc(Long workflowId);

    /**
     * Latest run per workflow, for the list pages: one query instead of one per row.
     * {@code max(id)} matches {@link #findFirstByWorkflowIdOrderByIdDesc}'s ordering.
     */
    @Query("select r from EtlWorkflowRun r where r.id in "
            + "(select max(x.id) from EtlWorkflowRun x "
            + "where x.workflowId in :workflowIds group by x.workflowId)")
    List<EtlWorkflowRun> findLatestByWorkflowIds(
            @Param("workflowIds") Collection<Long> workflowIds);

    /**
     * Latest <em>terminal</em> run per workflow, for the alert rules.
     *
     * <p>A retry that is currently RUNNING must not hide the previous FAILED outcome: the
     * task/batch alert rules keep {@code lastRunSuccess} until the new run finishes, and the
     * workflow rule has to behave the same — otherwise every scheduled retry of a
     * persistently failing workflow emits a false recovery followed by a new failure.
     */
    @Query("select r from EtlWorkflowRun r where r.status <> :running and r.id in "
            + "(select max(x.id) from EtlWorkflowRun x "
            + "where x.workflowId in :workflowIds and x.status <> :running group by x.workflowId)")
    List<EtlWorkflowRun> findLatestTerminalByWorkflowIds(
            @Param("workflowIds") Collection<Long> workflowIds,
            @Param("running") EtlWorkflowRunStatus running);

    Optional<EtlWorkflowRun> findFirstByWorkflowIdAndStatusOrderByIdDesc(
            Long workflowId, EtlWorkflowRunStatus status);

    List<EtlWorkflowRun> findByStatus(EtlWorkflowRunStatus status);

    /** Bulk delete used by the workflow-delete cleanup; one statement per page. */
    @Modifying
    @Transactional
    @Query("delete from EtlWorkflowRun r where r.id in :ids")
    int deleteByIdIn(@Param("ids") Collection<Long> ids);

    long countByWorkflowId(Long workflowId);

    @Query("select r.status, count(r) from EtlWorkflowRun r "
            + "where r.startedAt >= :from and r.startedAt < :to "
            + "and (:workflowId is null or r.workflowId = :workflowId) group by r.status")
    List<Object[]> countByStatusBetween(@Param("workflowId") Long workflowId,
                                         @Param("from") Instant from,
                                         @Param("to") Instant to);

    long countByWorkflowIdAndStatus(Long workflowId, EtlWorkflowRunStatus status);

    /**
     * Runs eligible for the date purge. RUNNING rows are excluded: deleting a live run out
     * from under its coordinator would make the terminal write resurrect/abandon rows.
     * Paged in id order so repeated calls make progress while deleting.
     *
     * <p>The null-startedAt arm is the defensive net the old {@code coalesce} provided: a
     * row whose start was never persisted (crash mid-insert) but which the sweeper already
     * finished would otherwise survive every prune. Both arms stay index-friendly — B-tree
     * indexes store nulls, so {@code started_at is null} is an index scan over a tiny range.
     */
    @Query("select r from EtlWorkflowRun r "
            + "where (r.startedAt < :cutoff "
            + "       or (r.startedAt is null and r.finishedAt < :cutoff)) "
            + "and r.status <> :running and (:status is null or r.status = :status) "
            + "order by r.id")
    List<EtlWorkflowRun> findExpired(@Param("cutoff") Instant cutoff,
                                     @Param("running") EtlWorkflowRunStatus running,
                                     @Param("status") EtlWorkflowRunStatus status,
                                     Pageable pageable);

    @Query("select r from EtlWorkflowRun r "
            + "where (r.startedAt < :cutoff "
            + "       or (r.startedAt is null and r.finishedAt < :cutoff)) "
            + "and r.status <> :running and r.workflowId in :workflowIds "
            + "and (:status is null or r.status = :status) order by r.id")
    List<EtlWorkflowRun> findExpiredByIds(@Param("cutoff") Instant cutoff,
                                          @Param("running") EtlWorkflowRunStatus running,
                                          @Param("workflowIds") List<Long> workflowIds,
                                          @Param("status") EtlWorkflowRunStatus status,
                                          Pageable pageable);

    /**
     * Records a cancel request where the coordinator can see it, whichever node it runs on.
     * Only a RUNNING row is touched; a stale page posting an old run must stay a no-op.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlWorkflowRun r set r.cancelRequestedAt = :at "
            + "where r.id = :runId and r.status = :running and r.cancelRequestedAt is null")
    int requestCancel(@Param("runId") Long runId, @Param("running") EtlWorkflowRunStatus running,
                      @Param("at") Instant at);

    /** Lightweight flag read for the coordinator loop; no entity load per iteration. */
    boolean existsByIdAndCancelRequestedAtIsNotNull(Long runId);
}
