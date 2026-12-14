package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlTask;

@Transactional(readOnly = true)
public interface EtlTaskRepository extends JpaRepository<EtlTask, Long> {

    boolean existsByTargetKindAndTargetDbId(com.qqmu.jync.model.EtlTargetKind targetKind,
                                            Long targetDbId);

    List<EtlTask> findByTargetKindAndTargetDbId(
            com.qqmu.jync.model.EtlTargetKind targetKind, Long targetDbId);

    /**
     * Label-only projection for pickers and name maps. A full {@code findAll()} drags every
     * task's SQL body and variables along; these screens only print the name.
     */
    interface NameOption {
        Long getId();

        String getName();
    }

    @Query("select t.id as id, t.name as name from EtlTask t order by t.name")
    List<NameOption> findNameOptions();

    /** Change-log name filter: fuzzy match, id+name only (the list may be long). */
    @Query("select t.id as id, t.name as name from EtlTask t "
            + "where lower(t.name) like lower(concat('%', cast(:name as string), '%')) "
            + "order by t.name")
    List<NameOption> findNameOptionsByNameContaining(@Param("name") String name);

    @Query("select t.id as id, t.name as name from EtlTask t where t.id in :ids")
    List<NameOption> findNameOptionsByIdIn(@Param("ids") List<Long> ids);

    List<EtlTask> findAllByOrderByIdDesc();

    /**
     * Workflow JSON import resolves nodes by task name, like the CSV templates do. Task
     * names are not unique; import filters these by ownership and refuses an ambiguous match
     * instead of letting a single-result query throw.
     */
    List<EtlTask> findAllByName(String name);

    /** The assistant lists at most ten; filter and limit in the query, not after loading all. */
    List<EtlTask> findTop10ByOrderByIdDesc();

    List<EtlTask> findTop10ByNameContainingIgnoreCaseOrderByIdDesc(String name);

    /**
     * The ETL list's task tab: standalone tasks, optional name search and status filter.
     * {@code status} is ALL / MANUAL / ENABLED / DISABLED / RUNNING; RUNNING matches the ids
     * this node or another node currently holds.
     */
    @Query("select new com.qqmu.jync.repository.EtlTaskListRow(t.id, t.name, t.description, t.batchId, t.sourceDbId, t.targetDbId, t.targetKind, t.targetTable, t.writeMode, t.cronExpression, t.enabled, t.lastRunTime, t.lastRunSuccess, t.lastRunResult, t.ownerUsername) from EtlTask t where t.batchId is null "
            + "and (:q is null or lower(t.name) like lower(concat('%', cast(:q as string), '%'))) "
            + "and (:status = 'ALL' "
            + " or (:status = 'MANUAL' and (t.cronExpression is null or coalesce(length(trim(t.cronExpression)), 0) = 0)) "
            + " or (:status = 'ENABLED' and t.enabled = true "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'DISABLED' and t.enabled = false "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'RUNNING' and t.id in :runningIds)) "
            + "order by t.id desc")
    List<EtlTaskListRow> searchStandalone(@Param("q") String q, @Param("status") String status,
                                          @Param("runningIds") List<Long> runningIds,
                                          Pageable pageable);

    @Query("select count(t) from EtlTask t where t.batchId is null "
            + "and (:q is null or lower(t.name) like lower(concat('%', cast(:q as string), '%'))) "
            + "and (:status = 'ALL' "
            + " or (:status = 'MANUAL' and (t.cronExpression is null or coalesce(length(trim(t.cronExpression)), 0) = 0)) "
            + " or (:status = 'ENABLED' and t.enabled = true "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'DISABLED' and t.enabled = false "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'RUNNING' and t.id in :runningIds))")
    long countStandalone(@Param("q") String q, @Param("status") String status,
                         @Param("runningIds") List<Long> runningIds);

    long countByBatchId(Long batchId);

    /** Expanded members filtered by name or target table; sorting is applied through Pageable. */
    @Query("select new com.qqmu.jync.repository.EtlTaskListRow(t.id, t.name, t.description, t.batchId, t.sourceDbId, t.targetDbId, t.targetKind, t.targetTable, t.writeMode, t.cronExpression, t.enabled, t.lastRunTime, t.lastRunSuccess, t.lastRunResult, t.ownerUsername) from EtlTask t where t.batchId = :batchId and (:q is null "
            + "or lower(t.name) like lower(concat('%', cast(:q as string), '%')) "
            + "or lower(t.targetTable) like lower(concat('%', cast(:q as string), '%')))")
    List<EtlTaskListRow> searchMembers(@Param("batchId") Long batchId, @Param("q") String q,
                                       Pageable pageable);

    @Query("select count(t) from EtlTask t where t.batchId = :batchId and (:q is null "
            + "or lower(t.name) like lower(concat('%', cast(:q as string), '%')) "
            + "or lower(t.targetTable) like lower(concat('%', cast(:q as string), '%')))")
    long countMembers(@Param("batchId") Long batchId, @Param("q") String q);

    /** The "N tables" badge for the visible batch cards, in one grouped query. */
    interface BatchMemberCount {
        Long getBatchId();

        long getTotal();
    }

    @Query("select t.batchId as batchId, count(t) as total from EtlTask t "
            + "where t.batchId in :batchIds group by t.batchId")
    List<BatchMemberCount> countByBatchIds(@Param("batchIds") List<Long> batchIds);

    /** Standalone tasks only; batch members inherit their schedule from the batch. */
    List<EtlTask> findByEnabledTrueAndBatchIdIsNull();

    /** Only the columns the alert evaluator reads; task SQL/variables are never loaded. */
    interface EtlAlertView {
        Long getId();

        String getName();

        Boolean getEnabled();

        String getCronExpression();

        java.time.Instant getLastRunTime();

        Boolean getLastRunSuccess();

        String getLastRunResult();
    }

    @Query("select t.id as id, t.name as name, t.enabled as enabled, "
            + "t.cronExpression as cronExpression, t.lastRunTime as lastRunTime, "
            + "t.lastRunSuccess as lastRunSuccess, t.lastRunResult as lastRunResult "
            + "from EtlTask t")
    List<EtlAlertView> findAllForAlerting();

    boolean existsByBatchId(Long batchId);

    List<EtlTask> findByBatchIdOrderByIdAsc(Long batchId);

    long countByEnabledTrue();

    @Query("select new com.qqmu.jync.repository.EtlTaskFailureOwner("
            + "t.id, t.name, t.batchId, t.lastRunTime, t.lastRunResult) from EtlTask t "
            + "where t.id in :ids")
    List<EtlTaskFailureOwner> findFailureOwners(@Param("ids") List<Long> ids);

    /** Moves every resource this account owns to its new sign-in name (see UserAdminService). */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying
    @org.springframework.data.jpa.repository.Query(
            "update EtlTask t set t.ownerUsername = :newName"
            + " where t.ownerUsername = :oldName")
    int renameOwner(@org.springframework.data.repository.query.Param("oldName") String oldName,
                    @org.springframework.data.repository.query.Param("newName") String newName);

    /** Resources this account owns; the user page shows it and the delete guard needs it. */
    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from EtlTask e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
