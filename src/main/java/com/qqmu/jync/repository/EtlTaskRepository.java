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

    /** Flip only the schedule flag; never overwrite last-run columns or bump @Version. */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying(clearAutomatically = true,
            flushAutomatically = true)
    @Query("update EtlTask t set t.enabled = :enabled, t.updatedAt = :now, " + "t.optVersion = coalesce(t.optVersion, 0) + 1 where t.id = :id")
    int updateEnabled(@Param("id") Long id, @Param("enabled") boolean enabled,
                      @Param("now") java.time.Instant now);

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

    /**
     * ETL tasks that read or write a database connection. A Kafka target stores a
     * KafkaTarget id in {@code targetDbId}; the id spaces are independent, so only JDBC
     * targets count on the target side.
     */
    @Query("select t from EtlTask t where t.sourceDbId = :id"
            + " or ((t.targetKind is null or t.targetKind <> :kafka) and t.targetDbId = :id)")
    List<EtlTask> findUsingConnection(@Param("id") Long id,
                                      @Param("kafka") com.qqmu.jync.model.EtlTargetKind kafka);

    @Query("select t.id as id, t.name as name from EtlTask t order by t.name")
    List<NameOption> findNameOptions();

    /** Change-log name filter: fuzzy match, id+name only (the list may be long). */
    default List<NameOption> findNameOptionsByNameContaining(String name) {
        return findNameOptionsByNamePattern(LikePatterns.contains(name));
    }

    @Query("select t.id as id, t.name as name from EtlTask t "
            + "where lower(t.name) like :pattern order by t.name")
    List<NameOption> findNameOptionsByNamePattern(@Param("pattern") String pattern);

    /** Remote scope picker: one page of matches instead of every task. */
    default List<NameOption> searchNameOptions(String q,
                                              org.springframework.data.domain.Pageable pageable) {
        return findNameOptionsByPattern(LikePatterns.contains(q), pageable);
    }

    @Query("select t.id as id, t.name as name from EtlTask t "
            + "where lower(t.name) like :pattern order by t.name, t.id")
    List<NameOption> findNameOptionsByPattern(@Param("pattern") String pattern,
                                              org.springframework.data.domain.Pageable pageable);

    @Query("select t.id as id, t.name as name from EtlTask t where t.id in :ids")
    List<NameOption> findNameOptionsByIdIn(@Param("ids") List<Long> ids);

    /** Workflow editor palette: the few task columns shown, never the SQL CLOB. */
    interface PaletteOption {
        Long getId();

        String getName();

        com.qqmu.jync.model.EtlTargetKind getTargetKind();

        String getCronExpression();

        Boolean getEnabled();

        Long getSourceDbId();

        String getOwnerUsername();
    }

    @Query("select t.id as id, t.name as name, t.targetKind as targetKind, "
            + "t.cronExpression as cronExpression, t.enabled as enabled, "
            + "t.sourceDbId as sourceDbId, t.ownerUsername as ownerUsername "
            + "from EtlTask t where t.batchId is null order by t.id desc")
    List<PaletteOption> findPaletteOptions();

    /** Picker rows for copying a standalone task into a batch with the same source/target. */
    interface CopyOption {
        Long getId();

        String getName();

        String getOwnerUsername();
    }

    @Query("select t.id as id, t.name as name, t.ownerUsername as ownerUsername "
            + "from EtlTask t where t.batchId is null "
            + "and t.sourceDbId = :sourceDbId and t.targetDbId = :targetDbId "
            + "and t.targetKind = :kind order by t.name, t.id")
    List<CopyOption> findStandaloneCopyOptionsByKind(
            @Param("sourceDbId") Long sourceDbId,
            @Param("targetDbId") Long targetDbId,
            @Param("kind") com.qqmu.jync.model.EtlTargetKind kind);

    /** Legacy rows with a null targetKind are JDBC tasks. */
    @Query("select t.id as id, t.name as name, t.ownerUsername as ownerUsername "
            + "from EtlTask t where t.batchId is null "
            + "and t.sourceDbId = :sourceDbId and t.targetDbId = :targetDbId "
            + "and t.targetKind is null order by t.name, t.id")
    List<CopyOption> findStandaloneCopyOptionsWithoutKind(@Param("sourceDbId") Long sourceDbId,
                                                          @Param("targetDbId") Long targetDbId);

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
    default List<EtlTaskListRow> searchStandalone(String q, String status,
                                                   List<Long> runningIds, Pageable pageable) {
        return searchStandaloneByPattern(LikePatterns.contains(q), status, runningIds, pageable);
    }

    @Query("select new com.qqmu.jync.repository.EtlTaskListRow(t.id, t.name, t.description, t.batchId, t.sourceDbId, t.targetDbId, t.targetKind, t.targetTable, t.writeMode, t.cronExpression, t.enabled, t.lastRunTime, t.lastRunSuccess, t.lastRunResult, t.ownerUsername) from EtlTask t where t.batchId is null "
            + "and lower(t.name) like :pattern "
            + "and (:status = 'ALL' "
            + " or (:status = 'MANUAL' and (t.cronExpression is null or coalesce(length(trim(t.cronExpression)), 0) = 0)) "
            + " or (:status = 'ENABLED' and t.enabled = true "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'DISABLED' and t.enabled = false "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'RUNNING' and t.id in :runningIds)) "
            + "order by t.id desc")
    List<EtlTaskListRow> searchStandaloneByPattern(@Param("pattern") String pattern,
                                                   @Param("status") String status,
                                                   @Param("runningIds") List<Long> runningIds,
                                                   Pageable pageable);

    default long countStandalone(String q, String status, List<Long> runningIds) {
        return countStandaloneByPattern(LikePatterns.contains(q), status, runningIds);
    }

    @Query("select count(t) from EtlTask t where t.batchId is null "
            + "and lower(t.name) like :pattern "
            + "and (:status = 'ALL' "
            + " or (:status = 'MANUAL' and (t.cronExpression is null or coalesce(length(trim(t.cronExpression)), 0) = 0)) "
            + " or (:status = 'ENABLED' and t.enabled = true "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'DISABLED' and t.enabled = false "
            + "     and t.cronExpression is not null and coalesce(length(trim(t.cronExpression)), 0) > 0) "
            + " or (:status = 'RUNNING' and t.id in :runningIds))")
    long countStandaloneByPattern(@Param("pattern") String pattern,
                                  @Param("status") String status,
                                  @Param("runningIds") List<Long> runningIds);

    long countByBatchId(Long batchId);

    /** Expanded members filtered by name or target table; sorting is applied through Pageable. */
    default List<EtlTaskListRow> searchMembers(Long batchId, String q, Pageable pageable) {
        return searchMembersByPattern(batchId, LikePatterns.contains(q), pageable);
    }

    @Query("select new com.qqmu.jync.repository.EtlTaskListRow(t.id, t.name, t.description, t.batchId, t.sourceDbId, t.targetDbId, t.targetKind, t.targetTable, t.writeMode, t.cronExpression, t.enabled, t.lastRunTime, t.lastRunSuccess, t.lastRunResult, t.ownerUsername, t.draftFlag) from EtlTask t where t.batchId = :batchId and ("
            + "(lower(t.name) like :pattern or lower(t.targetTable) like :pattern))")
    List<EtlTaskListRow> searchMembersByPattern(@Param("batchId") Long batchId,
                                                @Param("pattern") String pattern,
                                                Pageable pageable);

    default long countMembers(Long batchId, String q) {
        return countMembersByPattern(batchId, LikePatterns.contains(q));
    }

    @Query("select count(t) from EtlTask t where t.batchId = :batchId and ("
            + "(lower(t.name) like :pattern or lower(t.targetTable) like :pattern))")
    long countMembersByPattern(@Param("batchId") Long batchId,
                               @Param("pattern") String pattern);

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

    /** Member ids only, for retry selection without loading SQL/target CLOB columns. */
    @Query("select t.id from EtlTask t where t.batchId = :batchId order by t.id")
    List<Long> findIdsByBatchId(@Param("batchId") Long batchId);
    /** Lightweight member rows for the batch detail/edit pages; never loads long SQL bodies. */
    @Query("select new com.qqmu.jync.repository.EtlBatchMemberRow(t.id, t.name, t.targetTable, "
            + "t.writeMode, t.lastRunTime, t.lastRunSuccess, t.lastRunResult, t.draftFlag) "
            + "from EtlTask t where t.batchId = :batchId "
            + "order by t.id asc")
    List<EtlBatchMemberRow> findBatchMemberRows(@Param("batchId") Long batchId);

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
