package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlBatch;

@Transactional(readOnly = true)
public interface EtlBatchRepository extends JpaRepository<EtlBatch, Long> {

    /** Flip only the schedule flag; never overwrite last-run columns or bump @Version. */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying(clearAutomatically = true,
            flushAutomatically = true)
    @Query("update EtlBatch b set b.enabled = :enabled, b.updatedAt = :now, " + "b.optVersion = coalesce(b.optVersion, 0) + 1 where b.id = :id")
    int updateEnabled(@Param("id") Long id, @Param("enabled") boolean enabled,
                      @Param("now") java.time.Instant now);

    boolean existsByTargetKindAndTargetDbId(com.qqmu.jync.model.EtlTargetKind targetKind,
                                            Long targetDbId);

    /** Configured per-batch parallelism overrides grouped by worker count. */
    interface ParallelismCount {
        Integer getParallelism();

        long getTotal();
    }

    @Query("select b.parallelism as parallelism, count(b) as total from EtlBatch b"
            + " where b.parallelism is not null group by b.parallelism order by b.parallelism")
    List<ParallelismCount> countParallelismOverrides();

    /** Label-only projection; see {@link EtlTaskRepository.NameOption}. */
    interface NameOption {
        Long getId();

        String getName();
    }

    /** ETL batches that read or write a database connection (Kafka targets excluded). */
    @Query("select b from EtlBatch b where b.sourceDbId = :id"
            + " or ((b.targetKind is null or b.targetKind <> :kafka) and b.targetDbId = :id)")
    List<EtlBatch> findUsingConnection(@Param("id") Long id,
                                       @Param("kafka") com.qqmu.jync.model.EtlTargetKind kafka);

    @Query("select b.id as id, b.name as name from EtlBatch b order by b.name")
    List<NameOption> findNameOptions();

    /** Change-log name filter: fuzzy match, id+name only (the list may be long). */
    default List<NameOption> findNameOptionsByNameContaining(String name) {
        return findNameOptionsByNamePattern(LikePatterns.contains(name));
    }

    @Query("select b.id as id, b.name as name from EtlBatch b "
            + "where lower(b.name) like :pattern order by b.name")
    List<NameOption> findNameOptionsByNamePattern(@Param("pattern") String pattern);

    /** Remote scope picker: one page of matches instead of every batch. */
    default List<NameOption> searchNameOptions(String q,
                                              org.springframework.data.domain.Pageable pageable) {
        return findNameOptionsByPattern(LikePatterns.contains(q), pageable);
    }

    @Query("select b.id as id, b.name as name from EtlBatch b "
            + "where lower(b.name) like :pattern order by b.name, b.id")
    List<NameOption> findNameOptionsByPattern(@Param("pattern") String pattern,
                                              org.springframework.data.domain.Pageable pageable);

    @Query("select b.id as id, b.name as name from EtlBatch b where b.id in :ids")
    List<NameOption> findNameOptionsByIdIn(@Param("ids") List<Long> ids);

    /** The assistant lists at most ten; filter and limit in the query, not after loading all. */
    List<EtlBatch> findTop10ByOrderByIdDesc();

    List<EtlBatch> findTop10ByNameContainingIgnoreCaseOrderByIdDesc(String name);

    /** The ETL list's batch tab: optional name search and status filter, one page at a time. */
    default List<EtlBatch> searchBatches(String q, String status, List<Long> runningIds,
                                         Pageable pageable) {
        return searchBatchesByPattern(LikePatterns.contains(q), status, runningIds, pageable);
    }

    @Query("select b from EtlBatch b where lower(b.name) like :pattern "
            + "and (:status = 'ALL' "
            + " or (:status = 'MANUAL' and (b.cronExpression is null or coalesce(length(trim(b.cronExpression)), 0) = 0)) "
            + " or (:status = 'ENABLED' and b.enabled = true "
            + "     and b.cronExpression is not null and coalesce(length(trim(b.cronExpression)), 0) > 0) "
            + " or (:status = 'DISABLED' and b.enabled = false "
            + "     and b.cronExpression is not null and coalesce(length(trim(b.cronExpression)), 0) > 0) "
            + " or (:status = 'RUNNING' and b.id in :runningIds)) "
            + "order by b.id desc")
    List<EtlBatch> searchBatchesByPattern(@Param("pattern") String pattern,
                                          @Param("status") String status,
                                          @Param("runningIds") List<Long> runningIds,
                                          Pageable pageable);

    default long countBatches(String q, String status, List<Long> runningIds) {
        return countBatchesByPattern(LikePatterns.contains(q), status, runningIds);
    }

    @Query("select count(b) from EtlBatch b where lower(b.name) like :pattern "
            + "and (:status = 'ALL' "
            + " or (:status = 'MANUAL' and (b.cronExpression is null or coalesce(length(trim(b.cronExpression)), 0) = 0)) "
            + " or (:status = 'ENABLED' and b.enabled = true "
            + "     and b.cronExpression is not null and coalesce(length(trim(b.cronExpression)), 0) > 0) "
            + " or (:status = 'DISABLED' and b.enabled = false "
            + "     and b.cronExpression is not null and coalesce(length(trim(b.cronExpression)), 0) > 0) "
            + " or (:status = 'RUNNING' and b.id in :runningIds))")
    long countBatchesByPattern(@Param("pattern") String pattern,
                               @Param("status") String status,
                               @Param("runningIds") List<Long> runningIds);

    List<EtlBatch> findByEnabledTrue();

    long countByEnabledTrue();

    @Query("select new com.qqmu.jync.repository.EtlBatchFailureOwner("
            + "b.id, b.name, b.lastRunTime, b.lastRunResult) from EtlBatch b where b.id in :ids")
    List<EtlBatchFailureOwner> findFailureOwners(@Param("ids") List<Long> ids);

    /** Moves every resource this account owns to its new sign-in name (see UserAdminService). */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying
    @org.springframework.data.jpa.repository.Query(
            "update EtlBatch b set b.ownerUsername = :newName"
            + " where b.ownerUsername = :oldName")
    int renameOwner(@org.springframework.data.repository.query.Param("oldName") String oldName,
                    @org.springframework.data.repository.query.Param("newName") String newName);

    /** Resources this account owns; the user page shows it and the delete guard needs it. */
    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from EtlBatch e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
