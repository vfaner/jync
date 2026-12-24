package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.Project;

@Transactional(readOnly = true)
public interface ProjectRepository extends JpaRepository<Project, Long> {

    /** The two columns the Prometheus label map needs; the entity carries a large text field. */
    interface IdAndName {
        Long getId();

        String getName();
    }

    Optional<Project> findByName(String name);

    /** MQ-source conflict checks only need MQ-source projects; parsing every row's config is wasted work. */
    List<Project> findBySourceKind(com.qqmu.jync.model.SyncSourceKind sourceKind);

    @Query("select p.id as id, p.name as name from Project p")
    List<IdAndName> findAllIdAndName();

    /** Remote scope picker: one page of matches instead of every project. */
    default List<IdAndName> searchIdAndName(String q,
                                            org.springframework.data.domain.Pageable pageable) {
        return searchIdAndNameByPattern(LikePatterns.contains(q), pageable);
    }

    @Query("select p.id as id, p.name as name from Project p "
            + "where lower(p.name) like :pattern order by p.name, p.id")
    List<IdAndName> searchIdAndNameByPattern(@Param("pattern") String pattern,
                                             org.springframework.data.domain.Pageable pageable);

    @Query("select p.id as id, p.name as name from Project p where p.id = :id")
    Optional<IdAndName> findIdAndNameById(@Param("id") Long id);

    @Query("select p.id as id, p.name as name from Project p where p.id in :ids")
    List<IdAndName> findIdAndNameByIdIn(@Param("ids") java.util.Collection<Long> ids);

    /** Id, name and sync_config only, for the Prometheus per-project tuning gauge. */
    interface IdNameConfig {
        Long getId();

        String getName();

        String getSyncConfig();
    }

    @Query("select p.id as id, p.name as name, p.syncConfig as syncConfig from Project p")
    List<IdNameConfig> findAllIdNameConfig();

    /** ownerUsername -> resource count, for the user list's grouped ownership totals. */
    interface OwnerCount {
        String getOwnerUsername();

        long getTotal();
    }

    /**
     * The list/overview scalars without the {@code sync_config} LOB. The dashboard polls
     * every 10 s; loading every project's multi-KB config just to read name/id/description/
     * enabled was the dominant metadata-store read.
     */
    interface ProjectView {
        Long getId();

        String getName();

        String getDescription();

        Boolean getEnabled();

        java.time.Instant getUpdatedAt();

        com.qqmu.jync.model.SyncSourceKind getSourceKind();

        com.qqmu.jync.model.SyncTargetKind getTargetKind();
    }

    @Query("select p.id as id, p.name as name, p.description as description,"
            + " p.enabled as enabled, p.updatedAt as updatedAt,"
            + " p.sourceKind as sourceKind, p.targetKind as targetKind"
            + " from Project p order by p.id")
    List<ProjectView> findAllProjectViews();

    /** Open API project list: filter and page in SQL instead of loading every project. */
    default List<ProjectView> searchProjectViews(String q,
                                                 org.springframework.data.domain.Pageable pageable) {
        return searchProjectViewsByPattern(LikePatterns.contains(q), pageable);
    }

    @Query("select p.id as id, p.name as name, p.description as description,"
            + " p.enabled as enabled, p.updatedAt as updatedAt,"
            + " p.sourceKind as sourceKind, p.targetKind as targetKind"
            + " from Project p"
            + " where lower(p.name) like :pattern order by p.id")
    List<ProjectView> searchProjectViewsByPattern(@Param("pattern") String pattern,
                                                  org.springframework.data.domain.Pageable pageable);

    default long countProjectViews(String q) {
        return countProjectViewsByPattern(LikePatterns.contains(q));
    }

    @Query("select count(p) from Project p where lower(p.name) like :pattern")
    long countProjectViewsByPattern(@Param("pattern") String pattern);

    /** Two scalars the metrics poll needs; avoids loading the sync_config LOB every 3 s. */
    interface Access {
        Boolean getEnabled();

        String getOwnerUsername();
    }

    @Query("select p.enabled as enabled, p.ownerUsername as ownerUsername"
            + " from Project p where p.id = :id")
    Optional<Access> findAccessById(@Param("id") Long id);

    /** The config JSON alone, for the dashboard's selected-table count on a cache miss. */
    @Query("select p.syncConfig from Project p where p.id = :id")
    String findSyncConfigById(@Param("id") Long id);

    /** Dropdown + ownership projection; avoids loading the large {@code sync_config} LOB. */
    interface IdNameOwner {
        Long getId();

        String getName();

        String getOwnerUsername();
    }

    @Query("select p.id as id, p.name as name, p.ownerUsername as ownerUsername"
            + " from Project p order by p.name asc")
    List<IdNameOwner> findAllIdNameOwner();

    List<Project> findByEnabledTrue();

    /** Disabled projects' id + config only, for the PG slot maintenance sweep. */
    interface IdAndConfig {
        Long getId();

        String getSyncConfig();
    }

    @Query("select p.id as id, p.syncConfig as syncConfig from Project p where p.enabled = false")
    List<IdAndConfig> findDisabledIdAndConfig();

    /** The sampler only needs the ids; the entity carries the large sync_config text. */
    @Query("select p.id from Project p where p.enabled = true")
    List<Long> findIdsByEnabledTrue();

    long countByNameContainingIgnoreCase(String name);

    List<Project> findByNameContainingIgnoreCase(String name, org.springframework.data.domain.Pageable pageable);

    long countByEnabledTrue();

    List<Project> findBySourceDbIdOrTargetDbId(Long sourceDbId, Long targetDbId);

    List<Project> findBySourceDbId(Long sourceDbId);

    List<Project> findByTargetDbId(Long targetDbId);

    boolean existsByTargetRedisId(Long targetRedisId);

    List<Project> findByTargetRedisId(Long targetRedisId);

    boolean existsByTargetKafkaId(Long targetKafkaId);

    List<Project> findByTargetKafkaId(Long targetKafkaId);

    boolean existsBySourceKafkaId(Long sourceKafkaId);

    List<Project> findBySourceKafkaId(Long sourceKafkaId);

    /**
     * Compare-and-set for the auto-sync delta write: succeeds only when the row's
     * {@code updated_at} still matches the snapshot this merge was built from. A concurrent
     * operator save bumps {@code updated_at}, making the update a no-op so the caller can
     * re-read and merge again instead of overwriting the operator's changes.
     */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying(clearAutomatically = true,
            flushAutomatically = true)
    @Query("update Project p set p.syncConfig = :syncConfig, p.updatedAt = :now "
            + "where p.id = :id and ((:expected is null and p.updatedAt is null) "
            + "or p.updatedAt = :expected)")
    int compareAndSetSyncConfig(@Param("id") Long id,
                                @Param("expected") java.time.Instant expected,
                                @Param("now") java.time.Instant now,
                                @Param("syncConfig") String syncConfig);

    /** Moves every resource this account owns to its new sign-in name (see UserAdminService). */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying
    @org.springframework.data.jpa.repository.Query(
            "update Project p set p.ownerUsername = :newName"
            + " where p.ownerUsername = :oldName")
    int renameOwner(@org.springframework.data.repository.query.Param("oldName") String oldName,
                    @org.springframework.data.repository.query.Param("newName") String newName);

    /** Resources this account owns; the user page shows it and the delete guard needs it. */
    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from Project e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
