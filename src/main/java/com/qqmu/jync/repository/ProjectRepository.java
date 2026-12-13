package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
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
}
