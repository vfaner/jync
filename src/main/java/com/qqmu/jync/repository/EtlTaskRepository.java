package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlTask;

@Transactional(readOnly = true)
public interface EtlTaskRepository extends JpaRepository<EtlTask, Long> {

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

    List<EtlTask> findAllByOrderByIdDesc();

    /** Standalone tasks only; batch members inherit their schedule from the batch. */
    List<EtlTask> findByEnabledTrueAndBatchIdIsNull();

    List<EtlTask> findByBatchIdOrderByIdAsc(Long batchId);

    long countByEnabledTrue();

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
}
