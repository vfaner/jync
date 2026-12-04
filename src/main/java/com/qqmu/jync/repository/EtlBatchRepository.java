package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlBatch;

@Transactional(readOnly = true)
public interface EtlBatchRepository extends JpaRepository<EtlBatch, Long> {

    /** Label-only projection; see {@link EtlTaskRepository.NameOption}. */
    interface NameOption {
        Long getId();

        String getName();
    }

    @Query("select b.id as id, b.name as name from EtlBatch b order by b.name")
    List<NameOption> findNameOptions();

    List<EtlBatch> findAllByOrderByIdDesc();

    /** The assistant lists at most ten; filter and limit in the query, not after loading all. */
    List<EtlBatch> findTop10ByOrderByIdDesc();

    List<EtlBatch> findTop10ByNameContainingIgnoreCaseOrderByIdDesc(String name);

    List<EtlBatch> findAllByOrderByIdDesc(Pageable pageable);

    List<EtlBatch> findByEnabledTrue();

    long countByEnabledTrue();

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
}
