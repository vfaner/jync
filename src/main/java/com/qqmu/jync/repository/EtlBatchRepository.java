package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlBatch;

@Transactional(readOnly = true)
public interface EtlBatchRepository extends JpaRepository<EtlBatch, Long> {

    List<EtlBatch> findAllByOrderByIdDesc();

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
