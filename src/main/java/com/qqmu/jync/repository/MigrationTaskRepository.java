package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.MigrationTask;
import com.qqmu.jync.model.MigrationType;

@Transactional(readOnly = true)
public interface MigrationTaskRepository extends JpaRepository<MigrationTask, Long> {

    List<MigrationTask> findByTypeOrderByIdDesc(MigrationType type);

    /** The newest tasks first, for the AI assistant's name lookup across every type. */
    List<MigrationTask> findAllByOrderByIdDesc();

    List<MigrationTask> findByEnabledTrueAndType(MigrationType type);

    long countByType(MigrationType type);

    long countBySourceConnectionIdOrTargetConnectionId(Long source, Long target);

    /** Moves every resource this account owns to its new sign-in name (see UserAdminService). */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying
    @org.springframework.data.jpa.repository.Query(
            "update MigrationTask m set m.ownerUsername = :newName"
            + " where m.ownerUsername = :oldName")
    int renameOwner(@org.springframework.data.repository.query.Param("oldName") String oldName,
                    @org.springframework.data.repository.query.Param("newName") String newName);

    /** Resources this account owns; the user page shows it and the delete guard needs it. */
    long countByOwnerUsername(String ownerUsername);
}
