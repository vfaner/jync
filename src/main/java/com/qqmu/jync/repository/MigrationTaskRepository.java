package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.MigrationTask;
import com.qqmu.jync.model.MigrationType;

@Transactional(readOnly = true)
public interface MigrationTaskRepository extends JpaRepository<MigrationTask, Long> {

    /** Label-and-type projection; the run-history screen never reads the task's options. */
    interface NameOption {
        Long getId();

        String getName();

        MigrationType getType();
    }

    @Query("select m.id as id, m.name as name, m.type as type from MigrationTask m"
            + " order by m.id desc")
    List<NameOption> findNameOptions();

    List<MigrationTask> findByTypeOrderByIdDesc(MigrationType type);

    /** The newest tasks first, for the AI assistant's name lookup across every type. */
    List<MigrationTask> findAllByOrderByIdDesc();

    List<MigrationTask> findByEnabledTrueAndType(MigrationType type);

    List<MigrationTask> findByEnabledTrue();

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

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from MigrationTask e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
