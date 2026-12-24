package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;

@Transactional(readOnly = true)
public interface DatabaseConfigRepository extends JpaRepository<DatabaseConfig, Long> {

    /** The two columns the Prometheus label map needs; the entity carries the credentials. */
    interface IdAndName {
        Long getId();

        String getName();
    }

    Optional<DatabaseConfig> findByName(String name);

    @Query("select c.id as id, c.name as name from DatabaseConfig c")
    List<IdAndName> findAllIdAndName();

    /** Workflow SCRIPT palette: identity/type/ownership only, never credentials or URLs. */
    interface PaletteOption {
        Long getId();

        String getName();

        com.qqmu.jync.model.DatabaseType getType();

        com.qqmu.jync.model.DatabaseType.DialectFamily getDialectFamily();

        ConnectionRole getRole();

        String getOwnerUsername();
    }

    @Query("select c.id as id, c.name as name, c.type as type, "
            + "c.dialectFamily as dialectFamily, c.role as role, "
            + "c.ownerUsername as ownerUsername from DatabaseConfig c")
    List<PaletteOption> findPaletteOptions();

    List<DatabaseConfig> findAllByOrderByNameAsc();

    Page<DatabaseConfig> findByRoleOrderByNameAsc(ConnectionRole role, Pageable pageable);

    Page<DatabaseConfig> findByRoleAndNameContainingIgnoreCaseOrderByNameAsc(
            ConnectionRole role, String name, Pageable pageable);

    long countByRole(ConnectionRole role);

    List<DatabaseConfig> findByRoleOrderByNameAsc(ConnectionRole role);

    /** Moves every resource this account owns to its new sign-in name (see UserAdminService). */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying
    @org.springframework.data.jpa.repository.Query(
            "update DatabaseConfig c set c.ownerUsername = :newName"
            + " where c.ownerUsername = :oldName")
    int renameOwner(@org.springframework.data.repository.query.Param("oldName") String oldName,
                    @org.springframework.data.repository.query.Param("newName") String newName);

    /** Resources this account owns; the user page shows it and the delete guard needs it. */
    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from DatabaseConfig e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
