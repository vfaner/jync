package com.qqmu.jync.repository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.MigrationConnection;
import com.qqmu.jync.model.MigrationConnectionKind;

@Transactional(readOnly = true)
public interface MigrationConnectionRepository extends JpaRepository<MigrationConnection, Long> {

    Optional<MigrationConnection> findByName(String name);

    List<MigrationConnection> findAllByOrderByNameAsc();

    Page<MigrationConnection> findAllByOrderByNameAsc(Pageable pageable);

    List<MigrationConnection> findByKindInOrderByNameAsc(Collection<MigrationConnectionKind> kinds);

    /** Moves every resource this account owns to its new sign-in name (see UserAdminService). */
    @Transactional
    @org.springframework.data.jpa.repository.Modifying
    @org.springframework.data.jpa.repository.Query(
            "update MigrationConnection n set n.ownerUsername = :newName"
            + " where n.ownerUsername = :oldName")
    int renameOwner(@org.springframework.data.repository.query.Param("oldName") String oldName,
                    @org.springframework.data.repository.query.Param("newName") String newName);

    /** Resources this account owns; the user page shows it and the delete guard needs it. */
    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from MigrationConnection e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
