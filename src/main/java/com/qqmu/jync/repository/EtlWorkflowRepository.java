package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflow;

@Transactional(readOnly = true)
public interface EtlWorkflowRepository extends JpaRepository<EtlWorkflow, Long> {

    Optional<EtlWorkflow> findByName(String name);

    /** Change-log name filter: fuzzy, newest irrelevant; callers only need id/name. */
    List<EtlWorkflow> findByNameContainingIgnoreCase(String name);

    List<EtlWorkflow> findByEnabledTrue();

    List<EtlWorkflow> findAllByOrderByNameAsc();

    @Transactional
    @Modifying
    @Query("update EtlWorkflow w set w.ownerUsername = :newName"
            + " where w.ownerUsername = :oldName")
    int renameOwner(@Param("oldName") String oldName, @Param("newName") String newName);

    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from EtlWorkflow e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
