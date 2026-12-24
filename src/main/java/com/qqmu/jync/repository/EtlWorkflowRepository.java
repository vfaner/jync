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

    /** Label-only projection for pickers and name maps. */
    interface NameOption {
        Long getId();

        String getName();
    }

    /** Remote scope picker: one page of matches instead of every workflow. */
    default List<NameOption> searchNameOptions(String q,
                                              org.springframework.data.domain.Pageable pageable) {
        return findNameOptionsByPattern(LikePatterns.contains(q), pageable);
    }

    @Query("select w.id as id, w.name as name from EtlWorkflow w "
            + "where lower(w.name) like :pattern order by w.name, w.id")
    List<NameOption> findNameOptionsByPattern(@Param("pattern") String pattern,
                                              org.springframework.data.domain.Pageable pageable);

    @Query("select w.id as id, w.name as name from EtlWorkflow w where w.id = :id")
    Optional<NameOption> findNameOptionById(@Param("id") Long id);

    @Query("select w.id as id, w.name as name from EtlWorkflow w where w.id in :ids")
    List<NameOption> findNameOptionsByIdIn(@Param("ids") java.util.Collection<Long> ids);

    /** Change-log name filter: fuzzy, newest irrelevant; callers only need id/name. */
    List<EtlWorkflow> findByNameContainingIgnoreCase(String name);

    List<EtlWorkflow> findByEnabledTrue();

    List<EtlWorkflow> findAllByOrderByNameAsc();

    /** Label-only projection for report lists and pickers. */
    @Query("select w.id as id, w.name as name from EtlWorkflow w order by w.name")
    List<NameOption> findNameOptions();

    @Transactional
    @Modifying
    @Query("update EtlWorkflow w set w.ownerUsername = :newName"
            + " where w.ownerUsername = :oldName")
    int renameOwner(@Param("oldName") String oldName, @Param("newName") String newName);

    /**
     * Sets the queued firing marker without writing back the caller's stale snapshot of the
     * workflow (name/cron/enabled edits made meanwhile must survive the scheduling race).
     */
    @Transactional
    @Modifying
    @Query("update EtlWorkflow w set w.queuedAt = :queuedAt, w.queuedTrigger = :trigger"
            + " where w.id = :id and w.enabled = true and w.queuedAt is null")
    int queueIfIdle(@Param("id") Long id, @Param("queuedAt") java.time.Instant queuedAt,
                    @Param("trigger") String trigger);

    /** Clears only the queued marker columns, never the rest of a concurrent edit. */
    @Transactional
    @Modifying
    @Query("update EtlWorkflow w set w.queuedAt = null, w.queuedTrigger = null"
            + " where w.id = :id")
    int clearQueued(@Param("id") Long id);

    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from EtlWorkflow e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
