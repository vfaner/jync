package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.MigrationRun;
import com.qqmu.jync.model.MigrationRunStatus;

@Transactional(readOnly = true)
public interface MigrationRunRepository extends JpaRepository<MigrationRun, Long> {

    List<MigrationRun> findTop50ByMigrationTaskIdOrderByStartedAtDesc(Long taskId);

    List<MigrationRun> findByStatus(MigrationRunStatus status);

    long countByMigrationTaskIdAndStatus(Long taskId, MigrationRunStatus status);

    long countByStatus(MigrationRunStatus status);

    /**
     * Operator purge. A run still marked RUNNING is left alone: its owner updates the row when
     * it finishes, and deleting it mid-flight would lose that terminal state.
     */
    @org.springframework.data.jpa.repository.Modifying
    @Transactional
    @org.springframework.data.jpa.repository.Query(
            "delete from MigrationRun r where r.startedAt < :cutoff "
            + "and r.status <> :running "
            + "and (:status is null or r.status = :status)")
    int purgeBefore(@org.springframework.data.repository.query.Param("cutoff") java.time.Instant cutoff,
                    @org.springframework.data.repository.query.Param("status") MigrationRunStatus status,
                    @org.springframework.data.repository.query.Param("running")
                    MigrationRunStatus running);

    Page<MigrationRun> findAllByOrderByStartedAtDesc(Pageable pageable);

    Page<MigrationRun> findByStatusOrderByStartedAtDesc(MigrationRunStatus status,
                                                        Pageable pageable);
}
