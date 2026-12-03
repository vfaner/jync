package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.MigrationRunIndex;

@Transactional(readOnly = true)
public interface MigrationRunIndexRepository extends JpaRepository<MigrationRunIndex, Long> {

    List<MigrationRunIndex> findByRunIdOrderByIdAsc(Long runId);

    @Transactional
    void deleteByRunId(Long runId);

    /** Drops the per-index evidence of the runs the run-table purge is about to delete. */
    @org.springframework.data.jpa.repository.Modifying
    @Transactional
    @org.springframework.data.jpa.repository.Query(
            "delete from MigrationRunIndex i where i.runId in (select r.id from MigrationRun r "
            + "where r.startedAt < :cutoff and r.status <> :running "
            + "and (:status is null or r.status = :status))")
    int purgeBefore(@org.springframework.data.repository.query.Param("cutoff") java.time.Instant cutoff,
                    @org.springframework.data.repository.query.Param("status")
                    com.qqmu.jync.model.MigrationRunStatus status,
                    @org.springframework.data.repository.query.Param("running")
                    com.qqmu.jync.model.MigrationRunStatus running);
}
