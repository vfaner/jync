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

    Page<MigrationRun> findAllByOrderByStartedAtDesc(Pageable pageable);

    Page<MigrationRun> findByStatusOrderByStartedAtDesc(MigrationRunStatus status,
                                                        Pageable pageable);
}
