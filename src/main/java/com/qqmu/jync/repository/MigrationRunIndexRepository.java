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
}
