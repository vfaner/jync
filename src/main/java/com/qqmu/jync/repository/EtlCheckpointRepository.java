package com.qqmu.jync.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlCheckpoint;

@Transactional(readOnly = true)
public interface EtlCheckpointRepository extends JpaRepository<EtlCheckpoint, Long> {

    Optional<EtlCheckpoint> findByTaskId(Long taskId);

    @Transactional
    void deleteByTaskId(Long taskId);
}
