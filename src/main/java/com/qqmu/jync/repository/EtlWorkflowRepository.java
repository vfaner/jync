package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflow;

@Transactional(readOnly = true)
public interface EtlWorkflowRepository extends JpaRepository<EtlWorkflow, Long> {

    Optional<EtlWorkflow> findByName(String name);

    /** Change-log name filter: fuzzy, newest irrelevant; callers only need id/name. */
    List<EtlWorkflow> findByNameContainingIgnoreCase(String name);

    List<EtlWorkflow> findByEnabledTrue();

    List<EtlWorkflow> findAllByOrderByNameAsc();
}
