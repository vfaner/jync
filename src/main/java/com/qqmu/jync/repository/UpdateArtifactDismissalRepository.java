package com.qqmu.jync.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.UpdateArtifactDismissal;

@Transactional(readOnly = true)
public interface UpdateArtifactDismissalRepository
        extends JpaRepository<UpdateArtifactDismissal, Long> {
}
