package com.qqmu.jync.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.UpdateVersionDismissal;

/** Storage for the single "ignore this version" acknowledgement. */
@Transactional(readOnly = true)
public interface UpdateVersionDismissalRepository
        extends JpaRepository<UpdateVersionDismissal, Long> {
}
