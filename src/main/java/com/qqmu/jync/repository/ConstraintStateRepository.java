package com.qqmu.jync.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ConstraintState;

@Transactional(readOnly = true)
public interface ConstraintStateRepository extends JpaRepository<ConstraintState, Long> {
}
