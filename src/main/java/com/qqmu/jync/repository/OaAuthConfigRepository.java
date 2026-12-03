package com.qqmu.jync.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.OaAuthConfig;

/** The OA sign-in settings table always holds at most one row. */
@Transactional(readOnly = true)
public interface OaAuthConfigRepository extends JpaRepository<OaAuthConfig, Long> {
}
