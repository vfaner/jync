package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ApiToken;

@Transactional(readOnly = true)
public interface ApiTokenRepository extends JpaRepository<ApiToken, Long> {

    Optional<ApiToken> findByTokenHash(String tokenHash);

    List<ApiToken> findByOwnerUsernameAndRevokedFalse(String ownerUsername);

    List<ApiToken> findAllByOrderByIdDesc();

    long countByRevokedFalse();

    long countByNameIgnoreCase(String name);
}
