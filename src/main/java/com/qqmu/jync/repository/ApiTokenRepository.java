package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ApiToken;

@Transactional(readOnly = true)
public interface ApiTokenRepository extends JpaRepository<ApiToken, Long> {

    Optional<ApiToken> findByTokenHash(String tokenHash);

    List<ApiToken> findByOwnerUsernameAndRevokedFalse(String ownerUsername);

    List<ApiToken> findAllByOrderByIdDesc();

    long countByRevokedFalse();

    long countByNameIgnoreCase(String name);

    @Transactional
    @Modifying
    @Query("update ApiToken t set t.ownerUsername = :newName"
            + " where t.ownerUsername = :oldName")
    int renameOwner(@Param("oldName") String oldName, @Param("newName") String newName);

    long countByOwnerUsername(String ownerUsername);

    /** ownerUsername -> count, one grouped query for the user list. */
    @org.springframework.data.jpa.repository.Query("select e.ownerUsername as ownerUsername,"
            + " count(e) as total from ApiToken e"
            + " where e.ownerUsername is not null group by e.ownerUsername")
    java.util.List<ProjectRepository.OwnerCount> countGroupedByOwner();
}
