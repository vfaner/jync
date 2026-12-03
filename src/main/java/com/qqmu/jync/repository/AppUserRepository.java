package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import jakarta.persistence.LockModeType;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;

@Transactional(readOnly = true)
public interface AppUserRepository extends JpaRepository<AppUser, Long> {

    Optional<AppUser> findByUsername(String username);

    /** Case-insensitive lookup: the metadata store's collation need not agree on case. */
    Optional<AppUser> findByUsernameIgnoreCase(String username);

    /** Used by the configuration import to refuse a package that would leave no administrator. */
    long countByRole(UserRole role);

    /**
     * Locks every account holding {@code role} for the rest of the transaction.
     *
     * <p>Used by the last-administrator guard: two administrators demoting each other at the
     * same instant would both count two and both succeed, leaving the installation without an
     * administrator. A plain count cannot see the other transaction; a locking read serializes
     * them, and the second one then sees the first one's committed change.
     */
    @Transactional
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select u from AppUser u where u.role = :role")
    List<AppUser> lockByRole(@Param("role") UserRole role);
}
