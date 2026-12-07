package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlRunLock;

/**
 * The conditional statements behind the ETL execution lease. The WHERE clause is the guard: two
 * nodes racing on {@link #claim} cannot both match the row, so exactly one wins without any
 * application-level locking.
 */
@Transactional(readOnly = true)
public interface EtlRunLockRepository extends JpaRepository<EtlRunLock, String> {

    /**
     * Whether the row is still unexpired. The destructive operations ask this, not
     * {@code existsById}: a node killed mid-run leaves its row behind forever, and counting it
     * as a live run would make its task undeletable.
     */
    boolean existsByLockKeyAndExpiresAtAfter(String lockKey, Instant now);

    /**
     * The live subset of {@code keys} in one round trip. List pages show a run badge per
     * row; asking {@link #existsByLockKeyAndExpiresAtAfter} per row turns one page load into
     * N metadata queries.
     */
    @Query("select l.lockKey from EtlRunLock l "
            + "where l.lockKey in :keys and l.expiresAt > :now")
    List<String> findLiveKeys(@Param("keys") Collection<String> keys,
                              @Param("now") Instant now);

    /**
     * Takes an existing row when it is free, already ours, or expired — the same freshness rule
     * as {@code SyncTaskRepository.acquireLock}, so "live owner" means one thing across the app.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlRunLock l set l.ownerId = :owner, l.expiresAt = :expiresAt "
            + "where l.lockKey = :key "
            + "and (l.ownerId = :owner or l.expiresAt < :now)")
    int claim(@Param("key") String key,
              @Param("owner") String owner,
              @Param("expiresAt") Instant expiresAt,
              @Param("now") Instant now);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlRunLock l set l.expiresAt = :expiresAt "
            + "where l.lockKey = :key and l.ownerId = :owner")
    int renew(@Param("key") String key,
              @Param("owner") String owner,
              @Param("expiresAt") Instant expiresAt);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("delete from EtlRunLock l where l.lockKey = :key and l.ownerId = :owner")
    int release(@Param("key") String key, @Param("owner") String owner);

    /** Drops the row whoever owns it; only for a task or batch that no longer exists. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("delete from EtlRunLock l where l.lockKey = :key")
    int discard(@Param("key") String key);
}
