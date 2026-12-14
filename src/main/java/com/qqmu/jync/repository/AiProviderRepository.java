package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AiProvider;

@Transactional(readOnly = true)
public interface AiProviderRepository extends JpaRepository<AiProvider, Long> {

    Optional<AiProvider> findByName(String name);

    List<AiProvider> findAllByOrderByNameAsc();

    Optional<AiProvider> findFirstByEnabledTrue();

    /**
     * Clears the enabled flag on every row in one statement.
     *
     * <p>A bulk update rather than a read-modify-write loop: enabling is "switch to this one",
     * and doing it as a single statement inside the same transaction leaves no window in which
     * two rows are enabled at once.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update AiProvider p set p.enabled = false where p.enabled = true")
    int disableAll();

    /**
     * Writes only the probe outcome, never the rest of the row: the HTTP probe runs outside
     * any transaction for up to the provider timeout, and a whole-entity save afterwards
     * would overwrite an edit or disable performed while the probe was in flight.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update AiProvider p set p.lastTestAt = :at, p.lastTestOk = :ok,"
            + " p.lastTestMessage = :message where p.id = :id")
    int recordProbeResult(@Param("id") Long id, @Param("at") Instant at,
                          @Param("ok") boolean ok, @Param("message") String message);
}
