package com.qqmu.jync.service.ai;

import java.time.Instant;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ScheduledReportClaim;
import com.qqmu.jync.repository.ScheduledReportClaimRepository;

import lombok.extern.slf4j.Slf4j;

/**
 * Atomic period claims for scheduled reports across cluster nodes.
 *
 * <p>Writes use their own transactions so a claim or completion is visible to other nodes
 * immediately and is not rolled back with a caller's surrounding transaction.
 */
@Service
@Slf4j
public class ScheduledReportClaimStore {

    /** Long enough for an AI summary plus delivery timeouts; short enough to recover from a crash. */
    static final long LEASE_TTL_MS = 5 * 60_000L;

    private final ScheduledReportClaimRepository repository;

    public ScheduledReportClaimStore(ScheduledReportClaimRepository repository) {
        this.repository = repository;
    }

    static String key(Long reportId, String token) {
        return "report:" + reportId + ":" + token;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public boolean isSent(Long reportId, String token) {
        if (reportId == null || token == null) {
            return false;
        }
        return repository.findById(key(reportId, token))
                .map(c -> c.getSentAt() != null)
                .orElse(false);
    }

    /**
     * Deliberately not wrapped in one transaction: the insert race must be caught after the
     * repository's own transaction has rolled back. Catching it inside a surrounding
     * transaction would leave that transaction rollback-only and turn a lost race into a
     * commit failure for the whole claim call.
     */
    public boolean claim(Long reportId, String token, String owner) {
        if (reportId == null || token == null || owner == null) {
            return false;
        }
        String claimKey = key(reportId, token);
        Instant now = Instant.now();
        Instant expiresAt = now.plusMillis(LEASE_TTL_MS);
        var existing = repository.findById(claimKey);
        if (existing.isPresent()) {
            ScheduledReportClaim row = existing.get();
            if (row.getSentAt() != null) {
                return false;
            }
            if (row.getExpiresAt() != null && row.getExpiresAt().isAfter(now)) {
                return false;
            }
            return repository.claimExpired(claimKey, owner, expiresAt, now) > 0;
        }
        ScheduledReportClaim row = new ScheduledReportClaim();
        row.setClaimKey(claimKey);
        row.setReportId(reportId);
        row.setToken(token);
        row.setOwnerId(owner);
        row.setExpiresAt(expiresAt);
        try {
            // saveAndFlush so a lost insert race fails here; the unique key picks the winner.
            repository.saveAndFlush(row);
            return true;
        } catch (RuntimeException e) {
            // Includes the duplicate-key race with another node; that node owns the delivery.
            log.debug("Scheduled report claim {} not acquired: {}", claimKey, e.toString());
            return false;
        }
    }

    /** Extends the lease of an in-flight delivery; a lost ownership leaves the row untouched. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean renew(Long reportId, String token, String owner) {
        if (reportId == null || token == null || owner == null) {
            return false;
        }
        return repository.renew(key(reportId, token), owner,
                Instant.now().plusMillis(LEASE_TTL_MS)) > 0;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markSent(Long reportId, String token, String owner) {
        if (reportId == null || token == null || owner == null) {
            return;
        }
        Instant now = Instant.now();
        // Keep the row for a short validation window; pruning removes it after the period has
        // long passed. Updating expiresAt only keeps the claim from looking stale meanwhile.
        repository.markSent(key(reportId, token), owner, now, now.plusMillis(LEASE_TTL_MS));
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void release(Long reportId, String token, String owner) {
        if (reportId == null || token == null || owner == null) {
            return;
        }
        repository.release(key(reportId, token), owner);
    }

    @Transactional
    public int pruneBefore(Instant cutoff) {
        return cutoff == null ? 0 : repository.deleteExpiredBefore(cutoff);
    }

    @Transactional
    public void deleteByReportId(Long reportId) {
        if (reportId != null) {
            repository.deleteByReportId(reportId);
        }
    }
}
