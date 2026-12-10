package com.qqmu.jync.service.auth;

import java.time.Instant;
import java.util.Objects;

import org.springframework.security.crypto.password.PasswordEncoder;

import com.qqmu.jync.model.PasswordHistory;
import com.qqmu.jync.repository.PasswordHistoryRepository;

/**
 * Shared "no reuse of the last N passwords" enforcement.
 *
 * <p>Both password paths must agree: the user's own change ({@link AppUserService}) and the
 * administrator's create/reset ({@link UserAdminService}). Keeping the lookup, the reuse
 * verdict and the trim in one place stops the two from drifting — a reset that skipped the
 * history used to be a way around the reuse rule the policy promises.
 */
public final class PasswordHistoryGuard {

    private PasswordHistoryGuard() {
    }

    /** True when the candidate matches any of the remembered previous hashes. */
    public static boolean reused(PasswordHistoryRepository repository, PasswordEncoder encoder,
                                 Long userId, String candidate, int count) {
        if (repository == null || userId == null || candidate == null || count <= 0) {
            return false;
        }
        var rows = repository.findByUserIdOrderByCreatedAtDesc(userId,
                org.springframework.data.domain.PageRequest.of(0, Math.max(1, count)));
        if (rows == null) {
            return false;
        }
        for (var row : rows) {
            if (row.getPasswordHash() != null
                    && encoder.matches(candidate, row.getPasswordHash())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Records the retired hash and trims the window to {@code keep} rows (0 drops everything,
     * which is what "history off" means). The newest row is the one just written, so the sweep
     * keeps exactly the configured depth.
     */
    public static void remember(PasswordHistoryRepository repository, Long userId,
                                String retiredHash, int keep) {
        if (repository == null || userId == null || retiredHash == null) {
            return;
        }
        PasswordHistory row = new PasswordHistory();
        row.setUserId(userId);
        row.setPasswordHash(retiredHash);
        row.setCreatedAt(Instant.now());
        repository.save(row);
        // keep <= 0 sweeps everything, hence the wide page; otherwise keep plus headroom
        // is enough because remember() runs on every retirement.
        var rows = repository.findByUserIdOrderByCreatedAtDesc(userId,
                org.springframework.data.domain.PageRequest.of(0,
                        keep <= 0 ? 10_000 : keep + 100));
        if (rows == null) {
            return;
        }
        if (keep <= 0) {
            repository.deleteAll(rows);
            return;
        }
        var surplus = rows.stream().skip(keep).toList();
        if (!surplus.isEmpty()) {
            repository.deleteAll(surplus);
        }
        var keepIds = rows.stream().limit(keep).map(PasswordHistory::getId)
                .filter(Objects::nonNull).toList();
        if (!keepIds.isEmpty()) {
            repository.deleteByUserIdAndIdNotIn(userId, keepIds);
        }
    }
}
