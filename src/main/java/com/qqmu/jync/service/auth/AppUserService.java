package com.qqmu.jync.service.auth;


import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.AppUserRepository;
import com.qqmu.jync.service.settings.SystemSettingKey;
import com.qqmu.jync.service.settings.SystemSettingService;

import lombok.extern.slf4j.Slf4j;

/**
 * Loads users for authentication, seeds the initial three accounts, and changes passwords.
 *
 * @see SyncUserDetails
 */
@Service
@Slf4j
public class AppUserService implements UserDetailsService {

    /**
     * Handed to all seeded accounts, and the value the layout warns about while it is still in
     * use. Public because the warning check and the tests both need the same constant — a second
     * copy of this string somewhere else is a bug waiting to happen.
     */
    public static final String DEFAULT_PASSWORD = "123456";

    public static final String ADMIN_USERNAME = "admin";
    public static final String OPS_USERNAME = "ops";
    public static final String VIEWER_USERNAME = "view";

    /**
     * A precomputed BCrypt hash compared against whenever the username does not exist, so a
     * missing-user request spends the same time as a real one. Without it, the instant
     * {@code UsernameNotFoundException} reply is a username-enumeration oracle.
     */
    private static final String TIMING_DUMMY_HASH =
            new BCryptPasswordEncoder().encode("timing-equalization-dummy");

    private final AppUserRepository repository;
    private final PasswordEncoder passwordEncoder;
    private final com.qqmu.jync.service.settings.SecurityPolicyService securityPolicy;
    private final com.qqmu.jync.repository.PasswordHistoryRepository passwordHistory;
    private final SystemSettingService settings;

    public AppUserService(AppUserRepository repository, PasswordEncoder passwordEncoder,
                          SystemSettingService settings,
                         com.qqmu.jync.service.settings.SecurityPolicyService securityPolicy,
                         com.qqmu.jync.repository.PasswordHistoryRepository passwordHistory) {
        this.repository = repository;
        this.passwordEncoder = passwordEncoder;
        this.securityPolicy = securityPolicy;
        this.passwordHistory = passwordHistory;
        this.settings = settings;
    }

    /**
     * Creates the three starting accounts, but only when there are no users at all.
     *
     * <p>The emptiness check is the whole safety property. Seeding "if this username is missing"
     * would recreate an account the operator deliberately deleted, and seeding unconditionally
     * would reset a changed password on every restart — a silent security regression that nobody
     * would notice until someone tried the default and got in.
     *
     * <p>Installations upgraded from before the operator role existed have no local OPS account,
     * so they get one added once. The {@code seed.local-ops} marker makes that a one-time
     * migration: deleting the account afterwards is deliberate and is never undone.
     */
    @EventListener(ApplicationReadyEvent.class)
    @Transactional
    public void seedIfEmpty() {
        if (repository.count() == 0) {
            create(ADMIN_USERNAME, DEFAULT_PASSWORD, UserRole.ADMIN);
            create(OPS_USERNAME, DEFAULT_PASSWORD, UserRole.OPS);
            create(VIEWER_USERNAME, DEFAULT_PASSWORD, UserRole.VIEWER);
            settings.putBoolean(SystemSettingKey.LOCAL_OPS_SEEDED, true);
            log.warn("Seeded users '{}' (ADMIN), '{}' (OPS) and '{}' (VIEWER) with the default "
                    + "password. Change all three before exposing this instance.",
                    ADMIN_USERNAME, OPS_USERNAME, VIEWER_USERNAME);
            return;
        }
        if (settings.find(SystemSettingKey.LOCAL_OPS_SEEDED).isPresent()) {
            // Already handled once: an operator who deleted the account meant it.
            return;
        }
        if (repository.countByRole(UserRole.OPS) == 0) {
            if (repository.findByUsername(OPS_USERNAME).isPresent()) {
                // Some installations already have a local account called "ops" that predates the
                // operator role. The username is unique, so inserting a second one throws from
                // this listener and takes the process down on every restart. Leave their account
                // and its role alone. The marker is deliberately not written: the migration has
                // not happened, so it retries on the next boot and succeeds once that account
                // has been renamed.
                log.warn("Upgraded installation: a local account named '{}' already exists but is "
                        + "not an operator, so no operator account was seeded. Rename that "
                        + "account in the metadata store and restart to get one.", OPS_USERNAME);
                return;
            }
            create(OPS_USERNAME, DEFAULT_PASSWORD, UserRole.OPS);
            log.warn("Upgraded installation: created local '{}' account with the default password. "
                    + "Change it before exposing this instance.", OPS_USERNAME);
        }
        settings.putBoolean(SystemSettingKey.LOCAL_OPS_SEEDED, true);
    }

    private void create(String username, String rawPassword, UserRole role) {
        AppUser user = new AppUser();
        user.setUsername(username);
        user.setPasswordHash(passwordEncoder.encode(rawPassword));
        user.setRole(role);
        repository.save(user);
    }

    @Override
    @Transactional(readOnly = true)
    public SyncUserDetails loadUserByUsername(String username) {
        AppUser user = repository.findByUsername(username).orElse(null);
        if (user == null) {
            // Burn one BCrypt verification so this branch costs as much as the real one below.
            passwordEncoder.matches(username, TIMING_DUMMY_HASH);
            throw new UsernameNotFoundException("No such user");
        }
        // Resolved here, at sign-in, and carried on the principal for the life of the session.
        boolean isDefault = passwordEncoder.matches(DEFAULT_PASSWORD, user.getPasswordHash());
        boolean enrolled = user.isTotpEnabled();
        com.qqmu.jync.service.settings.SecurityPolicyService.Policy currentPolicy =
                securityPolicy == null ? null : securityPolicy.policy();
        boolean enrollRequired = !enrolled && currentPolicy != null
                && currentPolicy.mfa()
                        == com.qqmu.jync.service.settings.SecurityPolicyService
                                .MfaPolicy.REQUIRED;
        return new SyncUserDetails(user, isDefault, passwordExpired(user, isDefault),
                enrolled, enrollRequired);
    }

    /**
     * Replaces a user's own password after verifying the current one.
     *
     * <p>Verifying the current password matters even though the caller is already authenticated:
     * it is what stops someone who walked up to an unlocked browser from locking the real owner
     * out of their own account.
     *
     * @throws IllegalArgumentException with a message-bundle key, so the page can render it in
     *     the user's language rather than showing an English sentence from the server
     */
    /** Re-checks the signed-in account's password (TOTP enrolment and disable). */
    @Transactional(readOnly = true)
    public boolean matchesPassword(String username, String raw) {
        return username != null && raw != null && !raw.isEmpty()
                && repository.findByUsername(username)
                        .map(user -> passwordEncoder.matches(raw, user.getPasswordHash()))
                        .orElse(false);
    }

    @Transactional
    public void changeOwnPassword(String username, String currentPassword, String newPassword,
                                  String confirmPassword) {
        AppUser user = repository.findByUsername(username)
                .orElseThrow(() -> new IllegalArgumentException("account.error.notFound"));

        if (currentPassword == null
                || !passwordEncoder.matches(currentPassword, user.getPasswordHash())) {
            throw new IllegalArgumentException("account.error.wrongCurrent");
        }
        // 口令策略（系统配置 → 安全加固）：默认仍是 6 位、无复杂度、不记历史。
        com.qqmu.jync.service.settings.SecurityPolicyService.Policy policy =
                securityPolicy == null ? null : securityPolicy.policy();
        com.qqmu.jync.service.settings.PasswordPolicyCheck.validate(policy, newPassword)
                .ifPresent(key -> {
                    throw new IllegalArgumentException(key);
                });
        if (!newPassword.equals(confirmPassword)) {
            throw new IllegalArgumentException("account.error.mismatch");
        }
        if (passwordEncoder.matches(newPassword, user.getPasswordHash())) {
            throw new IllegalArgumentException("account.error.sameAsCurrent");
        }
        if (policy != null && policy.passwordHistoryCount() > 0
                && passwordHistory != null && reusedRecently(user.getId(), newPassword,
                        policy.passwordHistoryCount())) {
            throw new IllegalArgumentException("account.error.reused");
        }
        // The seeded password is public knowledge; picking it back would restore exactly the
        // state the forced-change gate exists to end.
        if (DEFAULT_PASSWORD.equals(newPassword)) {
            throw new IllegalArgumentException("account.error.defaultPassword");
        }

        rememberPrevious(user, policy);
        user.setPasswordHash(passwordEncoder.encode(newPassword));
        user.setPasswordChangedAt(java.time.Instant.now());
        repository.save(user);
        log.info("Password changed for user '{}'", username);
    }

    /**
     * Whether the rotation policy has expired this account's password. A null timestamp means
     * the column predates the policy: treat it as expired once so every account re-sets — the
     * default-password flag already gates the seeded accounts, so they are reported by that.
     */
    private boolean passwordExpired(AppUser user, boolean isDefault) {
        if (isDefault || securityPolicy == null) {
            return false;
        }
        com.qqmu.jync.service.settings.SecurityPolicyService.Policy currentPolicy =
                securityPolicy.policy();
        int days = currentPolicy == null ? 0 : currentPolicy.passwordRotationDays();
        if (days <= 0) {
            return false;
        }
        java.time.Instant changed = user.getPasswordChangedAt();
        return changed == null || changed.plusSeconds(days * 86_400L)
                .isBefore(java.time.Instant.now());
    }

    private boolean reusedRecently(Long userId, String candidate, int count) {
        return PasswordHistoryGuard.reused(passwordHistory, passwordEncoder, userId,
                candidate, count);
    }

    private void rememberPrevious(AppUser user, com.qqmu.jync.service.settings
            .SecurityPolicyService.Policy policy) {
        PasswordHistoryGuard.remember(passwordHistory, user.getId(), user.getPasswordHash(),
                policy == null ? 0 : policy.passwordHistoryCount());
    }

}
