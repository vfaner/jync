package com.qqmu.jync.service.auth;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.data.domain.Sort;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.AppUserRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.MigrationConnectionRepository;
import com.qqmu.jync.repository.MigrationTaskRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.RedisTargetRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.audit.AuditDetail;

/**
 * The administrator's account operations.
 *
 * <p>A username is not just a sign-in name: it is the ownership key ({@code owner_username} on
 * projects, database connections, Redis targets, ETL tasks/batches/workflows, migration tasks/
 * connections, API tokens and webhooks). Renaming therefore has to migrate the owned rows in
 * the same transaction — an account renamed alone would no longer match its own resources,
 * and an operator would lose write access to everything they created. The audit trail keeps
 * the old name on the rows it already holds; that is what it recorded at the time.
 */
@Service
public class UserAdminService {

    /** Mirrors {@code app_user.username}'s column width. */
    static final int MAX_USERNAME = 64;

    private final AppUserRepository users;
    private final ProjectRepository projects;
    private final DatabaseConfigRepository databases;
    private final RedisTargetRepository redisTargets;
    private final KafkaTargetRepository kafkaTargets;
    private final EtlTaskRepository etlTasks;
    private final EtlBatchRepository etlBatches;
    private final MigrationTaskRepository migrationTasks;
    private final MigrationConnectionRepository migrationConnections;
    private final AdminAuditService audit;
    private final PasswordEncoder passwordEncoder;
    private final SessionLimitService sessions;
    /** Optional so hand-built tests keep their constructor; absent = legacy 6-char rule. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.SecurityPolicyService securityPolicy;
    /** 口令历史：管理员建号/重置与用户自改共用同一条防重用规则。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.PasswordHistoryRepository passwordHistory;
    /** API 令牌在旧口令下签发：重置口令时随会话一并吊销（可选注入，缺省=不吊销）。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private ApiTokenService apiTokens;
    /** Ownership migration also covers workflows, API tokens and webhooks (optional for tests). */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowRepository etlWorkflows;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.ApiTokenRepository apiTokenRepository;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.ApiWebhookRepository apiWebhookRepository;

    public UserAdminService(AppUserRepository users, ProjectRepository projects,
                            DatabaseConfigRepository databases, RedisTargetRepository redisTargets,
                            KafkaTargetRepository kafkaTargets, EtlTaskRepository etlTasks,
                            EtlBatchRepository etlBatches,
                            MigrationTaskRepository migrationTasks,
                            MigrationConnectionRepository migrationConnections,
                            AdminAuditService audit, PasswordEncoder passwordEncoder,
                            SessionLimitService sessions) {
        this.sessions = sessions;
        this.users = users;
        this.projects = projects;
        this.databases = databases;
        this.redisTargets = redisTargets;
        this.kafkaTargets = kafkaTargets;
        this.etlTasks = etlTasks;
        this.etlBatches = etlBatches;
        this.migrationTasks = migrationTasks;
        this.migrationConnections = migrationConnections;
        this.audit = audit;
        this.passwordEncoder = passwordEncoder;
    }

    /** Local accounts in creation order; external (SSO) principals have no row here. */
    public List<AppUser> listUsers() {
        return users.findAll(Sort.by(Sort.Direction.ASC, "id"));
    }

    /** One row of the user page: the account and how many resources it owns. */
    public record UserSummary(AppUser user, long ownedResources) {
    }

    /** Local accounts in creation order, each with its owned-resource count. */
    public List<UserSummary> listSummaries() {
        Map<String, Long> counts = ownedCountsByUsername();
        List<UserSummary> out = new ArrayList<>();
        for (AppUser user : listUsers()) {
            out.add(new UserSummary(user, counts.getOrDefault(user.getUsername(), 0L)));
        }
        return out;
    }

    /** One grouped query per owning table instead of 11 COUNT queries per user. */
    private Map<String, Long> ownedCountsByUsername() {
        Map<String, Long> counts = new HashMap<>();
        addCounts(counts, projects.countGroupedByOwner());
        addCounts(counts, databases.countGroupedByOwner());
        addCounts(counts, redisTargets.countGroupedByOwner());
        addCounts(counts, kafkaTargets.countGroupedByOwner());
        addCounts(counts, etlTasks.countGroupedByOwner());
        addCounts(counts, etlBatches.countGroupedByOwner());
        addCounts(counts, migrationTasks.countGroupedByOwner());
        addCounts(counts, migrationConnections.countGroupedByOwner());
        if (etlWorkflows != null) {
            addCounts(counts, etlWorkflows.countGroupedByOwner());
        }
        if (apiTokenRepository != null) {
            addCounts(counts, apiTokenRepository.countGroupedByOwner());
        }
        if (apiWebhookRepository != null) {
            addCounts(counts, apiWebhookRepository.countGroupedByOwner());
        }
        return counts;
    }

    private static void addCounts(Map<String, Long> counts,
                                  List<com.qqmu.jync.repository.ProjectRepository.OwnerCount> rows) {
        for (com.qqmu.jync.repository.ProjectRepository.OwnerCount row : rows) {
            if (row.getOwnerUsername() != null) {
                counts.merge(row.getOwnerUsername(), row.getTotal(), Long::sum);
            }
        }
    }

    /** How many resources the account owns across all owning tables. */
    public long ownedResourceCount(String username) {
        return projects.countByOwnerUsername(username)
                + databases.countByOwnerUsername(username)
                + redisTargets.countByOwnerUsername(username)
                + kafkaTargets.countByOwnerUsername(username)
                + etlTasks.countByOwnerUsername(username)
                + etlBatches.countByOwnerUsername(username)
                + migrationTasks.countByOwnerUsername(username)
                + migrationConnections.countByOwnerUsername(username)
                + (etlWorkflows == null ? 0 : etlWorkflows.countByOwnerUsername(username))
                + (apiTokenRepository == null ? 0 : apiTokenRepository.countByOwnerUsername(username))
                + (apiWebhookRepository == null ? 0 : apiWebhookRepository.countByOwnerUsername(username));
    }

    /**
     * Renames a local account and moves every resource it owns to the new name.
     *
     * @param actor the administrator performing the change, for the audit row
     * @throws IllegalArgumentException with a message-bundle key for validation failures
     */
    @Transactional
    public RenameOutcome rename(long userId, String rawUsername, String actor) {
        AppUser user = users.findById(userId)
                .orElseThrow(() -> new IllegalArgumentException("error.user.notFound"));
        String target = checkedUsername(rawUsername);
        if (target.equals(user.getUsername())) {
            throw new IllegalArgumentException("error.user.rename.same");
        }
        users.findByUsernameIgnoreCase(target)
                .filter(other -> !other.getId().equals(user.getId()))
                .ifPresent(other -> {
                    throw new IllegalArgumentException("error.user.username.exists");
                });
        String old = user.getUsername();
        user.setUsername(target);
        // Flush before the bulk updates: a concurrent collision has to surface as a constraint
        // error here, not halfway through the ownership migration.
        users.saveAndFlush(user);
        int migrated = moveOwners(old, target);
        audit.record(AuditAction.USER_RENAME,
                AuditDetail.of("audit.detail.userRename", old, target,
                        String.valueOf(migrated)), actor);
        return new RenameOutcome(old, target, migrated);
    }

    /** How many resources moved; one statement per owning table, inside the caller's tx. */
    private int moveOwners(String oldName, String newName) {
        return projects.renameOwner(oldName, newName)
                + databases.renameOwner(oldName, newName)
                + redisTargets.renameOwner(oldName, newName)
                + kafkaTargets.renameOwner(oldName, newName)
                + etlTasks.renameOwner(oldName, newName)
                + etlBatches.renameOwner(oldName, newName)
                + migrationTasks.renameOwner(oldName, newName)
                + migrationConnections.renameOwner(oldName, newName)
                + (etlWorkflows == null ? 0 : etlWorkflows.renameOwner(oldName, newName))
                + (apiTokenRepository == null ? 0 : apiTokenRepository.renameOwner(oldName, newName))
                + (apiWebhookRepository == null ? 0 : apiWebhookRepository.renameOwner(oldName, newName));
    }

    /**
     * Hands every resource one account owns to another account.
     *
     * <p>This is the safe alternative to deleting with the resources attached: projects,
     * connections and tasks carry schedules, CDC positions and change logs, and connections
     * may be referenced by other people's projects — deleting them out from under a departing
     * account would break work that has nothing to do with that account. Hand-over keeps the
     * resources alive and their audit trail intact.
     */
    @Transactional
    public TransferOutcome transferOwnership(long fromUserId, String rawUsername, String actor) {
        if (rawUsername == null || rawUsername.isBlank()) {
            throw new IllegalArgumentException("error.user.transfer.targetRequired");
        }
        String typed = checkedUsername(rawUsername);
        AppUser from = users.findById(fromUserId)
                .orElseThrow(() -> new IllegalArgumentException("error.user.notFound"));
        if (typed.equalsIgnoreCase(from.getUsername())) {
            throw new IllegalArgumentException("error.user.transfer.sameUser");
        }
        // A typed name may name a local account or an external (SSO) principal. Normalize to
        // the local account's exact spelling when there is one — ownership is compared
        // case-sensitively at request time, so "Alice" must land on the stored "alice" — and
        // otherwise take the name verbatim: an external user has no row here and owns
        // resources by the exact name the portal returns.
        String target = users.findByUsernameIgnoreCase(typed)
                .map(AppUser::getUsername)
                .orElse(typed);
        int moved = moveOwners(from.getUsername(), target);
        audit.record(AuditAction.USER_TRANSFER, AuditDetail.of("audit.detail.userTransfer",
                from.getUsername(), target, String.valueOf(moved)), actor);
        return new TransferOutcome(from.getUsername(), target, moved);
    }

    /**
     * Creates a local account with an administrator-chosen initial password.
     *
     * <p>The password is stored as a BCrypt hash like every other credential; the default
     * password may be chosen on purpose (the sign-in then forces a change), so it is not
     * rejected here — that rule belongs to the self-service change form.
     */
    @Transactional
    public AppUser createLocalUser(String rawUsername, String rawPassword, UserRole role,
                                   String actor) {
        String username = checkedUsername(rawUsername);
        users.findByUsernameIgnoreCase(username).ifPresent(other -> {
            throw new IllegalArgumentException("error.user.username.exists");
        });
        AppUser user = new AppUser();
        user.setUsername(username);
        String cleanPassword = validatePassword(rawPassword);
        user.setPasswordHash(passwordEncoder.encode(cleanPassword));
        user.setPasswordChangedAt(java.time.Instant.now());
        user.setRole(role == null ? UserRole.VIEWER : role);
        users.saveAndFlush(user);
        // 记入历史：之后任何一次改密/重置都不能复用建号时的口令。
        PasswordHistoryGuard.remember(passwordHistory, user.getId(),
                user.getPasswordHash(), historyDepth());
        audit.record(AuditAction.USER_CREATE, AuditDetail.of("audit.detail.userCreate",
                username, "@role:" + user.getRole().name()), actor);
        return user;
    }

    /**
     * Changes one account's role, refusing to leave the installation without an administrator.
     *
     * @throws IllegalArgumentException {@code error.user.lastAdmin} when this would demote the
     *     only administrator
     */
    @Transactional
    public RoleOutcome changeRole(long userId, UserRole role, String actor) {
        AppUser user = users.findById(userId)
                .orElseThrow(() -> new IllegalArgumentException("error.user.notFound"));
        if (role == null) {
            throw new IllegalArgumentException("error.user.role.required");
        }
        UserRole old = user.getRole();
        if (old == role) {
            return new RoleOutcome(user.getUsername(), old, role);
        }
        if (old == UserRole.ADMIN && users.lockByRole(UserRole.ADMIN).size() <= 1) {
            throw new IllegalArgumentException("error.user.lastAdmin");
        }
        user.setRole(role);
        users.saveAndFlush(user);
        audit.record(AuditAction.USER_ROLE, AuditDetail.of("audit.detail.userRole",
                user.getUsername(), "@role:" + old.name(), "@role:" + role.name()), actor);
        // The principal's authorities are captured at sign-in; revoke live sessions so a
        // demoted administrator cannot keep using an admin page from the old session.
        sessions.forgetUser(user.getUsername(), null);
        return new RoleOutcome(user.getUsername(), old, role);
    }

    /** Sets a new password for someone else; the account's live sessions are not evicted. */
    @Transactional
    public void resetPassword(long userId, String rawPassword, String actor) {
        AppUser user = users.findById(userId)
                .orElseThrow(() -> new IllegalArgumentException("error.user.notFound"));
        String cleanPassword = validatePassword(rawPassword);
        int depth = historyDepth();
        if (PasswordHistoryGuard.reused(passwordHistory, passwordEncoder, user.getId(),
                cleanPassword, depth)) {
            throw new IllegalArgumentException("account.error.reused");
        }
        String retired = user.getPasswordHash();
        user.setPasswordHash(passwordEncoder.encode(cleanPassword));
        user.setPasswordChangedAt(java.time.Instant.now());
        users.saveAndFlush(user);
        PasswordHistoryGuard.remember(passwordHistory, user.getId(), retired, depth);
        // A reset is the compromise response: sessions minted under the old credential must
        // not outlive it. The administrator's own session is untouched (different username).
        sessions.forgetUser(user.getUsername(), null);
        // Same rule for the machine credential: /open-api/** Bearer tokens answer
        // independently of sessions, so a stolen token would survive the session kick.
        if (apiTokens != null) {
            apiTokens.revokeAllForOwner(user.getUsername());
        }
        audit.record(AuditAction.USER_PASSWORD_RESET,
                AuditDetail.of("audit.detail.userPasswordReset", user.getUsername()), actor);
    }

    /**
     * Deletes a local account, but only once it owns nothing.
     *
     * <p>Owned resources are handed over with {@link #transferOwnership} first: a project
     * carries schedules, CDC positions and change logs, and a connection may be referenced by
     * other people's projects, so deleting them with the account would break work unrelated to
     * that account. The audit trail keeps the account's old name on the rows it recorded.
     */
    @Transactional
    public void deleteUser(long userId, Long actingUserId, String actor) {
        AppUser user = users.findById(userId)
                .orElseThrow(() -> new IllegalArgumentException("error.user.notFound"));
        if (actingUserId != null && actingUserId.equals(user.getId())) {
            throw new IllegalArgumentException("error.user.delete.self");
        }
        if (ownedResourceCount(user.getUsername()) > 0) {
            // Resources are handed over first; deleting them with the account would break the
            // accounts that still use those connections and erase running projects' state.
            throw new IllegalArgumentException("error.user.ownsResources");
        }
        if (user.getRole() == UserRole.ADMIN && users.lockByRole(UserRole.ADMIN).size() <= 1) {
            throw new IllegalArgumentException("error.user.lastAdmin");
        }
        String name = user.getUsername();
        users.delete(user);
        users.flush();
        audit.record(AuditAction.USER_DELETE,
                AuditDetail.of("audit.detail.userDelete", name), actor);
    }

    private int historyDepth() {
        com.qqmu.jync.service.settings.SecurityPolicyService.Policy policy =
                securityPolicy == null ? null : securityPolicy.policy();
        return policy == null ? 0 : policy.passwordHistoryCount();
    }

    /** 校验管理员设定/重置的口令：沿用 6 位基线，再叠加安全加固里的长度与复杂度策略。 */
    private String validatePassword(String raw) {
        String clean = checkedPassword(raw);
        com.qqmu.jync.service.settings.SecurityPolicyService.Policy policy =
                securityPolicy == null ? null : securityPolicy.policy();
        com.qqmu.jync.service.settings.PasswordPolicyCheck.validate(policy, clean)
                .ifPresent(key -> {
                    throw new IllegalArgumentException(key);
                });
        return clean;
    }

    /** At least six characters and not empty; never trimmed, a password may contain spaces. */
    static String checkedPassword(String raw) {
        if (raw == null || raw.isEmpty()) {
            throw new IllegalArgumentException("error.user.password.blank");
        }
        if (raw.length() < 6) {
            throw new IllegalArgumentException("error.user.password.tooShort");
        }
        return raw;
    }

    /** Result of a role change, so the caller can end a session that lost its admin rights. */
    public record RoleOutcome(String username, UserRole oldRole, UserRole newRole) {
    }

    /** What a hand-over moved, for the confirmation message and the audit detail. */
    public record TransferOutcome(String fromUsername, String toUsername, int movedResources) {
    }

    /** Trimmed, non-blank, within the column, and free of control characters. */
    static String checkedUsername(String raw) {
        String name = raw == null ? "" : raw.trim();
        if (name.isEmpty()) {
            throw new IllegalArgumentException("error.user.username.blank");
        }
        if (name.length() > MAX_USERNAME) {
            throw new IllegalArgumentException("error.user.username.tooLong");
        }
        for (int i = 0; i < name.length(); i++) {
            if (Character.isISOControl(name.charAt(i))) {
                throw new IllegalArgumentException("error.user.username.invalid");
            }
        }
        return name;
    }

    /** What the rename did, so the controller can report it and detect a self-rename. */
    public record RenameOutcome(String oldUsername, String newUsername, int migratedResources) {
    }
}
