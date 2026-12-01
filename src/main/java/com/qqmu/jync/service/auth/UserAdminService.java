package com.qqmu.jync.service.auth;

import java.util.List;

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
import com.qqmu.jync.repository.RedisTargetRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.audit.AuditDetail;

/**
 * The administrator's account operations.
 *
 * <p>A username is not just a sign-in name: it is the ownership key ({@code owner_username} on
 * projects, database connections, Redis targets, ETL tasks/batches and migration tasks/
 * connections). Renaming therefore has to migrate the owned rows in the same transaction — an
 * account renamed alone would no longer match its own resources, and an operator would lose
 * write access to everything they created. The audit trail keeps the old name on the rows it
 * already holds; that is what it recorded at the time.
 */
@Service
public class UserAdminService {

    /** Mirrors {@code app_user.username}'s column width. */
    static final int MAX_USERNAME = 64;

    private final AppUserRepository users;
    private final ProjectRepository projects;
    private final DatabaseConfigRepository databases;
    private final RedisTargetRepository redisTargets;
    private final EtlTaskRepository etlTasks;
    private final EtlBatchRepository etlBatches;
    private final MigrationTaskRepository migrationTasks;
    private final MigrationConnectionRepository migrationConnections;
    private final AdminAuditService audit;
    private final PasswordEncoder passwordEncoder;

    public UserAdminService(AppUserRepository users, ProjectRepository projects,
                            DatabaseConfigRepository databases, RedisTargetRepository redisTargets,
                            EtlTaskRepository etlTasks, EtlBatchRepository etlBatches,
                            MigrationTaskRepository migrationTasks,
                            MigrationConnectionRepository migrationConnections,
                            AdminAuditService audit, PasswordEncoder passwordEncoder) {
        this.users = users;
        this.projects = projects;
        this.databases = databases;
        this.redisTargets = redisTargets;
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
        int migrated = renameOwners(old, target);
        audit.record(AuditAction.USER_RENAME,
                AuditDetail.of("audit.detail.userRename", old, target,
                        String.valueOf(migrated)), actor);
        return new RenameOutcome(old, target, migrated);
    }

    /** How many resources moved; one statement per owning table, all inside the rename tx. */
    private int renameOwners(String oldName, String newName) {
        return projects.renameOwner(oldName, newName)
                + databases.renameOwner(oldName, newName)
                + redisTargets.renameOwner(oldName, newName)
                + etlTasks.renameOwner(oldName, newName)
                + etlBatches.renameOwner(oldName, newName)
                + migrationTasks.renameOwner(oldName, newName)
                + migrationConnections.renameOwner(oldName, newName);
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
        user.setPasswordHash(passwordEncoder.encode(checkedPassword(rawPassword)));
        user.setRole(role == null ? UserRole.VIEWER : role);
        users.saveAndFlush(user);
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
        return new RoleOutcome(user.getUsername(), old, role);
    }

    /** Sets a new password for someone else; the account's live sessions are not evicted. */
    @Transactional
    public void resetPassword(long userId, String rawPassword, String actor) {
        AppUser user = users.findById(userId)
                .orElseThrow(() -> new IllegalArgumentException("error.user.notFound"));
        user.setPasswordHash(passwordEncoder.encode(checkedPassword(rawPassword)));
        users.saveAndFlush(user);
        audit.record(AuditAction.USER_PASSWORD_RESET,
                AuditDetail.of("audit.detail.userPasswordReset", user.getUsername()), actor);
    }

    /**
     * Deletes a local account.
     *
     * <p>The resources it owned stay: ownership is a name, and the rows keep it. They become
     * administrator-only until someone reassigns them — deleting data the account did not ask
     * to delete would be the worse surprise.
     */
    @Transactional
    public void deleteUser(long userId, Long actingUserId, String actor) {
        AppUser user = users.findById(userId)
                .orElseThrow(() -> new IllegalArgumentException("error.user.notFound"));
        if (actingUserId != null && actingUserId.equals(user.getId())) {
            throw new IllegalArgumentException("error.user.delete.self");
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
