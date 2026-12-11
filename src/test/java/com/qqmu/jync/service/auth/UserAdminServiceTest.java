package com.qqmu.jync.service.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jpa.test.autoconfigure.TestEntityManager;
import org.springframework.data.domain.PageRequest;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.AuditEvent;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.MigrationConnection;
import com.qqmu.jync.model.MigrationConnectionKind;
import com.qqmu.jync.model.MigrationTask;
import com.qqmu.jync.model.MigrationType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.AppUserRepository;
import com.qqmu.jync.repository.AuditEventRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.MigrationConnectionRepository;
import com.qqmu.jync.repository.MigrationTaskRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.RedisTargetRepository;
import com.qqmu.jync.service.AdminAuditService;

/**
 * Renaming a login is an ownership migration: every resource the account owns (seven tables)
 * must move with it in the same transaction, or the account loses its own resources.
 */
@DataJpaTest
class UserAdminServiceTest {

    @Autowired private AppUserRepository users;
    @Autowired private AuditEventRepository auditEvents;
    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository databases;
    @Autowired private RedisTargetRepository redisTargets;
    @Autowired private KafkaTargetRepository kafkaTargets;
    @Autowired private EtlTaskRepository etlTasks;
    @Autowired private EtlBatchRepository etlBatches;
    @Autowired private MigrationTaskRepository migrationTasks;
    @Autowired private MigrationConnectionRepository migrationConnections;
    @Autowired private TestEntityManager entityManager;

    private UserAdminService service;
    private final BCryptPasswordEncoder encoder = new BCryptPasswordEncoder();

    @Autowired private com.qqmu.jync.repository.PasswordHistoryRepository passwordHistory;

    /** 打开历史深度并把仓库/策略注进可选字段（@DataJpaTest 不做字段注入）。 */
    private void wireHistoryPolicy(int depth) {
        com.qqmu.jync.service.settings.SecurityPolicyService policy =
                org.mockito.Mockito.mock(com.qqmu.jync.service.settings.SecurityPolicyService.class);
        org.mockito.Mockito.when(policy.policy()).thenReturn(
                new com.qqmu.jync.service.settings.SecurityPolicyService.Policy(
                        8, true, 0, depth, 0, false, false, "", "udp",
                        com.qqmu.jync.service.settings.SecurityPolicyService.MfaPolicy.OFF));
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "securityPolicy", policy);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "passwordHistory", passwordHistory);
    }

    private AppUser userWithPassword(String name, String raw) {
        AppUser user = user(name, UserRole.OPS);
        user.setPasswordHash(encoder.encode(raw));
        return user;
    }

    @BeforeEach
    void setUp() {
        service = new UserAdminService(users, projects, databases, redisTargets, kafkaTargets, etlTasks,
                etlBatches, migrationTasks, migrationConnections,
                new AdminAuditService(auditEvents), encoder, org.mockito.Mockito.mock(SessionLimitService.class));
    }

    @Test
    void renameMovesEveryOwnedResourceInEveryTableAndWritesAnAuditRow() {
        AppUser ops = users.save(user("ops", UserRole.OPS));
        AppUser admin = users.save(user("admin", UserRole.ADMIN));

        Project project = projects.save(project("p1", "ops"));
        Project adminProject = projects.save(project("p2", "admin"));
        DatabaseConfig database = databases.save(database("db1", "ops"));
        RedisTarget redis = redisTargets.save(redisTarget("r1", "ops"));
        EtlTask etl = etlTasks.save(etlTask("e1", "ops"));
        EtlBatch batch = etlBatches.save(etlBatch("b1", "ops"));
        MigrationTask migration = migrationTasks.save(migrationTask("m1", "ops"));
        MigrationConnection connection = migrationConnections.save(connection("c1", "ops"));

        UserAdminService.RenameOutcome outcome = service.rename(ops.getId(), " alice ", "admin");

        assertThat(outcome.oldUsername()).isEqualTo("ops");
        assertThat(outcome.newUsername()).isEqualTo("alice");
        assertThat(outcome.migratedResources()).isEqualTo(7);
        flushAndClear();
        assertThat(users.findById(ops.getId())).get()
                .extracting(AppUser::getUsername).isEqualTo("alice");
        assertThat(projects.findById(project.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(databases.findById(database.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(redisTargets.findById(redis.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(etlTasks.findById(etl.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(etlBatches.findById(batch.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(migrationTasks.findById(migration.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(migrationConnections.findById(connection.getId()).orElseThrow()
                .getOwnerUsername()).isEqualTo("alice");
        // Another account's resources must not move.
        assertThat(projects.findById(adminProject.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("admin");
        assertThat(admin.getId()).isNotNull();

        AuditEvent event = auditEvents.findAll(PageRequest.of(0, 10)).getContent().stream()
                .filter(e -> e.getAction() == AuditAction.USER_RENAME)
                .findFirst().orElseThrow();
        assertThat(event.getActor()).isEqualTo("admin");
        assertThat(event.getDetail())
                .contains("audit.detail.userRename")
                .contains("ops")
                .contains("alice")
                .contains("7");
    }

    @Test
    void renameRejectsANameAnotherAccountHoldsRegardlessOfCase() {
        AppUser ops = users.save(user("ops", UserRole.OPS));
        users.save(user("reviewer", UserRole.VIEWER));

        assertThatThrownBy(() -> service.rename(ops.getId(), "REVIEWER", "admin"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.user.username.exists");
    }

    @Test
    void renameRejectsTheCurrentNameAndInvalidInput() {
        AppUser ops = users.save(user("ops", UserRole.OPS));

        assertThatThrownBy(() -> service.rename(ops.getId(), "ops", "admin"))
                .hasMessage("error.user.rename.same");
        assertThatThrownBy(() -> service.rename(ops.getId(), "   ", "admin"))
                .hasMessage("error.user.username.blank");
        assertThatThrownBy(() -> service.rename(ops.getId(), "a".repeat(65), "admin"))
                .hasMessage("error.user.username.tooLong");
        assertThatThrownBy(() -> service.rename(ops.getId(), "o\u0007ps", "admin"))
                .hasMessage("error.user.username.invalid");
        assertThatThrownBy(() -> service.rename(9999L, "alice", "admin"))
                .hasMessage("error.user.notFound");
    }

    @Test
    void aCaseOnlyRenameOfTheSameAccountIsAllowed() {
        AppUser ops = users.save(user("ops", UserRole.OPS));

        service.rename(ops.getId(), "OPS", "admin");

        flushAndClear();
        assertThat(users.findById(ops.getId())).get()
                .extracting(AppUser::getUsername).isEqualTo("OPS");
    }

    @Test
    void createHashesTheInitialPasswordAndAudits() {
        AppUser created = service.createLocalUser(" alice ", "secret1", UserRole.OPS, "admin");

        flushAndClear();
        AppUser stored = users.findById(created.getId()).orElseThrow();
        assertThat(stored.getUsername()).isEqualTo("alice");
        assertThat(stored.getRole()).isEqualTo(UserRole.OPS);
        assertThat(encoder.matches("secret1", stored.getPasswordHash())).isTrue();
        assertThat(stored.getPasswordHash()).doesNotContain("secret1");
        assertThat(lastAuditAction()).isEqualTo(AuditAction.USER_CREATE);
    }

    @Test
    void createRejectsADuplicateNameAndAShortPassword() {
        users.save(user("alice", UserRole.VIEWER));

        assertThatThrownBy(() -> service.createLocalUser("ALICE", "secret1", UserRole.VIEWER,
                "admin"))
                .hasMessage("error.user.username.exists");
        assertThatThrownBy(() -> service.createLocalUser("bob", "short", UserRole.VIEWER,
                "admin"))
                .hasMessage("error.user.password.tooShort");
        assertThatThrownBy(() -> service.createLocalUser("bob", "   ", UserRole.VIEWER,
                "admin"))
                .hasMessage("error.user.password.tooShort");
        assertThatThrownBy(() -> service.createLocalUser("bob", "", UserRole.VIEWER,
                "admin"))
                .hasMessage("error.user.password.blank");
    }

    @Test
    void changeRoleRefusesToDemoteTheOnlyAdministrator() {
        AppUser admin = users.save(user("admin", UserRole.ADMIN));

        assertThatThrownBy(() -> service.changeRole(admin.getId(), UserRole.OPS, "admin"))
                .hasMessage("error.user.lastAdmin");
    }

    @Test
    void changeRoleUpdatesAndAuditsWhenAnotherAdministratorRemains() {
        AppUser admin = users.save(user("admin", UserRole.ADMIN));
        AppUser ops = users.save(user("ops", UserRole.ADMIN));

        service.changeRole(ops.getId(), UserRole.OPS, "admin");

        flushAndClear();
        assertThat(users.findById(ops.getId()).orElseThrow().getRole())
                .isEqualTo(UserRole.OPS);
        assertThat(users.findById(admin.getId()).orElseThrow().getRole())
                .isEqualTo(UserRole.ADMIN);
        assertThat(lastAuditAction()).isEqualTo(AuditAction.USER_ROLE);
    }

    /** 缺口一：管理员重置也纳入防重用——重置回历史口令要被拒。 */
    @Test
    void resetPasswordRefusesARecentlyUsedPassword() {
        AppUser ops = users.save(userWithPassword("ops", "Original-1!x"));
        wireHistoryPolicy(5);

        service.resetPassword(ops.getId(), "Second-2!y", "admin");
        flushAndClear();

        assertThatThrownBy(() -> service.resetPassword(ops.getId(), "Original-1!x", "admin"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("account.error.reused");
    }

    @Test
    void resetPasswordReplacesTheHashAndAudits() {
        AppUser ops = users.save(user("ops", UserRole.OPS));

        service.resetPassword(ops.getId(), "brand-new-1", "admin");

        flushAndClear();
        AppUser stored = users.findById(ops.getId()).orElseThrow();
        assertThat(encoder.matches("brand-new-1", stored.getPasswordHash())).isTrue();
        assertThat(lastAuditAction()).isEqualTo(AuditAction.USER_PASSWORD_RESET);
    }

    /** 重置口令是泄漏响应：旧凭据下签发的 /open-api/** 令牌要随会话一并吊销。 */
    @Test
    void resetPasswordRevokesTheUsersApiTokens() {
        com.qqmu.jync.service.auth.ApiTokenService tokens =
                org.mockito.Mockito.mock(com.qqmu.jync.service.auth.ApiTokenService.class);
        org.springframework.test.util.ReflectionTestUtils.setField(service, "apiTokens", tokens);
        AppUser ops = users.save(user("ops", UserRole.OPS));

        service.resetPassword(ops.getId(), "brand-new-1", "admin");

        org.mockito.Mockito.verify(tokens).revokeAllForOwner("ops");
    }

    @Test
    void deleteRefusesYourselfAndTheOnlyAdministrator() {
        AppUser admin = users.save(user("admin", UserRole.ADMIN));

        assertThatThrownBy(() -> service.deleteUser(admin.getId(), admin.getId(), "admin"))
                .hasMessage("error.user.delete.self");
        assertThatThrownBy(() -> service.deleteUser(admin.getId(), 999L, "admin"))
                .hasMessage("error.user.lastAdmin");
    }

    @Test
    void deleteRemovesTheAccountAndAudits() {
        AppUser admin = users.save(user("admin", UserRole.ADMIN));
        AppUser ops = users.save(user("ops", UserRole.OPS));

        service.deleteUser(ops.getId(), admin.getId(), "admin");

        flushAndClear();
        assertThat(users.findById(ops.getId())).isEmpty();
        assertThat(lastAuditAction()).isEqualTo(AuditAction.USER_DELETE);
    }

    @Test
    void transferMovesEveryOwnedResourceAndAudits() {
        AppUser ops = users.save(user("ops", UserRole.OPS));
        AppUser alice = users.save(user("alice", UserRole.VIEWER));
        Project project = projects.save(project("p1", "ops"));
        DatabaseConfig database = databases.save(database("db1", "ops"));
        RedisTarget redis = redisTargets.save(redisTarget("r1", "ops"));
        EtlTask etl = etlTasks.save(etlTask("e1", "ops"));
        EtlBatch batch = etlBatches.save(etlBatch("b1", "ops"));
        MigrationTask migration = migrationTasks.save(migrationTask("m1", "ops"));
        MigrationConnection connection = migrationConnections.save(connection("c1", "ops"));

        UserAdminService.TransferOutcome outcome =
                service.transferOwnership(ops.getId(), "alice", "admin");

        assertThat(outcome.fromUsername()).isEqualTo("ops");
        assertThat(outcome.toUsername()).isEqualTo("alice");
        assertThat(outcome.movedResources()).isEqualTo(7);
        flushAndClear();
        assertThat(projects.findById(project.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(databases.findById(database.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(redisTargets.findById(redis.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(etlTasks.findById(etl.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(etlBatches.findById(batch.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(migrationTasks.findById(migration.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("alice");
        assertThat(migrationConnections.findById(connection.getId()).orElseThrow()
                .getOwnerUsername()).isEqualTo("alice");
        assertThat(service.ownedResourceCount("alice")).isEqualTo(7);
        assertThat(service.ownedResourceCount("ops")).isZero();
        assertThat(lastAuditAction()).isEqualTo(AuditAction.USER_TRANSFER);
    }

    @Test
    void transferRejectsAMissingTargetOrTheAccountItself() {
        AppUser ops = users.save(user("ops", UserRole.OPS));

        assertThatThrownBy(() -> service.transferOwnership(ops.getId(), null, "admin"))
                .hasMessage("error.user.transfer.targetRequired");
        assertThatThrownBy(() -> service.transferOwnership(ops.getId(), "  ", "admin"))
                .hasMessage("error.user.transfer.targetRequired");
        // Compared ignoring case: typing the account's own name in another case is still a no-op.
        assertThatThrownBy(() -> service.transferOwnership(ops.getId(), "OPS", "admin"))
                .hasMessage("error.user.transfer.sameUser");
    }

    @Test
    void transferToANonLocalLoginNameKeepsTheTypedSpelling() {
        AppUser ops = users.save(user("ops", UserRole.OPS));
        Project project = projects.save(project("p1", "ops"));

        UserAdminService.TransferOutcome outcome =
                service.transferOwnership(ops.getId(), " zhangsan ", "admin");

        assertThat(outcome.toUsername()).isEqualTo("zhangsan");
        flushAndClear();
        assertThat(projects.findById(project.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("zhangsan");
        assertThat(lastAuditAction()).isEqualTo(AuditAction.USER_TRANSFER);
    }

    @Test
    void transferToALocalAccountNormalizesToItsStoredSpelling() {
        AppUser ops = users.save(user("ops", UserRole.OPS));
        users.save(user("Alice", UserRole.VIEWER));
        Project project = projects.save(project("p1", "ops"));

        UserAdminService.TransferOutcome outcome =
                service.transferOwnership(ops.getId(), "alice", "admin");

        // Ownership is compared case-sensitively at request time; "alice" must land on "Alice".
        assertThat(outcome.toUsername()).isEqualTo("Alice");
        flushAndClear();
        assertThat(projects.findById(project.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("Alice");
    }

    @Test
    void deleteRefusesAnAccountThatStillOwnsResourcesUntilTheyAreTransferred() {
        AppUser admin = users.save(user("admin", UserRole.ADMIN));
        AppUser ops = users.save(user("ops", UserRole.OPS));
        Project project = projects.save(project("p1", "ops"));

        assertThatThrownBy(() -> service.deleteUser(ops.getId(), admin.getId(), "admin"))
                .hasMessage("error.user.ownsResources");

        service.transferOwnership(ops.getId(), "admin", "admin");
        service.deleteUser(ops.getId(), admin.getId(), "admin");

        flushAndClear();
        assertThat(users.findById(ops.getId())).isEmpty();
        assertThat(projects.findById(project.getId()).orElseThrow().getOwnerUsername())
                .isEqualTo("admin");
    }

    private AuditAction lastAuditAction() {
        var content = auditEvents.findAll(PageRequest.of(0, 10)).getContent();
        return content.get(content.size() - 1).getAction();
    }

    private void flushAndClear() {
        entityManager.flush();
        entityManager.clear();
    }

    private static AppUser user(String name, UserRole role) {
        AppUser user = new AppUser();
        user.setUsername(name);
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        return user;
    }

    private static Project project(String name, String owner) {
        Project project = new Project();
        project.setName(name);
        project.setOwnerUsername(owner);
        return project;
    }

    private static DatabaseConfig database(String name, String owner) {
        DatabaseConfig config = new DatabaseConfig();
        config.setName(name);
        config.setOwnerUsername(owner);
        return config;
    }

    private static RedisTarget redisTarget(String name, String owner) {
        RedisTarget target = new RedisTarget();
        target.setName(name);
        target.setHost("127.0.0.1");
        target.setOwnerUsername(owner);
        return target;
    }

    private static EtlTask etlTask(String name, String owner) {
        EtlTask task = new EtlTask();
        task.setName(name);
        task.setSourceDbId(1L);
        task.setTargetDbId(2L);
        task.setSourceSql("select 1");
        task.setTargetTable("t");
        task.setOwnerUsername(owner);
        return task;
    }

    private static EtlBatch etlBatch(String name, String owner) {
        EtlBatch batch = new EtlBatch();
        batch.setName(name);
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batch.setOwnerUsername(owner);
        return batch;
    }

    private static MigrationTask migrationTask(String name, String owner) {
        MigrationTask task = new MigrationTask();
        task.setName(name);
        task.setType(MigrationType.ES_TO_EASYSEARCH);
        task.setSourceConnectionId(1L);
        task.setTargetConnectionId(2L);
        task.setOptionsJson("{}");
        task.setOwnerUsername(owner);
        return task;
    }

    private static MigrationConnection connection(String name, String owner) {
        MigrationConnection connection = new MigrationConnection();
        connection.setName(name);
        connection.setKind(MigrationConnectionKind.ELASTICSEARCH);
        connection.setBaseUrl("http://127.0.0.1:9200");
        connection.setOwnerUsername(owner);
        return connection;
    }
}
