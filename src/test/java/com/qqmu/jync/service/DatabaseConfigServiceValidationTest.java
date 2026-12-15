package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.ConnectionTestService;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.util.CryptoUtil;

/**
 * A preset whose driver is not bundled (GBase / Oscar) must not be savable without a jar path.
 * Letting it through means the failure appears much later — at a scheduled sync, in English,
 * with no form to fix it from.
 */
@ExtendWith(MockitoExtension.class)
class DatabaseConfigServiceValidationTest {

    @Mock private DatabaseConfigRepository repository;
    @Mock private ProjectRepository projectRepository;
    @Mock private com.qqmu.jync.service.task.SyncTaskStore taskStore;
    @Mock private DataSourceManager dataSourceManager;
    @Mock private ConnectionTestService connectionTestService;
    @Mock private CryptoUtil cryptoUtil;
    @Mock private AdminAuditService auditService;
    @Mock private com.qqmu.jync.repository.DbMetricSampleRepository dbMetricSampleRepository;

    private DatabaseConfigService service;

    @BeforeEach
    void setUp() {
        service = new DatabaseConfigService(repository, projectRepository,
                taskStore, dataSourceManager, connectionTestService, cryptoUtil, auditService, dbMetricSampleRepository);
    }

    private DatabaseConfig preset(DatabaseType type, String jarPath) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName("conn-" + type.name());
        c.setType(type);
        c.setRole(ConnectionRole.SOURCE);
        c.setHost("localhost");
        c.setCustomJarPath(jarPath);
        return c;
    }

    private Project project(String name) {
        Project p = new Project();
        p.setName(name);
        return p;
    }

    private DatabaseConfig stored(long id, ConnectionRole role) {
        return stored(id, role, DatabaseType.MYSQL);
    }

    private DatabaseConfig stored(long id, ConnectionRole role, DatabaseType type) {
        DatabaseConfig existing = new DatabaseConfig();
        existing.setId(id);
        existing.setName("conn-x");
        existing.setType(type);
        existing.setRole(role);
        existing.setHost("localhost");
        return existing;
    }

    @Test
    void outOfRangePortIsRejected() {
        DatabaseConfig zero = preset(DatabaseType.MYSQL, null);
        zero.setPort(0);
        assertThatThrownBy(() -> service.save(zero, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.port.invalid");

        DatabaseConfig tooHigh = preset(DatabaseType.MYSQL, null);
        tooHigh.setPort(70000);
        assertThatThrownBy(() -> service.save(tooHigh, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.port.invalid");
        verify(repository, never()).save(any());
    }

    @Test
    void gbaseWithoutJarIsRejected() {
        assertThatThrownBy(() -> service.save(preset(DatabaseType.GBASE, "  "), null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.driver.jar.required");
        verify(repository, never()).save(any());
    }

    @Test
    void oscarWithoutJarIsRejected() {
        assertThatThrownBy(() -> service.save(preset(DatabaseType.OSCAR, null), null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.driver.jar.required");
    }

    @Test
    void gbaseWithJarIsAccepted() {
        when(repository.findByName(any())).thenReturn(Optional.empty());
        when(cryptoUtil.encrypt(any())).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.save(preset(DatabaseType.GBASE, "/opt/drivers/gbase.jar"), null, null, AccessGuard.system());

        verify(repository).save(any());
    }

    @Test
    void bundledDamengNeedsNoJar() {
        when(repository.findByName(any())).thenReturn(Optional.empty());
        when(cryptoUtil.encrypt(any())).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.save(preset(DatabaseType.DM, null), null, null, AccessGuard.system());

        verify(repository).save(any());
    }

    @Test
    void tdengineWithoutADatabaseNameIsRejected() {
        DatabaseConfig c = preset(DatabaseType.TDENGINE, null);
        c.setDatabaseName(" ");

        assertThatThrownBy(() -> service.save(c, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.tdengine.database.required");
        verify(repository, never()).save(any());
    }

    @Test
    void tdengineWithADatabaseNameIsAccepted() {
        when(repository.findByName(any())).thenReturn(Optional.empty());
        when(cryptoUtil.encrypt(any())).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig c = preset(DatabaseType.TDENGINE, null);
        c.setDatabaseName("iot");

        service.save(c, null, null, AccessGuard.system());

        verify(repository).save(any());
    }

    @Test
    void iotdbWithoutADatabaseNameIsRejected() {
        DatabaseConfig c = preset(DatabaseType.IOTDB, null);
        c.setDatabaseName(" ");

        assertThatThrownBy(() -> service.save(c, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.iotdb.database.required");
        verify(repository, never()).save(any());
    }

    @Test
    void iotdbWithADatabaseNameIsAccepted() {
        when(repository.findByName(any())).thenReturn(Optional.empty());
        when(cryptoUtil.encrypt(any())).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig c = preset(DatabaseType.IOTDB, null);
        c.setDatabaseName("iot");

        service.save(c, null, null, AccessGuard.system());

        verify(repository).save(any());
    }

    @Test
    void iotdbWithACustomUrlNeedsNoDatabaseName() {
        when(repository.findByName(any())).thenReturn(Optional.empty());
        when(cryptoUtil.encrypt(any())).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig c = preset(DatabaseType.IOTDB, null);
        c.setCustomUrl("jdbc:iotdb://iotdb:6667/iot?sql_dialect=table");

        service.save(c, null, null, AccessGuard.system());

        verify(repository).save(any());
    }

    @Test
    void tdengineWithACustomUrlNeedsNoDatabaseName() {
        when(repository.findByName(any())).thenReturn(Optional.empty());
        when(cryptoUtil.encrypt(any())).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig c = preset(DatabaseType.TDENGINE, null);
        c.setCustomUrl("jdbc:TAOS-WS://tdengine:6041/iot");

        service.save(c, null, null, AccessGuard.system());

        verify(repository).save(any());
    }

    /**
     * A custom URL can carry driver properties the extra-param blacklist never sees —
     * plaintext credentials above all. It must be refused on the form, not fail the
     * connection on every open after an upgrade.
     */
    @Test
    void aCustomUrlCarryingPlaintextCredentialsIsRefusedAtSave() {
        DatabaseConfig c = preset(DatabaseType.TDENGINE, null);
        c.setCustomUrl("jdbc:TAOS://localhost:6030?user=root&password=plain");

        assertThatThrownBy(() -> service.save(c, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.url.unsafe");
        verify(repository, never()).save(any());
    }

    @Test
    void missingRoleIsRejected() {
        DatabaseConfig c = preset(DatabaseType.MYSQL, null);
        c.setRole(null);

        assertThatThrownBy(() -> service.save(c, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.role.required");
        verify(repository, never()).save(any());
    }

    @Test
    void missingTypeIsRejected() {
        // A crafted POST with type= binds to null. Without this guard the insert hits the
        // NOT NULL column and surfaces as a generic 500.
        DatabaseConfig c = preset(DatabaseType.MYSQL, null);
        c.setType(null);

        assertThatThrownBy(() -> service.save(c, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.type.required");
        verify(repository, never()).save(any());
    }

    @Test
    void overlongNameIsRejected() {
        DatabaseConfig c = preset(DatabaseType.MYSQL, null);
        c.setName("x".repeat(129));

        assertThatThrownBy(() -> service.save(c, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.name.too.long");
        verify(repository, never()).save(any());
    }

    @Test
    void overlongHostIsRejected() {
        DatabaseConfig c = preset(DatabaseType.MYSQL, null);
        c.setHost("h".repeat(256));

        assertThatThrownBy(() -> service.save(c, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.host.too.long");
        verify(repository, never()).save(any());
    }

    @Test
    void changingSourceToTargetIsBlockedWhenProjectsUseItAsSource() {
        DatabaseConfig incoming = stored(1L, ConnectionRole.TARGET);
        when(repository.findById(1L)).thenReturn(Optional.of(stored(1L, ConnectionRole.SOURCE)));
        when(repository.findByName("conn-x")).thenReturn(Optional.of(stored(1L, ConnectionRole.SOURCE)));
        when(projectRepository.findBySourceDbId(1L)).thenReturn(List.of(project("proj-a")));

        assertThatThrownBy(() -> service.save(incoming, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.connection.role.source.in.use:proj-a");
        verify(repository, never()).save(any());
    }

    @Test
    void changingTargetToSourceIsBlockedWhenProjectsUseItAsTarget() {
        DatabaseConfig incoming = stored(1L, ConnectionRole.TARGET);
        incoming.setRole(ConnectionRole.SOURCE);
        when(repository.findById(1L)).thenReturn(Optional.of(stored(1L, ConnectionRole.TARGET)));
        when(repository.findByName("conn-x")).thenReturn(Optional.of(stored(1L, ConnectionRole.TARGET)));
        when(projectRepository.findByTargetDbId(1L)).thenReturn(List.of(project("proj-b")));

        assertThatThrownBy(() -> service.save(incoming, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.connection.role.target.in.use:proj-b");
        verify(repository, never()).save(any());
    }

    @Test
    void roleChangeIsAllowedWhenNoProjectBlocksIt() {
        DatabaseConfig incoming = stored(1L, ConnectionRole.TARGET);
        when(repository.findById(1L)).thenReturn(Optional.of(stored(1L, ConnectionRole.SOURCE)));
        when(repository.findByName("conn-x")).thenReturn(Optional.of(stored(1L, ConnectionRole.SOURCE)));
        when(projectRepository.findBySourceDbId(1L)).thenReturn(List.of());
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.save(incoming, null, null, AccessGuard.system());

        verify(repository).save(any());
    }

    @Test
    void backfillInfersRolesFromProjectReferencesAndDefaultsUnreferencedToSource() {
        DatabaseConfig usedAsSource = stored(10L, null);
        usedAsSource.setName("s");
        DatabaseConfig usedAsTarget = stored(11L, null);
        usedAsTarget.setName("t");
        DatabaseConfig bothWays = stored(12L, null);
        bothWays.setName("b");
        DatabaseConfig unreferenced = stored(13L, null);
        unreferenced.setName("u");
        DatabaseConfig alreadyClassified = stored(14L, ConnectionRole.TARGET);
        alreadyClassified.setName("ok");
        when(repository.findAll()).thenReturn(List.of(
                usedAsSource, usedAsTarget, bothWays, unreferenced, alreadyClassified));
        when(projectRepository.findBySourceDbId(10L)).thenReturn(List.of(project("p1")));
        when(projectRepository.findBySourceDbId(11L)).thenReturn(List.of());
        when(projectRepository.findByTargetDbId(11L)).thenReturn(List.of(project("p2")));
        when(projectRepository.findBySourceDbId(12L)).thenReturn(List.of(project("p3")));
        when(projectRepository.findBySourceDbId(13L)).thenReturn(List.of());
        when(projectRepository.findByTargetDbId(13L)).thenReturn(List.of());

        service.backfillRoles();

        ArgumentCaptor<List<DatabaseConfig>> captor = ArgumentCaptor.forClass(List.class);
        verify(repository).saveAll(captor.capture());
        List<DatabaseConfig> saved = captor.getValue();
        assertThat(saved).extracting(DatabaseConfig::getId).containsExactly(10L, 11L, 12L, 13L);
        assertThat(saved).extracting(DatabaseConfig::getRole).containsExactly(
                ConnectionRole.SOURCE, ConnectionRole.TARGET,
                ConnectionRole.SOURCE, ConnectionRole.SOURCE);
    }

    @Test
    void backfillDoesNothingWhenEveryConnectionHasARole() {
        when(repository.findAll()).thenReturn(List.of(stored(1L, ConnectionRole.SOURCE)));

        service.backfillRoles();

        verify(repository, never()).saveAll(any());
    }

    // —— P0-2:Oracle CDB 挖掘账号(minerUsername/minerPassword)——

    @Test
    void minerPasswordIsEncryptedOnCreate() {
        // 挖掘密码与主密码同纪律:落库前必须加密,绝不存明文。
        DatabaseConfig c = preset(DatabaseType.ORACLE, null);
        c.setMinerUsername("C##MINER");
        when(repository.findByName(any())).thenReturn(Optional.empty());
        when(cryptoUtil.encrypt(null)).thenReturn(null); // 主密码同路径,rawPassword=null
        when(cryptoUtil.encrypt("miner-secret")).thenReturn("enc-miner");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig saved = service.save(c, null, "miner-secret", AccessGuard.system());

        assertThat(saved.getMinerPassword()).isEqualTo("enc-miner");
        assertThat(saved.getMinerUsername()).isEqualTo("C##MINER");
    }

    @Test
    void blankMinerPasswordOnUpdateKeepsExisting() {
        // 与 rawPassword 同一约定:更新时留空 = 保留旧值,表单不必回传密钥。
        DatabaseConfig existing = stored(1L, ConnectionRole.SOURCE, DatabaseType.ORACLE);
        existing.setMinerPassword("old-enc");
        DatabaseConfig incoming = stored(1L, ConnectionRole.SOURCE, DatabaseType.ORACLE);
        when(repository.findById(1L)).thenReturn(Optional.of(existing));
        when(repository.findByName("conn-x")).thenReturn(Optional.of(existing));
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig saved = service.save(incoming, null, "", AccessGuard.system());

        assertThat(saved.getMinerPassword()).isEqualTo("old-enc");
        verify(cryptoUtil, never()).encrypt("");
    }

    @Test
    void newMinerPasswordOnUpdateReplacesExisting() {
        DatabaseConfig existing = stored(1L, ConnectionRole.SOURCE, DatabaseType.ORACLE);
        existing.setMinerPassword("old-enc");
        DatabaseConfig incoming = stored(1L, ConnectionRole.SOURCE, DatabaseType.ORACLE);
        when(repository.findById(1L)).thenReturn(Optional.of(existing));
        when(repository.findByName("conn-x")).thenReturn(Optional.of(existing));
        when(cryptoUtil.encrypt("fresh")).thenReturn("enc-fresh");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig saved = service.save(incoming, null, "fresh", AccessGuard.system());

        assertThat(saved.getMinerPassword()).isEqualTo("enc-fresh");
    }

    @Test
    void minerCredentialsAreClearedWhenTheConnectionIsNoLongerAnOracleSource() {
        // The mining account only exists for Oracle CDB sources; the form disables the two
        // fields everywhere else, so the username arrives null. Preserving the password
        // would leave a hidden credential behind that the next "leave blank to keep" save
        // silently reuses if the connection is switched back.
        DatabaseConfig existing = stored(1L, ConnectionRole.SOURCE);
        existing.setMinerUsername("C##MINER");
        existing.setMinerPassword("old-enc");
        DatabaseConfig incoming = stored(1L, ConnectionRole.SOURCE);
        when(repository.findById(1L)).thenReturn(Optional.of(existing));
        when(repository.findByName("conn-x")).thenReturn(Optional.of(existing));
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig saved = service.save(incoming, null, "", AccessGuard.system());

        assertThat(saved.getMinerUsername()).isNull();
        assertThat(saved.getMinerPassword()).isNull();
    }

    @Test
    void anOracleTargetAlsoDropsMiningCredentials() {
        // Only a *source* is mined; an Oracle target never reads its own logs.
        DatabaseConfig existing = stored(1L, ConnectionRole.TARGET, DatabaseType.ORACLE);
        existing.setMinerUsername("C##MINER");
        existing.setMinerPassword("old-enc");
        DatabaseConfig incoming = stored(1L, ConnectionRole.TARGET, DatabaseType.ORACLE);
        when(repository.findById(1L)).thenReturn(Optional.of(existing));
        when(repository.findByName("conn-x")).thenReturn(Optional.of(existing));
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig saved = service.save(incoming, null, "", AccessGuard.system());

        assertThat(saved.getMinerUsername()).isNull();
        assertThat(saved.getMinerPassword()).isNull();
    }

    @Test
    void aPresetDropsACustomFamilyOverride() {
        // A stale select value from the form (or a crafted POST) must not survive on a preset:
        // the preset's own family is what the cycle reads.
        DatabaseConfig preset = preset(DatabaseType.MYSQL, null);
        preset.setDialectFamily(DatabaseType.DialectFamily.ORACLE);
        when(cryptoUtil.encrypt("pw")).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig saved = service.save(preset, "pw", null, AccessGuard.system());

        assertThat(saved.getDialectFamily()).isNull();
    }

    @Test
    void aCustomConnectionKeepsItsDeclaredFamily() {
        DatabaseConfig custom = new DatabaseConfig();
        custom.setName("custom-pg");
        custom.setType(DatabaseType.CUSTOM);
        custom.setRole(ConnectionRole.SOURCE);
        custom.setCustomUrl("jdbc:other://host/db");
        custom.setCustomDriver("com.example.Driver");
        custom.setDialectFamily(DatabaseType.DialectFamily.POSTGRES);
        when(cryptoUtil.encrypt("pw")).thenReturn("enc");
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        DatabaseConfig saved = service.save(custom, "pw", null, AccessGuard.system());

        assertThat(saved.getDialectFamily()).isEqualTo(DatabaseType.DialectFamily.POSTGRES);
    }

    @Test
    void deletingAMissingConnectionIsRejectedWithAnI18nKey() {
        // findById rather than existsById: delete() loads the row so the audit entry can
        // name the connection it destroyed.
        when(repository.findById(42L)).thenReturn(Optional.empty());

        // deleteById would throw EmptyResultDataAccessException, which a double-clicked or
        // two-tab delete would surface as a 500 instead of a plain "already gone" message.
        assertThatThrownBy(() -> service.delete(42L, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.connection.missing");
        verify(repository, never()).deleteById(any());
    }

    @Test
    void deletingAConnectionIsAuditedByName() {
        DatabaseConfig existing = preset(DatabaseType.MYSQL, null);
        existing.setId(7L);
        when(repository.findById(7L)).thenReturn(Optional.of(existing));
        when(projectRepository.findBySourceDbIdOrTargetDbId(7L, 7L)).thenReturn(List.of());

        service.delete(7L, AccessGuard.system());

        verify(repository).deleteById(7L);
        // The audit trail is the only place left that names a destroyed connection.
        verify(auditService).record(eq(AuditAction.DB_DELETE), contains("conn-MYSQL"));
    }
}
