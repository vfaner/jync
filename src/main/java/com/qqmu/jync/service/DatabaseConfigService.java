package com.qqmu.jync.service;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.DbMetricSampleRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.ConnectionParams;
import com.qqmu.jync.service.connection.ConnectionTestService;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.connection.DriverPresence;
import com.qqmu.jync.service.etl.mongo.MongoUriBuilder;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;

/** CRUD and validation for database connection configurations. */
@Service
@Slf4j
public class DatabaseConfigService {

    private final DatabaseConfigRepository repository;
    private final ProjectRepository projectRepository;
    private final SyncTaskStore taskStore;
    private final DataSourceManager dataSourceManager;
    private final ConnectionTestService connectionTestService;
    private final CryptoUtil cryptoUtil;
    private final AdminAuditService auditService;
    private final DbMetricSampleRepository metricSampleRepository;

    /** Optional so hand-built service tests keep their constructor; production injects them. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlTaskRepository etlTaskRepository;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlBatchRepository etlBatchRepository;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowNodeRepository etlWorkflowNodeRepository;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowRepository etlWorkflowRepository;

    public DatabaseConfigService(DatabaseConfigRepository repository,
                                 ProjectRepository projectRepository,
                                 SyncTaskStore taskStore,
                                 DataSourceManager dataSourceManager,
                                 ConnectionTestService connectionTestService,
                                 CryptoUtil cryptoUtil,
                                 AdminAuditService auditService,
                                 DbMetricSampleRepository metricSampleRepository) {
        this.repository = repository;
        this.projectRepository = projectRepository;
        this.taskStore = taskStore;
        this.dataSourceManager = dataSourceManager;
        this.connectionTestService = connectionTestService;
        this.cryptoUtil = cryptoUtil;
        this.auditService = auditService;
        this.metricSampleRepository = metricSampleRepository;
    }

    public List<DatabaseConfig> findAll() {
        return repository.findAllByOrderByNameAsc();
    }

    /** Batched lookup for pages that show names for a handful of ids. */
    public List<DatabaseConfig> findAllById(java.util.Collection<Long> ids) {
        return ids == null || ids.isEmpty() ? List.of() : repository.findAllById(ids);
    }

    public List<DatabaseConfig> findByRole(ConnectionRole role) {
        return repository.findByRoleOrderByNameAsc(role);
    }

    public Page<DatabaseConfig> findPageByRole(ConnectionRole role, int page, int size) {
        Pageable pageable = PageRequest.of(Math.max(0, page), size);
        return repository.findByRoleOrderByNameAsc(role, pageable);
    }

    /** Connection tab page, optionally filtered by a case-insensitive name fragment. */
    public Page<DatabaseConfig> findPageByRole(ConnectionRole role, String query, int page,
                                               int size) {
        Pageable pageable = PageRequest.of(Math.max(0, page), size);
        String name = query == null ? "" : query.trim();
        return name.isEmpty()
                ? repository.findByRoleOrderByNameAsc(role, pageable)
                : repository.findByRoleAndNameContainingIgnoreCaseOrderByNameAsc(
                        role, name, pageable);
    }

    public long countByRole(ConnectionRole role) {
        return repository.countByRole(role);
    }

    public Optional<DatabaseConfig> findByName(String name) {
        return repository.findByName(name);
    }

    public Optional<DatabaseConfig> findById(Long id) {
        return repository.findById(id);
    }

    /** Lightweight connection rows for the workflow editor's SCRIPT palette. */
    public List<DatabaseConfigRepository.PaletteOption> paletteOptions() {
        return repository.findPaletteOptions();
    }

    /** Every sync task that uses this connection as source or target. */
    public List<Project> projectsUsing(Long connectionId) {
        return projectRepository.findBySourceDbIdOrTargetDbId(connectionId, connectionId);
    }

    /**
     * The same "is a round in flight?" rule {@code ProjectService.isRunning} uses: an enabled
     * project, or a stopped one whose previous round still holds a live lease. Connection
     * edits evict the shared pool, so a finishing round counts too — not only enabled tasks.
     */
    public boolean isRunning(Project project) {
        if (project == null) {
            return false;
        }
        if (Boolean.TRUE.equals(project.getEnabled())) {
            return true;
        }
        if (project.getId() == null) {
            return false;
        }
        SyncTask task = taskStore.find(project.getId()).orElse(null);
        if (task == null || task.getLockOwner() == null) {
            return false;
        }
        return task.getLockExpiresAt() == null
                || task.getLockExpiresAt().isAfter(java.time.Instant.now());
    }

    /**
     * Changes only the free-form JDBC {@code extraParams} of an existing connection.
     *
     * <p>Identity and security fields (host, port, database, accounts, password, custom URL
     * or driver jar) are never touched. {@link #save} re-applies its own guards: the caller
     * must be able to edit the connection, and no project using it may be running. That is
     * also why the assistant's card is refused when any dependent project is enabled — the
     * connection pool is shared.
     */
    @Transactional
    public DatabaseConfig updateExtraParams(Long connectionId, java.util.Map<String, String> set,
                                            List<String> remove, AccessGuard actor) {
        DatabaseConfig existing = repository.findById(connectionId)
                .orElseThrow(() -> new IllegalArgumentException("error.connection.not.found"));
        actor.requireEditable(existing.getOwnerUsername());
        // Same guard as save(), but without the appended project names: this path returns a
        // message key to the assistant's card, and "key:names" would render verbatim.
        List<Project> using = projectsUsing(connectionId);
        if (!actor.isAdmin() && using.stream()
                .anyMatch(project -> !actor.canEdit(project.getOwnerUsername()))) {
            // A driver parameter affects every task on the connection. An operator must not
            // change it under somebody else's task even though they own the connection row.
            throw new IllegalStateException("error.connection.sharedByOthers");
        }
        boolean running = using.stream().anyMatch(this::isRunning);
        if (running) {
            throw new IllegalStateException("error.connection.edit.running");
        }
        // Merge against the freshly loaded string: a concurrent edit to another parameter is
        // preserved instead of being overwritten by the card's snapshot.
        existing.setExtraParams(ConnectionParams.merge(existing.getExtraParams(), set, remove));
        // Blank raw passwords keep the stored ciphertext, so this does not round-trip secrets.
        return save(existing, "", "", actor);
    }

    public long count() {
        return repository.count();
    }

    /**
     * Creates or updates a connection.
     *
     * <p>The password is encrypted before storage. An empty password on an update means "keep
     * the existing one", so the edit form never has to round-trip the secret to the browser.
     *
     * <p>{@code rawMinerPassword} follows the same contract — encrypted before storage;
     * null/blank on update keeps the existing secret. The miner credentials only matter for
     * Oracle CDB sources using LOGMINER_CDC; every other type ignores them.
     */
    @Transactional
    public DatabaseConfig save(DatabaseConfig config, String rawPassword,
                               String rawMinerPassword, AccessGuard actor) {
        boolean isNew = config.getId() == null;
        DatabaseConfig existing = isNew ? null : repository.findById(config.getId())
                .orElseThrow(() -> new IllegalArgumentException("error.connection.not.found"));
        // 只在 jar 被新增或改写时要求管理员：库内已有的自定义驱动不能被普通运维的
        // 无关编辑（改 JDBC 参数、改密码）挡住，否则表单保存会无缘无故失败。
        requireAdminForCustomJar(config, existing == null ? null : existing.getCustomJarPath(),
                actor);
        requireAdminForCustomDriver(config,
                existing == null ? null : existing.getCustomDriver(), actor);
        validate(config);
        validateOptions(config);
        // The mining account exists only for an Oracle source: every other type/role hides
        // the two fields (so the username arrives null) and never reads them. Clearing both
        // keeps a hidden ciphertext from surviving a type/role switch and being silently
        // reused the next time the connection is an Oracle source.
        boolean minerApplicable = config.getType() == DatabaseType.ORACLE
                && config.getRole() == ConnectionRole.SOURCE;
        if (!minerApplicable) {
            config.setMinerUsername(null);
            config.setMinerPassword(null);
        }

        if (config.getId() != null) {
            actor.requireEditable(existing.getOwnerUsername());
            // Ownership is never the form's to set: a crafted POST must not move the resource
            // to another account, and an edit must not blank it either.
            config.setOwnerUsername(existing.getOwnerUsername());
            // Saving evicts the cached pool. Under a running project that means the next
            // acquisition in an in-flight cycle switches host/credentials mid-run, and a CDC
            // consumer keeps its old config snapshot until restarted — the UI would claim a
            // connection the consumer is not using. Refuse until the project is stopped.
            List<Project> running = projectRepository
                    .findBySourceDbIdOrTargetDbId(config.getId(), config.getId()).stream()
                    .filter(p -> Boolean.TRUE.equals(p.getEnabled()))
                    .toList();
            if (!running.isEmpty()) {
                throw new IllegalStateException(
                        "error.connection.edit.running:" + joinNames(running));
            }
            if (existing.getRole() != null && existing.getRole() != config.getRole()) {
                // Reclassifying a connection that projects already depend on would silently
                // remove it from the project form's selector on the other side.
                List<Project> blocking = config.getRole() == ConnectionRole.TARGET
                        ? projectRepository.findBySourceDbId(config.getId())
                        : projectRepository.findByTargetDbId(config.getId());
                if (!blocking.isEmpty()) {
                    String key = config.getRole() == ConnectionRole.TARGET
                            ? "error.connection.role.source.in.use:"
                            : "error.connection.role.target.in.use:";
                    throw new IllegalStateException(key + joinNames(blocking));
                }
            }
            // ETL tasks, batches and SCRIPT workflow nodes keep their own foreign-key
            // references (and select connections by role), so a role flip would hide or
            // break them even when no sync project uses the connection.
            if (existing.getRole() != null && existing.getRole() != config.getRole()) {
                List<String> etlUsers = etlUsers(config.getId());
                if (!etlUsers.isEmpty()) {
                    throw new IllegalStateException(
                            "error.connection.role.etl.in.use:" + String.join(", ", etlUsers));
                }
            }
            if (rawPassword == null || rawPassword.isEmpty()) {
                config.setPassword(existing.getPassword());
            } else {
                config.setPassword(cryptoUtil.encrypt(rawPassword));
            }
            if (minerApplicable) {
                if (rawMinerPassword == null || rawMinerPassword.isEmpty()) {
                    config.setMinerPassword(existing.getMinerPassword());
                } else {
                    config.setMinerPassword(cryptoUtil.encrypt(rawMinerPassword));
                }
            }
            config.setCreatedAt(existing.getCreatedAt());
        } else {
            config.setOwnerUsername(actor.username());
            config.setPassword(cryptoUtil.encrypt(rawPassword));
            if (minerApplicable && rawMinerPassword != null && !rawMinerPassword.isEmpty()) {
                config.setMinerPassword(cryptoUtil.encrypt(rawMinerPassword));
            }
        }

        // Blank/zero means "follow sync.max-pool-size"; a real override is kept in the same
        // range the pool builder accepts (2..100).
        if (config.getPoolSize() != null) {
            config.setPoolSize(config.getPoolSize() <= 0 ? null
                    : Math.max(2, Math.min(100, config.getPoolSize())));
        }

        // Default the port from the product when the user left it blank — except where a
        // blank port is deliberate (SQL Server named instances, which have no fixed port).
        if (config.getPort() == null && config.getType() != null && !config.getType().isCustom()
                && !config.getType().allowsBlankPort()) {
            config.setPort(config.getType().getDefaultPort());
        }

        DatabaseConfig saved = repository.save(config);
        // Drop the cached pool so the next connection picks up the new settings.
        dataSourceManager.evict(saved.getId());
        // Names and types only — never the password, encrypted or raw, and no host details
        // beyond what the connection's own name already says.
        auditService.record(AuditAction.DB_SAVE,
                AuditDetail.of("audit.detail.dbSave",
                        isNew ? "@created" : "@updated", saved.getName(),
                        "@type:" + saved.getType()));
        log.info("Saved database connection '{}' ({})", saved.getName(), saved.getType());
        return saved;
    }

    /**
     * A custom driver class name is loaded reflectively (static initializers included), so
     * changing it is as powerful as changing the jar path: admin-only.
     */
    private static void requireAdminForCustomDriver(DatabaseConfig config, String storedDriver,
                                                    AccessGuard actor) {
        if (config == null || actor == null) {
            return;
        }
        String driver = config.getCustomDriver();
        if (driver == null || driver.isBlank()
                || driver.trim().equals(storedDriver == null ? null : storedDriver.trim())
                || actor.isAdmin()) {
            return;
        }
        throw new IllegalArgumentException("error.connection.driver.adminOnly");
    }

    /**
     * Loading an arbitrary jar executes its static initializers as the Jync service account.
     * Operators may configure built-in drivers, but naming a jar file is an administrator
     * action (the same boundary the system-config import already has).
     */
    private static void requireAdminForCustomJar(DatabaseConfig config, String storedJarPath,
                                                 AccessGuard actor) {
        if (config == null || actor == null) {
            return;
        }
        String jar = config.getCustomJarPath();
        if (jar == null || jar.isBlank()
                || jar.trim().equals(storedJarPath == null ? null : storedJarPath.trim())
                || actor.isAdmin()) {
            return;
        }
        throw new IllegalArgumentException("error.connection.driver.adminOnly");
    }

    private void validate(DatabaseConfig config) {
        validateFields(config);
        repository.findByName(config.getName()).ifPresent(existing -> {
            if (!existing.getId().equals(config.getId())) {
                throw new IllegalArgumentException("error.connection.name.duplicate");
            }
        });
    }

    /**
     * Validation shared by the save form and configuration-package import: package rows
     * bypass {@link #save}, so they must pass the same column/URL/parameter invariants.
     */
    public static void validateForImport(DatabaseConfig config) {
        validateFields(config);
        validateOptions(config);
    }

    private static void validateOptions(DatabaseConfig config) {
        // The assembled-URL check only sees a typed custom URL. A preset connection stores
        // driver properties in extraParams, and those reach the driver too — refuse an
        // unsafe key while the operator is still on the form instead of dropping it
        // silently at the next connection open.
        if (org.springframework.util.StringUtils.hasText(config.getExtraParams())) {
            for (String token : config.getExtraParams().trim().split("[&;]")) {
                if (!org.springframework.util.StringUtils.hasText(token)) {
                    continue;
                }
                int eq = token.indexOf('=');
                String key = (eq >= 0 ? token.substring(0, eq) : token).trim();
                String value = eq >= 0 ? token.substring(eq + 1).trim() : "";
                com.qqmu.jync.service.connection.DataSourceManager
                        .validatedExtraParam(key, value);
            }
        }
        // A custom URL can carry driver properties the extra-param blacklist never sees
        // (plaintext credentials above all). Refuse it here, on the form, instead of
        // letting the connection fail on every open with a runtime-only error.
        if (org.springframework.util.StringUtils.hasText(config.getCustomUrl())) {
            com.qqmu.jync.service.connection.DataSourceManager.validateCustomUrl(
                    config.getCustomUrl().trim(), config.getName());
        }
    }

    private static void validateFields(DatabaseConfig config) {
        if (config.getRole() == null) {
            throw new IllegalArgumentException("error.connection.role.required");
        }
        if (config.getName() == null || config.getName().isBlank()) {
            throw new IllegalArgumentException("error.connection.name.required");
        }
        config.setName(config.getName().trim());
        if (config.getName().length() > 128) {
            throw new IllegalArgumentException("error.connection.name.too.long");
        }

        DatabaseType type = config.getType();
        if (type == null) {
            // A crafted POST with type= binds to null; the NOT NULL column would otherwise
            // surface as a generic 500.
            throw new IllegalArgumentException("error.connection.type.required");
        }
        // The family override only means anything for CUSTOM; a preset already declares its
        // own family. Clearing it keeps a type switch (or a crafted POST) from carrying a
        // stale override into the next cycle.
        if (type != DatabaseType.CUSTOM) {
            config.setDialectFamily(null);
        }
        // Column-length guards: an overlong value otherwise fails deep in JPA as an English 500.
        checkLength(config.getHost(), 255, "error.connection.host.too.long");
        checkLength(config.getDatabaseName(), 255, "error.connection.database.too.long");
        checkLength(config.getSchemaName(), 128, "error.connection.schema.too.long");
        checkLength(config.getUsername(), 255, "error.connection.username.too.long");
        checkLength(config.getMinerUsername(), 255, "error.connection.username.too.long");
        checkLength(config.getCustomDriver(), 255, "error.connection.driver.too.long");
        checkLength(config.getCustomJarPath(), 1024, "error.connection.jarpath.too.long");
        if (config.getPort() != null
                && (config.getPort() < 1 || config.getPort() > 65535)) {
            // A crafted POST or an old bookmark can carry 0/negative/70000; without this the
            // bad value is saved and every later connection attempt fails in the driver.
            throw new IllegalArgumentException("error.connection.port.invalid");
        }
        if (type == DatabaseType.MONGODB_NATIVE) {
            // The native Mongo preset is source-only and has no JDBC driver: the jar check and
            // the JDBC host/URL rules below do not apply. Its URI is validated as a whole.
            if (config.getRole() != ConnectionRole.SOURCE) {
                throw new IllegalArgumentException("error.mongodb.native.sourceOnly");
            }
            config.setCustomDriver(null);
            config.setCustomJarPath(null);
            MongoUriBuilder.validate(config);
            return;
        }
        if (type == DatabaseType.CUSTOM) {
            // Without these three a custom connection cannot be opened at all.
            if (config.getCustomUrl() == null || config.getCustomUrl().isBlank()) {
                throw new IllegalArgumentException("error.custom.url.required");
            }
            if (config.getCustomDriver() == null || config.getCustomDriver().isBlank()) {
                throw new IllegalArgumentException("error.custom.driver.required");
            }
        } else {
            if (config.getHost() == null || config.getHost().isBlank()) {
                if (config.getCustomUrl() == null || config.getCustomUrl().isBlank()) {
                    throw new IllegalArgumentException("error.connection.host.required");
                }
            }
            if ((type == DatabaseType.TDENGINE || type == DatabaseType.IOTDB)
                    && (config.getDatabaseName() == null || config.getDatabaseName().isBlank())
                    && (config.getCustomUrl() == null || config.getCustomUrl().isBlank())) {
                // A blank database still opens the connection, but the metadata reader then
                // has no current database to qualify a single object with (TDengine's
                // SELECT DATABASE() and IoTDB's SHOW CURRENT_DATABASE both answer nothing);
                // failing here beats failing on the first sync.
                throw new IllegalArgumentException(type == DatabaseType.TDENGINE
                        ? "error.connection.tdengine.database.required"
                        : "error.connection.iotdb.database.required");
            }
            // GBase / Oscar and any future preset without a bundled driver must bring a jar,
            // otherwise the failure surfaces much later in English at sync time.
            if (DriverPresence.externalJarRequired(type, config.getCustomDriver())
                    && (config.getCustomJarPath() == null || config.getCustomJarPath().isBlank())) {
                throw new IllegalArgumentException("error.driver.jar.required");
            }
        }
    }

    private static void checkLength(String value, int max, String messageKey) {
        if (value != null && value.length() > max) {
            throw new IllegalArgumentException(messageKey);
        }
    }

    /**
     * Deletes a connection, refusing when a project still points at it.
     *
     * <p>Removing it silently would leave those projects permanently broken with a confusing
     * error at sync time, so the check happens here where it can be explained.
     */
    @Transactional
    public void delete(Long id, AccessGuard actor) {
        // findById rather than existsById: the audit entry should name what was destroyed.
        DatabaseConfig victim = repository.findById(id)
                // deleteById on a missing row throws EmptyResultDataAccessException, which a
                // double-clicked or two-tab delete would surface as a 500.
                .orElseThrow(() -> new IllegalArgumentException("error.connection.missing"));
        actor.requireEditable(victim.getOwnerUsername());
        List<Project> dependents = projectRepository.findBySourceDbIdOrTargetDbId(id, id);
        if (!dependents.isEmpty()) {
            throw new IllegalStateException("error.connection.in.use:" + joinNames(dependents));
        }
        List<String> etlUsers = etlUsers(id);
        if (!etlUsers.isEmpty()) {
            throw new IllegalStateException(
                    "error.connection.etl.in.use:" + String.join(", ", etlUsers));
        }
        dataSourceManager.evict(id);
        // The samples describe a connection that is about to stop existing; left behind they
        // would keep growing the metadata store with rows no page can reach.
        metricSampleRepository.deleteByConnectionId(id);
        repository.deleteById(id);
        auditService.record(AuditAction.DB_DELETE,
                AuditDetail.of("audit.detail.dbDelete", victim.getName(),
                        "@type:" + victim.getType()));
        log.info("Deleted database connection {}", id);
    }

    /** Tests a saved connection. */
    public ConnectionTestService.TestResult test(Long id) {
        DatabaseConfig config = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.connection.not.found"));
        return connectionTestService.test(config);
    }

    /**
     * Tests an unsaved connection built from form input.
     *
     * <p>Lets the user verify settings before committing them, which matters most for custom
     * drivers where the jar path and class name are easy to get wrong.
     *
     * <p>Both secrets follow save's contract: a blank field on an edit means "keep the stored
     * one". The mining password is not decoration — the LogMiner readiness probe decides
     * whether a CDB source has a mining account configured from it, so dropping it made every
     * test of a saved CDB source report a red "configure the miner" check.
     *
     * <p>Naming a stored row is a reference to it: only its owner (or an administrator) may
     * borrow its secrets, and the form chooses the host they are sent to.
     */
    public ConnectionTestService.TestResult testTransient(DatabaseConfig config, String rawPassword,
                                                         String rawMinerPassword, AccessGuard actor) {
        DatabaseConfig existing = existingForTest(config, actor);
        requireAdminForCustomJar(config, existing == null ? null : existing.getCustomJarPath(),
                actor);
        if (rawPassword != null && !rawPassword.isEmpty()) {
            config.setPassword(cryptoUtil.encrypt(rawPassword));
        } else if (existing != null) {
            config.setPassword(existing.getPassword());
        }
        if (rawMinerPassword != null && !rawMinerPassword.isEmpty()) {
            config.setMinerPassword(cryptoUtil.encrypt(rawMinerPassword));
        } else if (existing != null) {
            config.setMinerPassword(existing.getMinerPassword());
        }
        return connectionTestService.test(config);
    }

    /** Loads the row the form names, refusing a stale id owned by someone else. */
    private DatabaseConfig existingForTest(DatabaseConfig config, AccessGuard actor) {
        if (config.getId() == null) {
            return null;
        }
        DatabaseConfig existing = repository.findById(config.getId()).orElse(null);
        if (existing != null) {
            actor.requireEditable(existing.getOwnerUsername());
        }
        return existing;
    }

    /**
     * The URL that would be used, shown in the UI so the user can sanity-check it. The native
     * Mongo preset renders a masked {@code mongodb://} URI; every JDBC preset keeps rendering
     * the JDBC URL.
     */
    public String previewUrl(DatabaseConfig config) {
        try {
            if (config != null && config.effectiveType() == DatabaseType.MONGODB_NATIVE) {
                return MongoUriBuilder.preview(config);
            }
            return dataSourceManager.buildJdbcUrl(config);
        } catch (RuntimeException e) {
            return "(" + e.getMessage() + ")";
        }
    }

    /** Distinct labels of ETL tasks/batches/workflow SCRIPT nodes referencing a connection. */
    private List<String> etlUsers(Long connectionId) {
        if (connectionId == null) {
            return List.of();
        }
        LinkedHashSet<String> names = new LinkedHashSet<>();
        if (etlTaskRepository != null) {
            for (com.qqmu.jync.model.EtlTask task : etlTaskRepository.findUsingConnection(
                    connectionId, com.qqmu.jync.model.EtlTargetKind.KAFKA)) {
                if (task != null) {
                    names.add("ETL task: " + (task.getName() == null
                            ? String.valueOf(task.getId()) : task.getName()));
                }
            }
        }
        if (etlBatchRepository != null) {
            for (com.qqmu.jync.model.EtlBatch batch : etlBatchRepository.findUsingConnection(
                    connectionId, com.qqmu.jync.model.EtlTargetKind.KAFKA)) {
                if (batch != null) {
                    names.add("ETL batch: " + (batch.getName() == null
                            ? String.valueOf(batch.getId()) : batch.getName()));
                }
            }
        }
        if (etlWorkflowNodeRepository != null) {
            for (com.qqmu.jync.model.EtlWorkflowNode node
                    : etlWorkflowNodeRepository.findByScriptConnectionId(connectionId)) {
                if (node == null) {
                    continue;
                }
                String workflowName = null;
                if (etlWorkflowRepository != null && node.getWorkflowId() != null) {
                    workflowName = etlWorkflowRepository.findById(node.getWorkflowId())
                            .map(com.qqmu.jync.model.EtlWorkflow::getName).orElse(null);
                }
                names.add("Workflow script: " + (workflowName == null
                        ? String.valueOf(node.getWorkflowId()) : workflowName));
            }
        }
        return new ArrayList<>(names);
    }

    private static String joinNames(List<Project> projects) {
        return projects.stream().map(Project::getName)
                .reduce((a, b) -> a + ", " + b).orElse("");
    }

    /**
     * Backfills the role column for rows created before source/target classification existed:
     * ddl-auto=update adds the column as nullable, so existing connections start with NULL.
     * The role is inferred from how projects reference the connection; unreferenced rows
     * default to SOURCE and can be reclassified by the user as long as no project blocks it.
     */
    @EventListener(ApplicationReadyEvent.class)
    @Transactional
    public void backfillRoles() {
        List<DatabaseConfig> missing = new ArrayList<>();
        for (DatabaseConfig config : repository.findAll()) {
            if (config.getRole() != null) {
                continue;
            }
            if (!projectRepository.findBySourceDbId(config.getId()).isEmpty()) {
                config.setRole(ConnectionRole.SOURCE);
            } else if (!projectRepository.findByTargetDbId(config.getId()).isEmpty()) {
                config.setRole(ConnectionRole.TARGET);
            } else {
                config.setRole(ConnectionRole.SOURCE);
            }
            missing.add(config);
        }
        if (!missing.isEmpty()) {
            repository.saveAll(missing);
            log.info("Backfilled source/target role for {} existing connection(s)", missing.size());
        }
    }
}
