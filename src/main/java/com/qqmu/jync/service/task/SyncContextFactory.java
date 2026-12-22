package com.qqmu.jync.service.task;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.function.BooleanSupplier;

import org.springframework.stereotype.Service;

import tools.jackson.databind.ObjectMapper;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.RedisProjectionConfig;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.service.CaptureStrategyParser;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.connection.OracleVersionResolver;
import com.qqmu.jync.service.connection.ServerVersionResolver;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;
import com.qqmu.jync.service.sync.ConnectionProvider;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.util.MetadataStoreEndpoint;

import lombok.extern.slf4j.Slf4j;

/** Assembles the {@link SyncContext} for a project: both endpoints, dialects and schemas. */
@Service
@Slf4j
public class SyncContextFactory {

    private final DatabaseConfigRepository databaseConfigRepository;
    private final DataSourceManager dataSourceManager;
    private final MetadataReaderFactory readerFactory;
    private final SqlDialectFactory dialectFactory;
    private final OracleVersionResolver oracleVersionResolver;
    private final ServerVersionResolver serverVersionResolver;
    private final SyncProperties properties;
    private final ObjectMapper objectMapper;
    private final PoolActivity poolActivity;

    /** Field-injected so tests constructing the factory directly keep their constructor. */
    @org.springframework.beans.factory.annotation.Value(
            "${spring.datasource.hikari.jdbc-url:${spring.datasource.url:}}")
    private String metadataDatasourceUrl = "";

    public SyncContextFactory(DatabaseConfigRepository databaseConfigRepository,
                              DataSourceManager dataSourceManager,
                              MetadataReaderFactory readerFactory,
                              SqlDialectFactory dialectFactory,
                              OracleVersionResolver oracleVersionResolver,
                              ServerVersionResolver serverVersionResolver,
                              SyncProperties properties,
                              ObjectMapper objectMapper,
                              PoolActivity poolActivity) {
        this.databaseConfigRepository = databaseConfigRepository;
        this.dataSourceManager = dataSourceManager;
        this.readerFactory = readerFactory;
        this.dialectFactory = dialectFactory;
        this.oracleVersionResolver = oracleVersionResolver;
        this.serverVersionResolver = serverVersionResolver;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.poolActivity = poolActivity;
    }

    /**
     * Builds the context, resolving each side's effective schema by connecting to it.
     *
     * @throws IllegalStateException when either endpoint is unconfigured or unreachable, since
     *                              a cycle cannot start without both
     */
    public SyncContext build(Project project, String lockOwner, BooleanSupplier lockRenewer) {
        return build(project, lockOwner, lockRenewer, null);
    }

    /**
     * Builds the context, resolving each side's effective schema by connecting to it.
     *
     * @param stopRequested answers whether a running cycle should abort; {@code null} for
     *                      callers that stop their work another way (CDC consumers, tests)
     * @throws IllegalStateException when either endpoint is unconfigured or unreachable, since
     *                              a cycle cannot start without both
     */
    public SyncContext build(Project project, String lockOwner, BooleanSupplier lockRenewer,
                             BooleanSupplier stopRequested) {
        if (project.getSourceDbId() == null || project.getTargetDbId() == null) {
            throw new IllegalStateException(
                    "Project '" + project.getName() + "' has no source or target database configured");
        }

        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElseThrow(() -> new IllegalStateException(
                        "Source database config " + project.getSourceDbId() + " no longer exists"));
        DatabaseConfig target = databaseConfigRepository.findById(project.getTargetDbId())
                .orElseThrow(() -> new IllegalStateException(
                        "Target database config " + project.getTargetDbId() + " no longer exists"));

        SyncConfig config = parseConfig(project);
        applyCdcBaselineDefaults(config);

        DatabaseType.DialectFamily sourceFamily = source.resolvedFamily();
        DatabaseType.DialectFamily targetFamily = target.resolvedFamily();
        MetadataReader sourceReader = readerFactory.forType(source.getType(), sourceFamily);
        MetadataReader targetReader = readerFactory.forType(target.getType(), targetFamily);

        String sourceSchema = resolveSchema(source, sourceReader);
        String targetSchema = resolveSchema(target, targetReader);
        // The source only needs its version for the full load's key sampling (MySQL-family
        // window functions), so the Oracle grammar probe stays target-only as before.
        Integer sourceMajorVersion = serverVersionResolver.majorVersion(source);
        // The target's DDL does vary by Oracle version: effective (product vs COMPATIBLE)
        // major, downgraded to the pre-12 emulation when a live grammar probe shows the
        // server does not actually accept AS IDENTITY. DM/YashanDB are routed by the dialect
        // factory itself, not by this number.
        Integer targetMajorVersion = targetFamily == DatabaseType.DialectFamily.ORACLE
                ? resolveDialectVersion(target) : serverVersionResolver.majorVersion(target);

        // Incremental windows and CDC replay commit in front of live applications, so they
        // keep the global batch budget; the project's own batchSize now tunes the full load
        // only (it was never a scheduling concern, despite living next to the schedule form).
        int batchSize = properties.getBatchSize();
        int fullLoadBatchSize = resolveFullLoadBatchSize(config);
        int fullLoadFetchSize = resolveFullLoadFetchSize();
        int fullLoadParallelism = resolveFullLoadParallelism(config, source, target);

        SyncContext context = SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(source)
                .targetConfig(target)
                .sourceType(source.getType())
                .targetType(target.getType())
                // The families the readers and dialects were picked by, so the write paths
                // can make the same decisions instead of reading GENERIC off a CUSTOM type.
                .sourceFamily(sourceFamily)
                .targetFamily(targetFamily)
                .sourceSchema(sourceSchema)
                .targetSchema(targetSchema)
                .sourceReader(sourceReader)
                .targetReader(targetReader)
                // Source metadata reports the real spelling (quoted lower/mixed-case
                // Oracle/DM tables included). Preserve it when quoting source SQL; only the
                // target folds bare names by default (applyTargetDialectOptions).
                .sourceDialect(dialectFactory.forType(source.getType(), sourceMajorVersion,
                                sourceFamily).withPreserveIdentifierCase(true))
                .targetDialect(isolatedTargetDialect(applyTargetDialectOptions(
                        dialectFactory.forType(target.getType(), targetMajorVersion,
                                targetFamily),
                        config)))
                .batchSize(batchSize)
                .fullLoadBatchSize(fullLoadBatchSize)
                .fullLoadFetchSize(fullLoadFetchSize)
                .fullLoadParallelism(fullLoadParallelism)
                .deferSecondaryIndexes(properties.isDeferSecondaryIndexes())
                .deferUniqueIndexesBaseline(properties.isDeferUniqueIndexesBaseline())
                .lockOwner(lockOwner)
                .lockRenewer(lockRenewer)
                .stopRequested(stopRequested)
                .connectionProvider(new ConnectionProvider() {
                    @Override
                    public Connection open(DatabaseConfig config) throws SQLException {
                        return dataSourceManager.getConnection(config);
                    }

                    @Override
                    public Connection openWaiting(DatabaseConfig config) throws SQLException {
                        // Chunk workers share the pool with every task on this configuration;
                        // they queue for a seat and defer the run instead of failing it.
                        return dataSourceManager.getConnectionOrDefer(config);
                    }
                })
                .build();
        if (dataSourceManager != null) {
            // Every JDBC-target context must agree on the physical target spelling before
            // any service reads config.targetTableName() or builds a catalog lookup.
            com.qqmu.jync.service.sync.TargetTableCaseResolver.pinForContext(
                    context, dataSourceManager);
        }
        return context;
    }

    /**
     * A source-only context for read-only tools whose project has no JDBC target.
     *
     * <p>A Redis cache projection has no target database to resolve, and demanding one here
     * would fail every Redis project before its precheck ran. The target side stays null:
     * callers of this method only read source metadata, which does not consult it.
     */
    public SyncContext buildSourceOnly(Project project, SyncConfig config) {
        if (project.getSourceDbId() == null) {
            throw new IllegalStateException(
                    "Project '" + project.getName() + "' has no source database configured");
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElseThrow(() -> new IllegalStateException(
                        "Source database config " + project.getSourceDbId()
                                + " no longer exists"));

        DatabaseType.DialectFamily sourceFamily = source.resolvedFamily();
        MetadataReader sourceReader = readerFactory.forType(source.getType(), sourceFamily);
        Integer sourceMajorVersion = serverVersionResolver.majorVersion(source);

        return SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(source)
                .sourceType(source.getType())
                .sourceFamily(sourceFamily)
                .sourceSchema(resolveSchema(source, sourceReader))
                .sourceReader(sourceReader)
                .sourceDialect(dialectFactory.forType(source.getType(), sourceMajorVersion,
                        sourceFamily).withPreserveIdentifierCase(true))
                .batchSize(properties.getBatchSize())
                .build();
    }

    /**
     * A source-only context for a Redis target: the cache is not a JDBC endpoint, so there is
     * no target side to resolve and no connection provider to hand out. The caller (the Redis
     * baseline) reads the source and writes Redis through its own target service.
     *
     * <p>Deliberately does not apply the CDC baseline defaults: the structure/index switches
     * they turn on describe a database target and mean nothing for a cache.
     */
    public SyncContext buildForRedis(Project project, String lockOwner,
                                     BooleanSupplier lockRenewer, BooleanSupplier stopRequested) {
        SyncConfig config = parseConfig(project);
        if (config.getRedisProjection() == null && project.getId() != null) {
            // Switching a project's target to Redis copies its stored config verbatim, so the
            // row may have no projection contract until the settings page is saved. Start
            // persists the documented default; a rebuild or consumer that runs first must not
            // die on the internal "Redis projection settings are missing" message, and the
            // default here is exactly what the settings page would have stored.
            config.setRedisProjection(RedisProjectionConfig.defaultFor(project.getId()));
        }
        return buildSourceOnly(project, config).toBuilder()
                .lockOwner(lockOwner)
                .lockRenewer(lockRenewer)
                .stopRequested(stopRequested)
                .build();
    }

    /**
     * A source-only context for a Kafka target: like {@link #buildForRedis}, the target has no
     * JDBC endpoint to resolve. Topic and producer settings live on {@code KafkaTarget}, not in
     * the project's sync config.
     */
    public SyncContext buildForKafka(Project project, String lockOwner,
                                     BooleanSupplier lockRenewer, BooleanSupplier stopRequested) {
        return buildSourceOnly(project, parseConfig(project)).toBuilder()
                .lockOwner(lockOwner)
                .lockRenewer(lockRenewer)
                .stopRequested(stopRequested)
                .build();
    }

    /**
     * A target-only context for a Kafka source: the topic is the source, so there is no
     * DatabaseConfig or reader on that side. A JDBC target is resolved exactly as in
     * {@link #build}; a Redis target needs only the project/config pair, like
     * {@link #buildForRedis}.
     *
     * @throws IllegalStateException when the target is Kafka (unsupported loop) or the JDBC
     *                               target is missing/unreachable
     */
    public SyncContext buildForKafkaSource(Project project, String lockOwner,
                                           java.util.function.BooleanSupplier lockRenewer,
                                           java.util.function.BooleanSupplier stopRequested) {
        SyncConfig config = parseConfig(project);
        if (project.getTargetKindOrDefault() == com.qqmu.jync.model.SyncTargetKind.REDIS) {
            if (config.getRedisProjection() == null && project.getId() != null) {
                config.setRedisProjection(com.qqmu.jync.dto.RedisProjectionConfig
                        .defaultFor(project.getId()));
            }
            return SyncContext.builder()
                    .project(project)
                    .config(config)
                    .batchSize(properties.getBatchSize())
                    .lockOwner(lockOwner)
                    .lockRenewer(lockRenewer)
                    .stopRequested(stopRequested)
                    .build();
        }
        if (project.getTargetKindOrDefault() == com.qqmu.jync.model.SyncTargetKind.KAFKA) {
            throw new IllegalStateException("error.project.kafkaSource.targetLoop");
        }
        if (project.getTargetDbId() == null) {
            throw new IllegalStateException("Project '" + project.getName()
                    + "' has no JDBC target configured");
        }
        DatabaseConfig target = databaseConfigRepository.findById(project.getTargetDbId())
                .orElseThrow(() -> new IllegalStateException("Target database config "
                        + project.getTargetDbId() + " no longer exists"));
        DatabaseType.DialectFamily targetFamily = target.resolvedFamily();
        MetadataReader targetReader = readerFactory.forType(target.getType(), targetFamily);
        Integer targetMajorVersion = targetFamily == DatabaseType.DialectFamily.ORACLE
                ? resolveDialectVersion(target) : serverVersionResolver.majorVersion(target);
        SyncContext context = SyncContext.builder()
                .project(project)
                .config(config)
                .targetConfig(target)
                .targetType(target.getType())
                .targetFamily(targetFamily)
                .targetSchema(resolveSchema(target, targetReader))
                .targetReader(targetReader)
                .targetDialect(isolatedTargetDialect(applyTargetDialectOptions(
                        dialectFactory.forType(target.getType(), targetMajorVersion,
                                targetFamily), config)))
                .batchSize(properties.getBatchSize())
                .lockOwner(lockOwner)
                .lockRenewer(lockRenewer)
                .stopRequested(stopRequested)
                .connectionProvider(new ConnectionProvider() {
                    @Override
                    public Connection open(DatabaseConfig config) throws SQLException {
                        return dataSourceManager.getConnection(config);
                    }

                    @Override
                    public Connection openWaiting(DatabaseConfig config) throws SQLException {
                        return dataSourceManager.getConnectionOrDefer(config);
                    }
                })
                .build();
        if (dataSourceManager != null) {
            com.qqmu.jync.service.sync.TargetTableCaseResolver.pinForContext(
                    context, dataSourceManager);
        }
        return context;
    }

    /** Hard ceiling on a full-load batch: a statement must stay small whatever is configured. */
    private static final int MAX_FULL_LOAD_BATCH = 20_000;

    /**
     * Effective rows per full-load batch: the project's own setting, clamped to 1..20000, or
     * the global full-load default when it is absent/non-positive.
     */
    int resolveFullLoadBatchSize(SyncConfig config) {
        Integer requested = config.getBatchSize();
        if (requested == null || requested <= 0) {
            return clampFullLoadBatch(properties.getFullLoadBatchSize());
        }
        return clampFullLoadBatch(requested);
    }

    private int clampFullLoadBatch(int value) {
        if (value > MAX_FULL_LOAD_BATCH) {
            log.warn("Full-load batch size {} exceeds the {} ceiling; using {}", value,
                    MAX_FULL_LOAD_BATCH, MAX_FULL_LOAD_BATCH);
            return MAX_FULL_LOAD_BATCH;
        }
        return Math.max(1, value);
    }

    /** Effective cursor fetch size of the full load, clamped to a sane 1..20000. */
    int resolveFullLoadFetchSize() {
        return clampFullLoadBatch(properties.getFullLoadFetchSize());
    }

    /**
     * Effective full-load parallelism: the project's value when set, else the global one;
     * never above {@link FullLoadCapacity#MAX_PARALLELISM}, and never more workers than the
     * pool leaves free for the cycles that hold seats on it right now.
     */
    int resolveFullLoadParallelism(SyncConfig config, DatabaseConfig source,
                                   DatabaseConfig target) {
        int requested = config.getFullLoadParallelism() != null
                && config.getFullLoadParallelism() > 0
                ? config.getFullLoadParallelism() : properties.getFullLoadParallelism();
        int sourceSeats = poolActivity.activeOn(source == null ? null : source.getId());
        int targetSeats = poolActivity.activeOn(target == null ? null : target.getId());
        int effective = Math.max(1, Math.min(Math.max(requested, 1),
                FullLoadCapacity.effectiveCap(properties, source, target,
                        sourceSeats, targetSeats)));
        if (effective != requested) {
            log.info("Full-load parallelism {} capped to {} by the {} connection pool"
                            + " (seats held: source {}, target {})",
                    requested, effective, Math.max(2, properties.getMaxPoolSize()),
                    sourceSeats, targetSeats);
        }
        int sharedCap = properties.getMetadataSharedInstanceParallelismCap();
        if (effective > sharedCap
                && (MetadataStoreEndpoint.sharesInstance(metadataDatasourceUrl, source)
                        || MetadataStoreEndpoint.sharesInstance(metadataDatasourceUrl, target))) {
            log.info("Full-load parallelism {} capped to {} because a source/target connection"
                            + " shares the metadata database instance",
                    effective, sharedCap);
            effective = sharedCap;
        }
        return effective;
    }

    /**
     * Project-level knobs that reshape the target dialect rather than the connection: both
     * defaults are "off", and a dialect that has nothing to change returns itself.
     */
    SqlDialect applyTargetDialectOptions(SqlDialect dialect, SyncConfig config) {
        SqlDialect configured = dialect
                // sync.lob.oracle-empty-string-as-empty-clob reaches every bind path through
                // the dialect; only Oracle acts on it.
                .withEmptyStringAsLob(properties.getLob().isOracleEmptyStringAsEmptyClob());
        TargetIdentifierCase mode = config == null
                ? TargetIdentifierCase.AUTO : config.effectiveTargetIdentifierCase();
        boolean convertCase = mode == TargetIdentifierCase.UPPER
                || mode == TargetIdentifierCase.LOWER;
        if (mode == TargetIdentifierCase.KEEP || convertCase) {
            // Oracle/DM fold bare identifiers to upper case; KEEP and explicit conversion
            // must bypass that folding before quoting/transforming.
            configured = configured.withPreserveIdentifierCase(true);
        }
        if (convertCase) {
            configured = configured.withTargetIdentifierCase(mode);
        }
        return configured;
    }

    /** Uses the configured schema, or asks the database what the connection's default is. */
    private String resolveSchema(DatabaseConfig config, MetadataReader reader) {
        if (config.getSchemaName() != null && !config.getSchemaName().isBlank()) {
            return normalizeConfiguredSchema(config, config.getSchemaName().trim());
        }
        try (Connection conn = dataSourceManager.getConnectionOrDefer(config)) {
            String schema = reader.resolveDefaultSchema(conn);
            log.debug("Resolved default schema for '{}' to '{}'", config.getName(), schema);
            return schema;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot connect to '" + config.getName()
                    + "' to determine its schema: " + e.getMessage(), e);
        }
    }

    /**
     * Oracle- and DB2-family dictionaries key unquoted identifiers upper case. Uses the
     * resolved family, so a CUSTOM connection that declared either one folds exactly like the
     * preset. The target DDL quotes the schema verbatim, so an unfolded lower-case name would
     * address a schema that does not exist (the bulk plan path folds DB2 for the same reason).
     */
    String normalizeConfiguredSchema(DatabaseConfig config, String schema) {
        if (config != null
                && (config.resolvedFamily() == DatabaseType.DialectFamily.ORACLE
                        || config.resolvedFamily() == DatabaseType.DialectFamily.DB2)) {
            return schema.toUpperCase(java.util.Locale.ROOT);
        }
        return schema;
    }

    /**
     * Dialect version for the connected target, or null when it cannot be resolved — the
     * dialect then uses the sequence+trigger emulation, valid on every release.
     */
    private Integer resolveDialectVersion(DatabaseConfig config) {
        try (Connection conn = dataSourceManager.getConnection(config)) {
            return oracleVersionResolver.resolveDialectVersion(conn);
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not resolve the database dialect version for '{}'; using the"
                    + " portable pre-12 emulation: {}", config.getName(), e.getMessage());
            return null;
        }
    }

    /**
     * The capture strategy the next start will actually use. A Kafka target has no polling
     * path, so a stored or submitted polling strategy is coerced to the source's log engine
     * by {@code ProjectService.start}; precheck must apply the same rule instead of warning
     * from the stale stored value.
     */
    public CaptureStrategy effectiveCaptureStrategy(Project project, SyncConfig config) {
        CaptureStrategy effective = config == null ? CaptureStrategy.POLLING
                : config.getCaptureStrategyOrDefault();
        if (project == null || effective.isLogCdc()
                || project.getTargetKindOrDefault() != com.qqmu.jync.model.SyncTargetKind.KAFKA
                || project.getSourceDbId() == null) {
            return effective;
        }
        DatabaseConfig source = databaseConfigRepository
                .findById(project.getSourceDbId()).orElse(null);
        if (source == null) {
            return effective;
        }
        return CaptureStrategyParser.supportedFor(source.getType(), source.resolvedFamily())
                .stream().filter(CaptureStrategy::isLogCdc)
                .findFirst().orElse(effective);
    }

    /** Deserializes the project's stored settings, falling back to defaults when absent. */
    public SyncConfig parseConfig(Project project) {
        return parseConfig(project, objectMapper);
    }

    /** Parses raw config JSON, for callers that fetched only the config column. */
    public SyncConfig parseConfigJson(String json) {
        if (json == null || json.isBlank()) {
            return new SyncConfig();
        }
        try {
            return objectMapper.readValue(json, SyncConfig.class);
        } catch (Exception e) {
            log.error("Could not parse a sync config; using defaults: {}", e.getMessage());
            return new SyncConfig();
        }
    }

    /** Shared with the preview page: a corrupt config means defaults, never a dead page. */
    public static SyncConfig parseConfig(Project project, ObjectMapper objectMapper) {
        String json = project.getSyncConfig();
        if (json == null || json.isBlank()) {
            return new SyncConfig();
        }
        try {
            return objectMapper.readValue(json, SyncConfig.class);
        } catch (Exception e) {
            // A corrupt config would otherwise make the project permanently unstartable.
            log.error("Could not parse sync config for project '{}'; using defaults: {}",
                    project.getName(), e.getMessage());
            return new SyncConfig();
        }
    }

    /**
     * The log-CDC baseline is the only full load a CDC project ever gets, and the form hides
     * the structure/data switches in that mode. Hidden is not inert: a project saved as
     * structure-only and then switched to CDC would load no rows during the baseline, and the
     * change stream only covers changes after the baseline position. Treat those two as on for
     * CDC execution, without writing back to the stored config — switching back to polling
     * restores the user's original choices.
     *
     * <p>Indexes are deliberately not forced: they do not affect baseline correctness, only
     * the load's write cost and the target's space, and the switch stays visible in CDC mode.
     * An operator who pre-created the tables by hand (with their own indexes) or who does not
     * want secondary-index maintenance during the load must get what they asked for. The
     * dangerous switches ({@code allowDrop}, {@code syncDeletes}) are likewise left as saved.
     */
    static void applyCdcBaselineDefaults(SyncConfig config) {
        if (config == null || !config.getCaptureStrategyOrDefault().isLogCdc()) {
            return;
        }
        config.setSyncStructure(true);
        config.setSyncData(true);
    }

    public String serializeConfig(SyncConfig config) {
        try {
            return objectMapper.writeValueAsString(config);
        } catch (Exception e) {
            throw new IllegalStateException("Could not serialize sync config", e);
        }
    }

    /**
     * Contexts pin adopted exact target spellings on their dialect, so the context gets its
     * own copy instead of mutating a Spring-managed shared dialect instance.
     */
    private static SqlDialect isolatedTargetDialect(SqlDialect dialect) {
        if (dialect == null) {
            return null;
        }
        SqlDialect copy = dialect.isolatedCopy();
        return copy == null ? dialect : copy;
    }
}
