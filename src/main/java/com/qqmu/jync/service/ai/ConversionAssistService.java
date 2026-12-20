package com.qqmu.jync.service.ai;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.AiProvider;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.DdlHeader;
import com.qqmu.jync.service.converter.RoutineTypeMapper;
import com.qqmu.jync.service.converter.SqlBodyConverter;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * Drives the review workflow for objects whose conversion cannot be trusted to run unattended.
 *
 * <p>Views and routines are the only objects the mechanical converter can get wrong in a way
 * that still executes. Tables cannot: a type mapping either produces valid DDL or it does not.
 * So this service exists for exactly the two object kinds that have a {@code ddlOverrides} entry,
 * and its job is to put the source, the mechanical attempt and an optional AI draft in front of a
 * person before anything is written down.
 *
 * <p>The mechanical column is produced by the same calls {@code StructureSyncService} makes, not
 * by a simplified re-implementation. If the two ever diverge the page becomes a liar — showing a
 * reviewer SQL that sync would not actually run is worse than showing nothing.
 *
 * <p>Nothing here writes to the target. It reads the target connection only to resolve its
 * default schema when none is configured, and {@link CandidateValidator} is reached only through
 * an explicit user action.
 */
@Service
@Slf4j
public class ConversionAssistService {

    /** Override key prefix for routines. Functions fold into PROCEDURE, as the sync path does. */
    public static final String KIND_PROCEDURE = "PROCEDURE";
    public static final String KIND_VIEW = "VIEW";
    public static final String KIND_FUNCTION = "FUNCTION";

    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final ProjectService projectService;
    private final DataSourceManager dataSourceManager;
    private final MetadataReaderFactory readerFactory;
    private final SqlDialectFactory dialectFactory;
    private final SqlBodyConverter bodyConverter;
    private final RoutineTypeMapper routineTypeMapper;
    private final AiSqlAssistant assistant;
    private final CandidateValidator validator;
    private final AiProviderService providerService;

    public ConversionAssistService(ProjectRepository projectRepository,
                                   DatabaseConfigRepository databaseConfigRepository,
                                   ProjectService projectService,
                                   DataSourceManager dataSourceManager,
                                   MetadataReaderFactory readerFactory,
                                   SqlDialectFactory dialectFactory,
                                   SqlBodyConverter bodyConverter,
                                   AiSqlAssistant assistant,
                                   CandidateValidator validator,
                                   AiProviderService providerService,
                                   RoutineTypeMapper routineTypeMapper) {
        this.projectRepository = projectRepository;
        this.databaseConfigRepository = databaseConfigRepository;
        this.projectService = projectService;
        this.dataSourceManager = dataSourceManager;
        this.readerFactory = readerFactory;
        this.dialectFactory = dialectFactory;
        this.bodyConverter = bodyConverter;
        this.routineTypeMapper = routineTypeMapper;
        this.assistant = assistant;
        this.validator = validator;
        this.providerService = providerService;
    }

    /**
     * Lists the project's selected views and routines with their override state.
     *
     * <p>Reads names only. Loading every body to build a list page would mean one metadata query
     * per object against a production source, for information the list does not show.
     */
    public Overview overview(Long projectId) {
        Project project = require(projectId);
        SyncConfig config = projectService.loadConfig(project);
        DatabaseConfig source = requireSource(project);

        // The declared family, not the bare type: a CUSTOM connection carries GENERIC and
        // would otherwise be listed through the JDBC-only generic reader.
        MetadataReader reader =
                readerFactory.forType(source.getType(), source.resolvedFamily());
        Overview overview = new Overview();
        overview.sourceProduct = source.getType();
        overview.targetProduct = requireTarget(project).getType();
        overview.assistAvailable = providerService.isAssistAvailable();

        try (Connection conn = dataSourceManager.getConnection(source)) {
            String schema = schemaOf(source, reader, conn);
            overview.schema = schema;

            for (String name : reader.listProcedureNames(conn, schema)) {
                if (config.includesProcedure(name)) {
                    overview.routines.add(summarize(KIND_PROCEDURE, name, config));
                }
            }
            for (String name : reader.listViewNames(conn, schema)) {
                if (config.includesView(name)) {
                    overview.views.add(summarize(KIND_VIEW, name, config));
                }
            }
        } catch (SQLException e) {
            // Raw connection detail stays in the log; the UI resolves the message key.
            log.debug("Cannot read source objects for project {}: {}", projectId, e.toString());
            throw new IllegalStateException("error.source.objects.read.failed", e);
        }

        // An override for an object no longer in the source, or no longer selected, is dead
        // weight the user cannot otherwise see or remove. Surface it rather than hiding it.
        Set<String> live = new LinkedHashSet<>();
        overview.routines.forEach(s -> live.add(s.overrideKey));
        overview.views.forEach(s -> live.add(s.overrideKey));
        config.getDdlOverrides().forEach((key, value) -> {
            if (!live.contains(key) && value != null && !value.isBlank()) {
                overview.orphanedOverrides.add(key);
            }
        });
        return overview;
    }

    /** Mirrors SyncContextFactory so mechanical DDL uses the project's target case policy. */
    private static SqlDialect applyTargetDialectOptions(SqlDialect dialect, SyncConfig config) {
        if (dialect == null || config == null) {
            return dialect;
        }
        com.qqmu.jync.model.TargetIdentifierCase mode = config.effectiveTargetIdentifierCase();
        boolean convert = mode == com.qqmu.jync.model.TargetIdentifierCase.UPPER
                || mode == com.qqmu.jync.model.TargetIdentifierCase.LOWER;
        if (mode == com.qqmu.jync.model.TargetIdentifierCase.KEEP || convert) {
            SqlDialect configured = dialect.withPreserveIdentifierCase(true);
            if (configured != null) {
                dialect = configured;
            }
        }
        if (convert) {
            SqlDialect configured = dialect.withTargetIdentifierCase(mode);
            if (configured != null) {
                dialect = configured;
            }
        }
        return dialect;
    }

    private Summary summarize(String kind, String name, SyncConfig config) {
        Summary summary = new Summary();
        summary.kind = kind;
        summary.name = name;
        summary.overrideKey = kind + ":" + name;
        String override = config.ddlOverride(kind, name);
        summary.hasOverride = override != null && !override.isBlank();
        summary.overrideChars = summary.hasOverride ? override.length() : 0;
        return summary;
    }

    /**
     * Loads one object: its source body, the mechanical conversion, and any saved override.
     *
     * @param kind {@link #KIND_PROCEDURE} or {@link #KIND_VIEW}
     */
    public Detail load(Long projectId, String kind, String name) {
        Project project = require(projectId);
        SyncConfig config = projectService.loadConfig(project);
        DatabaseConfig source = requireSource(project);
        DatabaseConfig target = requireTarget(project);

        MetadataReader reader =
                readerFactory.forType(source.getType(), source.resolvedFamily());
        SqlDialect targetDialect = applyTargetDialectOptions(
                dialectFactory.forType(target.getType(), null, target.resolvedFamily()), config);

        Detail detail = new Detail();
        detail.kind = normalizeKind(kind);
        detail.name = name;
        detail.overrideKey = detail.kind + ":" + name;
        detail.sourceProduct = source.getType();
        detail.targetProduct = target.getType();
        detail.effectiveSourceProduct = source.effectiveType();
        detail.effectiveTargetProduct = target.effectiveType();
        detail.assistAvailable = providerService.isAssistAvailable();
        // Families, not bare types: a CUSTOM connection's declared family is what decides
        // whether the mechanical pass was a passthrough.
        detail.sameFamily = source.getType() != null && target.getType() != null
                && source.resolvedFamily() == target.resolvedFamily();

        String override = config.ddlOverride(detail.kind, name);
        detail.override = override == null ? "" : override;

        try (Connection conn = dataSourceManager.getConnection(source)) {
            String sourceSchema = schemaOf(source, reader, conn);
            String targetSchema = resolveTargetSchema(target);

            if (KIND_VIEW.equals(detail.kind)) {
                ViewMeta view = reader.readView(conn, sourceSchema, name);
                detail.routineType = KIND_VIEW;
                detail.sourceSql = nullToEmpty(view.getDefinition());
                detail.mechanicalSql = mechanicalView(view, targetSchema,
                        detail.effectiveSourceProduct, detail.effectiveTargetProduct,
                        targetDialect);
            } else {
                ProcedureMeta proc = reader.readProcedure(conn, sourceSchema, name);
                detail.routineType = proc.getRoutineType();
                detail.sourceSql = nullToEmpty(proc.getDefinition());
                detail.mechanicalSql = mechanicalProcedure(proc, targetSchema,
                        detail.effectiveSourceProduct, detail.effectiveTargetProduct,
                        targetDialect);
            }
        } catch (SQLException e) {
            // The flash handler renders the key; keep the driver's raw detail server-side.
            log.debug("Cannot read source definition of '{}' for project {}",
                    name, projectId, e);
            throw new IllegalStateException("error.source.object.read.failed", e);
        }
        return detail;
    }

    /**
     * The statement structure sync would run for a view, absent an override.
     *
     * <p>Mirrors {@code StructureSyncService.applyView}. Only the final statement is returned:
     * the dialect may prepend a DROP, but an override replaces the whole sequence with one
     * statement, so the CREATE is what the reviewer is actually editing.
     */
    private String mechanicalView(ViewMeta view, String targetSchema, DatabaseType sourceType,
                                  DatabaseType targetType, SqlDialect dialect) {
        ViewMeta translated = new ViewMeta();
        translated.setName(view.getName());
        translated.setSchema(targetSchema);
        translated.setMaterialized(view.isMaterialized());
        String body = bodyConverter.extractViewBody(view.getDefinition());
        translated.setDefinition(bodyConverter.convert(body, sourceType, targetType).sql());
        return lastStatement(dialect.getCreateViewSql(translated, targetSchema, sourceType));
    }

    /**
     * As {@link #mechanicalView}, mirroring {@code StructureSyncService.applyProcedure},
     * including its parameter/return type mapping — otherwise the preview shows a header the
     * sync path would never run.
     */
    private String mechanicalProcedure(ProcedureMeta proc, String targetSchema,
                                       DatabaseType sourceType, DatabaseType targetType,
                                       SqlDialect dialect) {
        ProcedureMeta translated = new ProcedureMeta();
        translated.setName(proc.getName());
        translated.setSchema(targetSchema);
        translated.setRoutineType(proc.getRoutineType());

        List<ProcedureMeta.ParamMeta> mappedParams = new java.util.ArrayList<>();
        for (ProcedureMeta.ParamMeta param : proc.getParameters()) {
            RoutineTypeMapper.Mapping mapped = routineTypeMapper.map(param.getTypeName(),
                    param.getSize(), sourceType, dialect);
            ProcedureMeta.ParamMeta copy = new ProcedureMeta.ParamMeta();
            copy.setName(param.getName());
            copy.setMode(param.getMode());
            copy.setTypeName(mapped.typeName());
            copy.setSize(param.getSize());
            copy.setOrdinalPosition(param.getOrdinalPosition());
            mappedParams.add(copy);
        }
        translated.setParameters(mappedParams);

        if (translated.isFunction()) {
            // Read-only preview: render the mapped type (or the portable fallback the mapper
            // chose); unlike the apply path, nothing is blocked here.
            translated.setReturnType(routineTypeMapper.map(proc.getReturnType(), null,
                    sourceType, dialect).typeName());
        }

        // Mirror StructureSyncService's routine-specific path: procedural cross-family bodies
        // carry the same blocking marker they will hit when synchronization is attempted.
        translated.setDefinition(bodyConverter.convertProcedure(proc.getDefinition(), sourceType,
                targetType).sql());
        return lastStatement(dialect.getCreateProcedureSql(translated, targetSchema, sourceType));
    }

    private String lastStatement(List<String> statements) {
        if (statements == null || statements.isEmpty()) {
            return "";
        }
        return nullToEmpty(statements.get(statements.size() - 1));
    }

    /**
     * Asks the model for a candidate. Reads from the source only; writes nothing anywhere.
     *
     * @throws IllegalStateException when no provider is enabled
     */
    public AiSqlAssistant.Candidate draft(Long projectId, String kind, String name) {
        return draftInternal(projectId, kind, name, null);
    }

    /**
     * As {@link #draft}, but each text delta reaches {@code sink} as the model emits it.
     */
    public AiSqlAssistant.Candidate draftStream(Long projectId, String kind, String name,
                                                java.util.function.Consumer<String> sink) {
        return draftInternal(projectId, kind, name, sink);
    }

    private AiSqlAssistant.Candidate draftInternal(Long projectId, String kind, String name,
                                                   java.util.function.Consumer<String> sink) {
        Detail detail = load(projectId, kind, name);

        String key = draftCacheKey(projectId, detail, name);
        DraftCacheEntry hit = key == null ? null : draftCache.get(key);
        if (hit != null) {
            if (hit.expiresAt > System.currentTimeMillis()
                    && hit.sourceSql.equals(detail.sourceSql)
                    && hit.mechanicalSql.equals(detail.mechanicalSql)) {
                return AiSqlAssistant.Candidate.cached(hit.candidate);
            }
            draftCache.remove(key);
        }

        AiSqlAssistant.Candidate candidate = sink == null
                ? assistant.draft(detail.routineType, name, detail.sourceSql, detail.mechanicalSql,
                        detail.effectiveSourceProduct, detail.effectiveTargetProduct)
                : assistant.draftStream(detail.routineType, name, detail.sourceSql,
                        detail.mechanicalSql, detail.effectiveSourceProduct,
                        detail.effectiveTargetProduct, sink);
        if (key != null && candidate.isSuccess()) {
            putDraftCache(key, detail, candidate);
        }
        return candidate;
    }

    /* 草稿短缓存：同一对象同样正文在 TTL 内重复点击秒回，不重复付费等待。
       键含提供商与两份正文的哈希，命中时再逐字比对正文，哈希 Collision 不会拿错草稿。 */
    private static final long DRAFT_CACHE_TTL_MS = 10 * 60 * 1000L;
    private static final int DRAFT_CACHE_MAX = 64;
    private final Map<String, DraftCacheEntry> draftCache = new ConcurrentHashMap<>();

    private static final class DraftCacheEntry {
        final AiSqlAssistant.Candidate candidate;
        final String sourceSql;
        final String mechanicalSql;
        final long expiresAt;

        DraftCacheEntry(AiSqlAssistant.Candidate candidate, String sourceSql,
                        String mechanicalSql, long expiresAt) {
            this.candidate = candidate;
            this.sourceSql = sourceSql;
            this.mechanicalSql = mechanicalSql;
            this.expiresAt = expiresAt;
        }
    }

    /** Null when no provider is enabled — the assistant reports that case as it always has. */
    private String draftCacheKey(Long projectId, Detail detail, String name) {
        AiProvider provider = providerService.activeProvider().orElse(null);
        if (provider == null || provider.getId() == null) {
            return null;
        }
        // The whole endpoint, not just the row id: editing an existing provider keeps its id,
        // and AiProviderService clears the probe badge for a model/base-url/protocol change.
        // Keying on the id alone would keep serving the old endpoint's draft for the rest of
        // the TTL after such an edit.
        return projectId + "|" + detail.kind + "|" + name + "|" + provider.getId() + "|"
                + provider.getProtocol() + "|" + provider.getModel() + "|" + provider.getBaseUrl()
                + "|" + detail.sourceSql.hashCode() + "|" + detail.mechanicalSql.hashCode();
    }

    private void putDraftCache(String key, Detail detail, AiSqlAssistant.Candidate candidate) {
        if (draftCache.size() >= DRAFT_CACHE_MAX) {
            long now = System.currentTimeMillis();
            draftCache.entrySet().removeIf(e -> e.getValue().expiresAt <= now);
            if (draftCache.size() >= DRAFT_CACHE_MAX) {
                draftCache.clear();
            }
        }
        draftCache.put(key, new DraftCacheEntry(candidate, detail.sourceSql, detail.mechanicalSql,
                System.currentTimeMillis() + DRAFT_CACHE_TTL_MS));
    }

    /**
     * Syntax-checks a candidate against the real target.
     *
     * <p>Takes the SQL as an argument rather than re-deriving it, because the point is to check
     * what the user has in the editor — including their own hand edits, which are the whole
     * reason this workflow exists.
     */
    public CandidateValidator.ValidationResult validate(Long projectId, String name,
                                                       String candidateSql) {
        Project project = require(projectId);
        return validator.validate(requireTarget(project), candidateSql, name);
    }

    /** Saves a reviewed candidate as the DDL override the sync path will use. */
    @Transactional
    public void saveOverride(Long projectId, String kind, String name, String sql,
                             AccessGuard actor) {
        projectService.requireEditable(projectId, actor);
        if (sql == null || sql.isBlank()) {
            throw new IllegalArgumentException("error.override.empty");
        }
        // Validate the key parts before touching config. Without this a blank/garbage name was
        // stored under "PROCEDURE:null", and any unrecognized kind was silently turned into a
        // PROCEDURE override by normalizeKind.
        String objectName = name == null ? null : name.trim();
        if (objectName == null || objectName.isEmpty()) {
            throw new IllegalArgumentException("error.override.name.required");
        }
        String normalizedKind = resolveKind(kind);

        String statement = sql.strip();
        String headerType = DdlHeader.objectType(statement);
        boolean headerMatches = KIND_VIEW.equals(normalizedKind)
                ? KIND_VIEW.equals(headerType)
                // A FUNCTION body is filed under the PROCEDURE key, so accept either.
                : KIND_PROCEDURE.equals(headerType) || KIND_FUNCTION.equals(headerType);
        if (headerType == null || !headerMatches) {
            throw new IllegalArgumentException("error.override.header.mismatch");
        }
        // The key is what apply looks up; the header is what actually runs. When they disagree,
        // applying X's override drops and recreates whatever the header names, X is never created,
        // and the sync still reports the change as done.
        Project project = require(projectId);
        SyncConfig config = projectService.loadConfig(project);
        String headerName = DdlHeader.name(statement);
        if (headerName != null) {
            DatabaseConfig target = requireTarget(project);
            SqlDialect dialect = applyTargetDialectOptions(
                    dialectFactory.forType(target.getType(), null, target.resolvedFamily()),
                    config);
            String expected = dialect == null ? objectName
                    : dialect.resolveTargetIdentifier(objectName);
            boolean caseSensitive = dialect != null
                    && (dialect.preservesIdentifierCase()
                            || dialect.quotedIdentifiersCaseSensitive());
            boolean matches = headerName.equals(expected)
                    || (!caseSensitive && headerName.equalsIgnoreCase(expected));
            if (!matches) {
                throw new IllegalArgumentException("error.override.name.mismatch: found '"
                        + headerName + "', expected '" + expected + "'");
            }
        }
        // The statement runs verbatim on the target connection, and schemas are server-level:
        // a header naming another schema writes the object there — possibly the source schema
        // itself when both connections share a server. Refuse it here rather than let the run
        // fail with the driver's "already exists" while the object sits somewhere unexpected.
        String headerSchema = DdlHeader.schema(statement);
        String targetSchema = headerSchema == null ? null : targetSchemaOrNull(project);
        if (targetSchema != null && !targetSchema.equalsIgnoreCase(headerSchema)) {
            throw new IllegalArgumentException("error.override.schema.mismatch: found '"
                    + headerSchema + "', target '" + targetSchema + "'");
        }

        String key = normalizedKind + ":" + objectName;
        config.getDdlOverrides().put(key, statement);
        projectService.saveConfig(projectId, config, actor);
        log.info("Saved a DDL override for {} on project '{}' ({} chars)",
                key, project.getName(), statement.length());
    }

    /**
     * The target schema to check an override against, or null when it cannot be resolved.
     *
     * <p>Resolution may open a connection; a save must not fail because that read failed. The
     * apply path performs the same check before executing, so skipping it here is not a hole.
     */
    private String targetSchemaOrNull(Project project) {
        try {
            return resolveTargetSchema(requireTarget(project));
        } catch (RuntimeException e) {
            log.debug("Cannot resolve the target schema to check an override: {}", e.getMessage());
            return null;
        }
    }

    /** Removes an override, restoring automatic conversion for that object. */
    @Transactional
    public void deleteOverride(Long projectId, String overrideKey, AccessGuard actor) {
        projectService.requireEditable(projectId, actor);
        Project project = require(projectId);
        SyncConfig config = projectService.loadConfig(project);
        if (config.getDdlOverrides().remove(overrideKey) != null) {
            projectService.saveConfig(projectId, config, actor);
            log.info("Removed the DDL override for {} on project '{}'",
                    overrideKey, project.getName());
        }
    }

    /**
     * Validates the supplied kind and folds FUNCTION into PROCEDURE, matching the key the sync
     * path looks up. Unlike {@link #normalizeKind} an unrecognized kind is rejected rather than
     * silently becoming a PROCEDURE override.
     */
    private String resolveKind(String kind) {
        if (KIND_VIEW.equalsIgnoreCase(kind)) {
            return KIND_VIEW;
        }
        if (KIND_PROCEDURE.equalsIgnoreCase(kind) || KIND_FUNCTION.equalsIgnoreCase(kind)) {
            return KIND_PROCEDURE;
        }
        throw new IllegalArgumentException("error.override.kind.invalid");
    }

    /** Folds FUNCTION into PROCEDURE, matching the key the sync path looks up. */
    private String normalizeKind(String kind) {
        return KIND_VIEW.equalsIgnoreCase(kind) ? KIND_VIEW : KIND_PROCEDURE;
    }

    private String schemaOf(DatabaseConfig config, MetadataReader reader, Connection conn)
            throws SQLException {
        return config.getSchemaName() != null && !config.getSchemaName().isBlank()
                ? config.getSchemaName() : reader.resolveDefaultSchema(conn);
    }

    /**
     * The schema structure sync will write to: the configured one, or the target connection's
     * default. Never the source's — "APP" on an Oracle source is not a MySQL database name, and
     * a mechanical statement (or an override saved from it) that names it targets nothing.
     */
    private String resolveTargetSchema(DatabaseConfig target) {
        if (target.getSchemaName() != null && !target.getSchemaName().isBlank()) {
            return target.getSchemaName();
        }
        MetadataReader targetReader =
                readerFactory.forType(target.getType(), target.resolvedFamily());
        try (Connection conn = dataSourceManager.getConnection(target)) {
            return targetReader.resolveDefaultSchema(conn);
        } catch (SQLException e) {
            log.debug("Cannot resolve the default schema of target connection '{}'",
                    target.getName(), e);
            throw new IllegalStateException("error.target.schema.read.failed", e);
        }
    }

    private Project require(Long projectId) {
        return projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
    }

    private DatabaseConfig requireSource(Project project) {
        if (project.getSourceDbId() == null) {
            throw new IllegalStateException("error.project.source.required");
        }
        return databaseConfigRepository.findById(project.getSourceDbId())
                .orElseThrow(() -> new IllegalStateException("error.connection.missing"));
    }

    private DatabaseConfig requireTarget(Project project) {
        if (project.getTargetDbId() == null) {
            throw new IllegalStateException("error.project.endpoints.required");
        }
        return databaseConfigRepository.findById(project.getTargetDbId())
                .orElseThrow(() -> new IllegalStateException("error.connection.missing"));
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    /** One row on the list page. */
    @Getter
    public static class Summary {
        private String kind;
        private String name;
        private String overrideKey;
        private boolean hasOverride;
        private int overrideChars;
    }

    /** The list page's model. */
    @Getter
    public static class Overview {
        private String schema;
        private DatabaseType sourceProduct;
        private DatabaseType targetProduct;
        private boolean assistAvailable;
        private final List<Summary> routines = new ArrayList<>();
        private final List<Summary> views = new ArrayList<>();
        /** Overrides whose object is gone or deselected; shown so they can be cleaned up. */
        private final List<String> orphanedOverrides = new ArrayList<>();
    }

    /** The review page's model. */
    @Getter
    public static class Detail {
        private String kind;
        private String name;
        private String overrideKey;
        /** PROCEDURE, FUNCTION or VIEW -- the real kind, not the folded override key. */
        private String routineType;
        private String sourceSql;
        private String mechanicalSql;
        private String override;
        /** Declared types, for display: a CUSTOM connection must render as "自定义". */
        private DatabaseType sourceProduct;
        private DatabaseType targetProduct;
        /** The product that actually drives the conversion (a CUSTOM connection's family). */
        private DatabaseType effectiveSourceProduct;
        private DatabaseType effectiveTargetProduct;
        private boolean assistAvailable;
        /** Same dialect family: the mechanical pass is a passthrough and needs no review. */
        private boolean sameFamily;

        /** What the editor should open with: the override if saved, else the mechanical attempt. */
        public String editorSeed() {
            return override != null && !override.isBlank() ? override : mechanicalSql;
        }
    }
}
