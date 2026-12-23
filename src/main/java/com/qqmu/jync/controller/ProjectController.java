package com.qqmu.jync.controller;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.service.bulk.BulkImportResult;
import com.qqmu.jync.service.bulk.BulkProjectCsvService;
import com.qqmu.jync.service.ai.support.SupportDraftStore;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.Ownership;
import com.qqmu.jync.config.I18nConfig;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.ColumnRule;
import com.qqmu.jync.dto.ColumnRuleType;
import com.qqmu.jync.dto.Pager;
import com.qqmu.jync.dto.RedisProjectionConfig;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncConfigForm;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.service.CaptureStrategyParser;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.IncrementalPathStats;
import com.qqmu.jync.service.cdc.CdcBudgetEscalation;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.cdc.CdcProbeResult;
import com.qqmu.jync.service.cdc.CdcReconnectBackoff;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.PgLogicalCdcConsumer;
import com.qqmu.jync.service.projection.redis.RedisFieldNamingStrategy;
import com.qqmu.jync.service.projection.redis.RedisProjectionPolicy;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.projection.redis.RedisValueFormat;
import com.qqmu.jync.service.task.FullLoadCapacity;
import com.qqmu.jync.util.MetadataStoreEndpoint;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/** Server-rendered project management and configuration. */
@Controller
@RequestMapping("/projects")
@Slf4j
public class ProjectController {

    /** Optional so the controller's view tests keep their constructor (absent = FULL). */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.ConnectionDetailsPolicy connectionDetails;

    private boolean maskEndpoints() {
        return connectionDetails != null
                && connectionDetails.maskedFor(AccessGuard.current().role());
    }

    /** Project names cap at 128 in the service; a clone's suffix must not push past it. */
    private static final int PROJECT_NAME_MAX_LENGTH = 128;

    /** Parses the modal's hidden JSON field mapping payload (no special mapper settings). */
    private static final ObjectMapper FIELD_MAPPING_JSON = JsonMapper
            .builderWithJackson2Defaults().build();

    private final ProjectService projectService;
    private final DatabaseConfigService databaseConfigService;

    /** Optional so slice tests without the fan-out beans still load the controller. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutPositionStore fanoutPositionStore;
    /** Optional for the same reason: the status fragment also shows live worker state. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutRuntimeRegistry fanoutRuntimes;
    private final CdcOperationsService cdcOperationsService;
    private final CdcConsumerManager cdcConsumerManager;
    private final CdcPositionStore cdcPositionStore;
    /** Optional so controller tests keep the old constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private CdcBudgetEscalation cdcBudgetEscalation;
    private final RedisTargetService redisTargetService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargetService;
    private final I18nConfig.MessageSourceAccessorHolder messages;
    private final SyncProperties properties;

    /** Field-injected so MVC slice tests keep the controller constructor. */
    @org.springframework.beans.factory.annotation.Value(
            "${spring.datasource.hikari.jdbc-url:${spring.datasource.url:}}")
    private String metadataDatasourceUrl = "";

    /** Absent in MVC slices that do not import the support assistant. */
    private final ObjectProvider<SupportDraftStore> draftStore;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaSourceManager kafkaSourceManager;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.RocketMqSourceManager rocketMqSourceManager;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private BulkProjectCsvService projectCsvImport;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaSourcePrecheckService kafkaSourcePrecheck;

    public ProjectController(ProjectService projectService,
                            DatabaseConfigService databaseConfigService,
                            CdcOperationsService cdcOperationsService,
                            CdcConsumerManager cdcConsumerManager,
                            CdcPositionStore cdcPositionStore,
                            RedisTargetService redisTargetService,
                            I18nConfig.MessageSourceAccessorHolder messages,
                            SyncProperties properties,
                            ObjectProvider<SupportDraftStore> draftStore) {
        this.projectService = projectService;
        this.databaseConfigService = databaseConfigService;
        this.cdcOperationsService = cdcOperationsService;
        this.cdcConsumerManager = cdcConsumerManager;
        this.cdcPositionStore = cdcPositionStore;
        this.redisTargetService = redisTargetService;
        this.messages = messages;
        this.properties = properties;
        this.draftStore = draftStore;
    }

    @GetMapping
    public String list(@RequestParam(defaultValue = "1") Integer page,
                       @RequestParam(required = false) String q,
                       @RequestParam(required = false) Integer size,
                       @RequestParam(required = false) Integer spanL,
                       @RequestParam(required = false) Integer spanR,
                       Model model) {
        String query = q == null ? "" : q.trim();
        model.addAttribute("q", query);
        // The unfiltered page keeps the two-argument calls: every list-level test and tool
        // stubs exactly those, and a blank search must behave exactly like no search.
        Pager pager = Pager.of(page, size, query.isEmpty()
                ? projectService.count() : projectService.count(query), spanL, spanR);
        List<Project> projects = query.isEmpty()
                ? projectService.findPage(pager.firstIndex(), pager.getSize())
                : projectService.findPage(pager.firstIndex(), pager.getSize(), query);

        // One IN query for the whole page; a project has no task row until its first save
        // completes, so its key is simply absent and the template renders that as empty.
        Map<Long, SyncTask> taskLookup = projectService.findTasks(
                projects.stream().map(Project::getId).toList());

        // Rows whose saved configuration can produce no write at all: the template disables
        // their start icon and shows the reason; the service refuses the action anyway.
        Map<Long, String> noSyncWorkMessages = new HashMap<>();
        for (Project project : projects) {
            String reason = startBlockedMessage(project, projectService.loadConfig(project));
            if (reason != null) {
                noSyncWorkMessages.put(project.getId(), reason);
            }
        }

        List<Long> pgSlotPurgeIds = cdcOperationsService.findPgSlotPurgeProjectIds();
        model.addAttribute("pgSlotPurgeErrorCount",
                pgSlotPurgeIds == null ? 0 : pgSlotPurgeIds.size());
        model.addAttribute("projects", projects);
        model.addAttribute("taskLookup", taskLookup);
        model.addAttribute("noSyncWorkMessages", noSyncWorkMessages);
        model.addAttribute("pager", pager);
        return "projects";
    }

    /**
     * New-project form, optionally prefilled from an existing project ({@code ?from=}).
     *
     * <p>A clone keeps the source and copies the sync settings on save, but the target is
     * left blank on purpose: writing the same tables to the same database is exactly what a
     * second project must not do, and the create form already requires a target.
     */
    /**
     * The Excel template carries in-cell pick-lists on every closed-vocabulary column;
     * {@code ?format=csv} keeps the legacy plain-text template for scripts.
     */
    @GetMapping("/import/template")
    public ResponseEntity<byte[]> importTemplate(
            @RequestParam(required = false) String format) {
        java.util.Locale locale = LocaleContextHolder.getLocale();
        if ("csv".equalsIgnoreCase(format)) {
            byte[] csv = ("\uFEFF"
                    + BulkProjectCsvService.header(locale) + "\n"
                    + "# " + BulkProjectCsvService.EXAMPLE_ROW + "\n")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            return ResponseEntity.ok()
                    .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                            .filename("jync-sync-projects.csv",
                                    java.nio.charset.StandardCharsets.UTF_8)
                            .build().toString())
                    .contentType(MediaType.parseMediaType("text/csv;charset=UTF-8"))
                    .body(csv);
        }
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                        .filename("jync-sync-projects.xlsx",
                                java.nio.charset.StandardCharsets.UTF_8)
                        .build().toString())
                .contentType(MediaType.parseMediaType("application/vnd.openxmlformats-"
                        + "officedocument.spreadsheetml.sheet"))
                .body(BulkProjectCsvService.templateXlsx(locale));
    }

    /**
     * One re-importable row describing this project \u2014 a filled template the user can edit
     * (or copy the row style across their other two thousand tables) and import back.
     */
    /**
     * Read-only and secret-free (connection names, table list, cron \u2014 everything the detail
     * page already shows), so it stays open to exactly whoever can open that page, VIEWER
     * included; ownership-gated actions remain gated where they mutate or probe.
     */
    @GetMapping("/{id}/export-csv")
    public ResponseEntity<byte[]> exportCsv(@PathVariable Long id) {
        com.qqmu.jync.model.Project project = projectService.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        byte[] body = ("\uFEFF"
                + projectCsvImport.exportCsv(project, LocaleContextHolder.getLocale()))
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        // Deny-list, not allow-list: CJK punctuation (\u00B7\u3010\u300D\u2026) and extension-A hanzi are all
        // harmless in a filename, so only the characters a filesystem rejects get replaced.
        String name = (project.getName() == null ? "project" : project.getName())
                .replaceAll("[\\p{Cntrl}\"*/:<>?\\\\|]", "_");
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                        .filename("jync-" + name + ".csv",
                                java.nio.charset.StandardCharsets.UTF_8)
                        .build().toString())
                .contentType(MediaType.parseMediaType("text/csv;charset=UTF-8"))
                .body(body);
    }

    @PostMapping("/import")
    public String importCsv(@RequestParam("file") MultipartFile file,
                            RedirectAttributes flash) {
        if (!AccessGuard.current().canWrite()) {
            throw new org.springframework.security.access.AccessDeniedException("error.forbidden");
        }
        try {
            BulkImportResult result = projectCsvImport.importCsv(file.getInputStream(),
                    AccessGuard.current());
            flash.addFlashAttribute("importReport", result);
            flash.addFlashAttribute("message", "msg.csv.imported");
        } catch (java.io.IOException | RuntimeException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.csv.import" : e.getMessage());
        }
        return "redirect:/projects";
    }

    @GetMapping("/new")
    public String createForm(@RequestParam(name = "from", required = false) Long from,
                             @RequestParam(name = "draft", required = false) String draft,
                             Model model) {
        Project project = new Project();
        boolean prefilled = false;
        SupportDraftStore store = draftStore == null ? null : draftStore.getIfAvailable();
        if (draft != null && store != null) {
            // The token is the AI draft's only handle; it is consumed here so a refresh
            // cannot silently re-apply a suggestion the user already decided about.
            var taken = store.take(draft, AccessGuard.current().username());
            if (taken.isPresent()) {
                SupportDraftStore.Draft d = taken.get();
                project.setName(d.project().getName());
                project.setDescription(d.project().getDescription());
                project.setSourceDbId(d.project().getSourceDbId());
                project.setTargetDbId(d.project().getTargetDbId());
                project.setTargetKind(d.project().getTargetKind());
                project.setTargetRedisId(d.project().getTargetRedisId());
                model.addAttribute("draftSuggestion", d.suggestion());
                prefilled = true;
            } else {
                model.addAttribute("draftExpired", true);
            }
        }
        Project source = !prefilled && from != null
                ? projectService.findById(from).orElse(null) : null;
        if (source != null) {
            project.setName(cloneName(source.getName()));
            project.setDescription(source.getDescription());
            project.setSourceDbId(source.getSourceDbId());
            project.setSourceKind(source.getSourceKind());
            project.setSourceKafkaId(source.getSourceKafkaId());
            model.addAttribute("copyFrom", source.getId());
        }
        model.addAttribute("project", project);
        // Nothing to lock on a project that does not exist yet; the edit form sets this from
        // the running state and the template evaluates it as a boolean.
        model.addAttribute("topologyLocked", false);
        model.addAttribute("fanoutMaxTargets", properties.getFanout().getMaxTargets());
        // A clone starts from the source's extra targets (the primary is chosen fresh), so
        // saving without touching the picker does not silently turn a fan-out source into
        // a single-target clone.
        SyncConfig sourceConfig = source == null ? null : projectService.loadConfig(source);
        java.util.List<Long> clonedExtras = sourceConfig == null
                || sourceConfig.getFanoutTargetDbIds() == null
                        ? java.util.List.of()
                        : sourceConfig.getFanoutTargetDbIds();
        if (!clonedExtras.isEmpty()) {
            // Chips are rendered in connection order and the first chip becomes the primary.
            // Prefilling only the extras made the source's first extra the clone's PRIMARY
            // and dropped the real one. Seed the primary too so the chip order is intact;
            // the user can still replace it.
            project.setTargetDbId(source.getTargetDbId());
        }
        model.addAttribute("fanoutSelected", clonedExtras);
        model.addAttribute("fanoutKafkaSelected", sourceConfig == null
                || sourceConfig.getFanoutKafkaTargetIds() == null
                        ? java.util.List.of() : sourceConfig.getFanoutKafkaTargetIds());
        model.addAttribute("fanoutTransport", normalizedTransport(sourceConfig));
        model.addAttribute("fanoutRedisTargetId", sourceConfig == null
                ? null : sourceConfig.getFanoutRedisTargetId());
        model.addAttribute("fanoutRedisTargets", fanoutRedisCandidates(project,
                sourceConfig == null ? null : sourceConfig.getFanoutRedisTargetId()));
        addDatabaseOptions(model, project);
        addRedisOptions(model, project);
        addKafkaOptions(model, project);
        addFanoutKafkaOptions(model, project);
        return "project-form";
    }

    private void validateFanoutTargets(Project project, List<Long> ids,
                                       List<Long> kafkaIds) {
        boolean any = (ids != null && !ids.isEmpty())
                || (kafkaIds != null && !kafkaIds.isEmpty());
        if (!any) {
            return;
        }
        if (project.getTargetKindOrDefault() != SyncTargetKind.JDBC) {
            throw new IllegalArgumentException("error.project.fanout.requires.binlog");
        }
        int extras = (ids == null ? 0 : ids.size())
                + (kafkaIds == null ? 0 : kafkaIds.size());
        if (extras > properties.getFanout().getMaxTargets() - 1) {
            throw new IllegalArgumentException("error.project.fanout.tooMany");
        }
        Set<Long> seen = new java.util.HashSet<>();
        if (ids != null) {
            for (Long targetId : ids) {
                if (targetId == null || !seen.add(targetId)) {
                    throw new IllegalArgumentException("error.project.fanout.invalid");
                }
                DatabaseConfig target = databaseConfigService.findById(targetId).orElse(null);
                if (target == null || target.getRole() != ConnectionRole.TARGET
                        || !AccessGuard.current().canEdit(target.getOwnerUsername())
                        || java.util.Objects.equals(targetId, project.getSourceDbId())
                        || java.util.Objects.equals(targetId, project.getTargetDbId())) {
                    throw new IllegalArgumentException("error.project.fanout.invalid");
                }
            }
        }
        if (kafkaIds != null) {
            Set<Long> kafkaSeen = new java.util.HashSet<>();
            for (Long kafkaId : kafkaIds) {
                if (kafkaId == null || !kafkaSeen.add(kafkaId)) {
                    throw new IllegalArgumentException("error.project.fanout.invalid");
                }
                com.qqmu.jync.model.KafkaTarget kafka = kafkaTargetService == null
                        ? null : kafkaTargetService.find(kafkaId).orElse(null);
                if (kafka == null
                        || !AccessGuard.current().canEdit(kafka.getOwnerUsername())) {
                    throw new IllegalArgumentException("error.project.fanout.invalid");
                }
            }
        }
        // Fail BEFORE anything is saved: configureFanout runs after the save and refuses a
        // source with no log engine, which used to leave a committed, half-configured
        // project behind while the browser showed only an error.
        DatabaseConfig source = project.getSourceDbId() == null ? null
                : databaseConfigService.findById(project.getSourceDbId()).orElse(null);
        if (project.getSourceDbId() != null && source != null
                && com.qqmu.jync.service.CaptureStrategyParser
                        .supportedFor(source.getType(), source.resolvedFamily()).stream()
                        .noneMatch(CaptureStrategy::isLogCdc)) {
            throw new IllegalArgumentException("error.project.fanout.requires.binlog");
        }
    }

    /** Read-only label on the detail card: the transport was fixed when the project was saved. */
    private String fanoutTransportLabel(SyncConfig config) {
        java.util.Locale locale = LocaleContextHolder.getLocale();
        if (!"REDIS".equals(normalizedTransport(config))) {
            return messages.get("option.fanoutTransport.spool", locale);
        }
        String label = messages.get("option.fanoutTransport.redis", locale);
        RedisTarget target = config.getFanoutRedisTargetId() == null || redisTargetService == null
                ? null
                : redisTargetService.find(config.getFanoutRedisTargetId()).orElse(null);
        return target == null ? label : label + " · " + target.getName();
    }

    private static String normalizedTransport(SyncConfig config) {
        return config == null || config.getFanoutTransport() == null
                || config.getFanoutTransport().isBlank()
                        ? "SPOOL" : config.getFanoutTransport();
    }

    /**
     * Fail before the save when the form picked Redis Stream without a usable relay, so a
     * rejected create does not leave a rolled-back transaction and a consumed id behind.
     */
    private void validateFanoutTransport(Project project, boolean fanout,
                                         String transport, Long redisTargetId) {
        if (!fanout || transport == null || transport.isBlank()
                || !"REDIS".equalsIgnoreCase(transport.trim())) {
            return;
        }
        RedisTarget target = redisTargetId == null || redisTargetService == null
                ? null : redisTargetService.find(redisTargetId).orElse(null);
        if (target == null) {
            throw new IllegalArgumentException("error.project.fanout.redisTarget.invalid");
        }
        if (target.isClusterMode()) {
            throw new IllegalArgumentException("error.project.fanout.redisTarget.cluster");
        }
        // Same rule as the cache target: a relay carries an encrypted password, so a new
        // reference must be editable by the actor. An unchanged stored relay stays valid
        // even when its owner differs, so renaming the project cannot brick the form.
        SyncConfig stored = project.getId() == null ? null : projectService.loadConfig(project);
        boolean unchanged = stored != null
                && redisTargetId.equals(stored.getFanoutRedisTargetId());
        if (!unchanged) {
            Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(),
                    AccessGuard.current());
        }
    }

    /**
     * Single-node Redis endpoints a fan-out can use as its event relay. Cluster targets are
     * excluded: the stream transport's XREADGROUP/XAUTOCLAIM path is single-node only.
     */
    private List<RedisTarget> fanoutRedisCandidates(Project project, Long selectedId) {
        if (redisTargetService == null) {
            return List.of();
        }
        String scope = optionScope(project.getOwnerUsername(), AccessGuard.current());
        List<RedisTarget> options = new ArrayList<>(scoped(redisTargetService.findAll(), scope,
                RedisTarget::getOwnerUsername).stream()
                .filter(target -> !target.isClusterMode())
                .toList());
        // Keep the stored relay selectable even if it is no longer offered (foreign owner),
        // so editing an unrelated field does not silently swap it for the local spool.
        if (selectedId != null
                && options.stream().noneMatch(target -> selectedId.equals(target.getId()))) {
            redisTargetService.find(selectedId).ifPresent(options::add);
        }
        return options;
    }

    /**
     * Localized reason why start/sync-now would do nothing for this project, or null when
     * there is work. An explicit empty object selection blocks every strategy; turning all
     * sync options off only reduces a polling cycle to a no-op, because a CDC consumer
     * replays row events regardless of those switches.
     */
    private String noSyncWorkMessage(Project project, SyncConfig config) {
        return noSyncWorkMessage(project, config, false);
    }

    /**
     * Start's own gate. A Kafka row whose stored strategy is still polling is repaired by
     * {@code ProjectService.start} (the source's log engine is persisted before the consumer
     * launches), so it must not disable the button the way it disables "Sync now".
     */
    private String startBlockedMessage(Project project, SyncConfig config) {
        return noSyncWorkMessage(project, config, true);
    }

    private String noSyncWorkMessage(Project project, SyncConfig config,
                                     boolean startFixesKafkaStrategy) {
        if (project.getSourceKindOrDefault() != com.qqmu.jync.model.SyncSourceKind.JDBC) {
            String topic = config.getKafkaSourceTopic();
            return topic == null || topic.isBlank()
                    ? messages.get("error.project.kafkaSource.topic.required",
                            LocaleContextHolder.getLocale())
                    : null;
        }
        // A cache target runs only on the log stream; a stored polling strategy on a row that
        // was switched to Redis keeps the start button enabled and makes it fail server-side.
        // Start refuses it with this key, so the page must say the same thing.
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS
                && !config.getCaptureStrategyOrDefault().isLogCdc()) {
            return messages.get("error.project.redis.cdcOnly",
                    LocaleContextHolder.getLocale());
        }
        if (!startFixesKafkaStrategy
                && project.getTargetKindOrDefault() == SyncTargetKind.KAFKA
                && !config.getCaptureStrategyOrDefault().isLogCdc()) {
            return messages.get("error.project.kafka.cdcOnly",
                    LocaleContextHolder.getLocale());
        }
        if (config.hasNoSyncObjects()) {
            return messages.get("error.project.no.objects", LocaleContextHolder.getLocale());
        }
        if (!config.getCaptureStrategyOrDefault().isLogCdc() && config.hasNoPollingWork()) {
            return messages.get("error.project.no.options", LocaleContextHolder.getLocale());
        }
        return null;
    }

    /** The source name plus the localized "(copy)" suffix, capped at the column length. */
    private String cloneName(String sourceName) {
        String base = sourceName == null ? "" : sourceName;
        String suffix = messages.get("project.clone.nameSuffix",
                LocaleContextHolder.getLocale());
        if (base.length() + suffix.length() > PROJECT_NAME_MAX_LENGTH) {
            base = base.substring(0, PROJECT_NAME_MAX_LENGTH - suffix.length());
        }
        return base + suffix;
    }

    /** Kafka source projects get a focused page: there is no source catalog to render. */
    private String kafkaSourceDetail(Project project, SyncConfig config, Model model) {
        model.addAttribute("project", project);
        model.addAttribute("config", config);
        model.addAttribute("isKafkaSource", true);
        com.qqmu.jync.model.KafkaTarget source = project.getSourceKafkaId() == null
                || kafkaTargetService == null ? null
                : kafkaTargetService.find(project.getSourceKafkaId()).orElse(null);
        model.addAttribute("sourceKafka", source);
        // 显示串在服务端拼好：脱敏时 Broker 地址走 ConnectionMask，模板不必再写分支。
        boolean masked = connectionDetails != null
                && connectionDetails.maskedFor(AccessGuard.current().role());
        model.addAttribute("sourceKafkaDisplay", source == null ? null
                : source.getName() + " · " + (masked
                        ? com.qqmu.jync.util.ConnectionMask.bootstrapServers(
                                source.getBootstrapServers())
                        : source.getBootstrapServers()));
        model.addAttribute("mqType", project.getSourceKindOrDefault().name()
                .equals("ROCKETMQ") ? "ROCKETMQ" : "KAFKA");
        String targetName = null;
        RedisTarget redisTarget = null;
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            redisTarget = project.getTargetRedisId() == null ? null
                    : redisTargetService.find(project.getTargetRedisId()).orElse(null);
            targetName = redisTarget == null ? null : redisTarget.getName();
        } else if (project.getTargetDbId() != null) {
            targetName = databaseConfigService.findById(project.getTargetDbId())
                    .map(DatabaseConfig::getName).orElse(null);
        }
        model.addAttribute("targetName", targetName);
        model.addAttribute("targetKindLabel", project.getTargetKindOrDefault().name());
        addRedisProjectionView(project, config, model, redisTarget, masked);
        model.addAttribute("task", projectService.findTask(project.getId()).orElse(null));
        model.addAttribute("running", projectService.isRunning(project));
        model.addAttribute("startBlockedMessage", startBlockedMessage(project, config));
        model.addAttribute("noSyncWorkMessage", noSyncWorkMessage(project, config));
        boolean kafka = project.getSourceKindOrDefault()
                == com.qqmu.jync.model.SyncSourceKind.KAFKA;
        model.addAttribute("managerStatus", kafka
                ? (kafkaSourceManager == null ? null : kafkaSourceManager.status(project.getId()))
                : (rocketMqSourceManager == null ? null
                        : rocketMqSourceManager.status(project.getId())));
        model.addAttribute("sourceOffsets", kafka && kafkaSourceManager != null
                ? kafkaSourceManager.offsets(project.getId()) : java.util.List.of());
        return "kafka-source-project";
    }

    /**
     * Shared view model for the Redis projection card: used by the JDBC-source detail page and
     * the focused MQ-source page (both can target Redis). The modal's hidden JSON value is
     * serialized here so the browser never has to parse Java's Map.toString().
     */
    private void addRedisProjectionView(Project project, SyncConfig config, Model model,
                                        RedisTarget redisTarget, boolean masked) {
        boolean isRedisTarget = project.getTargetKindOrDefault() == SyncTargetKind.REDIS;
        model.addAttribute("isRedisTarget", isRedisTarget);
        model.addAttribute("redisTarget", redisTarget);
        model.addAttribute("redisTargetDisplay", redisTarget == null ? null
                : redisTarget.getName() + " · " + (masked
                        ? com.qqmu.jync.util.ConnectionMask.address(
                                redisTarget.getHost(), redisTarget.getPort())
                        : redisTarget.getHost() + ":" + redisTarget.getPort()));
        String mappingsJson = "{}";
        int mappingCount = 0;
        if (isRedisTarget && config.getRedisProjection() != null
                && config.getRedisProjection().getFieldMappings() != null) {
            try {
                mappingsJson = FIELD_MAPPING_JSON.writeValueAsString(
                        config.getRedisProjection().getFieldMappings());
            } catch (RuntimeException e) {
                log.warn("Could not serialize Redis field mappings for project {}: {}",
                        project.getId(), e.toString());
            }
            for (Map<String, String> mappings
                    : config.getRedisProjection().getFieldMappings().values()) {
                if (mappings != null) {
                    mappingCount += mappings.size();
                }
            }
        }
        model.addAttribute("redisFieldMappingsJson", mappingsJson);
        model.addAttribute("redisFieldMappingCount", mappingCount);
    }

    /** Non-destructive precheck; renders its findings on the same page. */
    @PostMapping("/{id}/kafka-source/precheck")
    public String kafkaSourcePrecheck(@PathVariable Long id,
                                      @ModelAttribute SyncConfigForm form,
                                      Model model, RedirectAttributes flash) {
        Project project = projectService.findById(id).orElse(null);
        if (project == null) {
            flash.addFlashAttribute("error", "error.project.not.found");
            return "redirect:/projects";
        }
        AccessGuard.current().requireEditable(project.getOwnerUsername());
        if (project.getSourceKindOrDefault()
                == com.qqmu.jync.model.SyncSourceKind.JDBC) {
            return "redirect:/projects/" + id;
        }
        SyncConfig config = projectService.loadConfig(project);
        // Precheck the values the user is looking at, not the last saved row. Nothing is
        // persisted. A running project's fieldset is disabled and submits no values, so keep
        // its stored contract instead of turning every precheck into "topic required".
        if (!Boolean.TRUE.equals(project.getEnabled())) {
            config.setKafkaSourceTopic(trimToNull(form.getKafkaSourceTopic()));
            config.setKafkaSourceConsumerGroup(
                    trimToNull(form.getKafkaSourceConsumerGroup()));
            String reset = trimToNull(form.getKafkaSourceOffsetReset());
            config.setKafkaSourceOffsetReset(reset == null ? null
                    : reset.toUpperCase(java.util.Locale.ROOT));
            config.setKafkaSourceTags(trimToNull(form.getKafkaSourceTags()));
            if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
                String invalidProjection = applyRedisProjection(form, config, project.getId());
                if (invalidProjection != null) {
                    model.addAttribute("precheckError", localize(invalidProjection));
                    return kafkaSourceDetail(project, config, model);
                }
                if (config.getRedisProjection() != null) {
                    // Match the save path so a blank prefix or one without the trailing
                    // colon is judged as the normalized namespace it will become.
                    config.getRedisProjection().setKeyPrefix(
                            RedisProjectionPolicy.normalizePrefix(
                                    config.getRedisProjection().getKeyPrefix(),
                                    project.getId()));
                }
            }
        }
        if (kafkaSourcePrecheck != null) {
            try {
                model.addAttribute("precheck", kafkaSourcePrecheck.check(project, config));
            } catch (RuntimeException e) {
                model.addAttribute("precheckError", e.getMessage());
            }
        }
        return kafkaSourceDetail(project, config, model);
    }

    @GetMapping("/{id}/edit")
    public String editForm(@PathVariable Long id, Model model, RedirectAttributes flash) {
        return projectService.findById(id).map(project -> {
            AccessGuard.current().requireEditable(project.getOwnerUsername());
            model.addAttribute("project", project);
            // The service refuses an endpoint switch while running; the form shows the same
            // verdict up front so the user does not fill in a whole edit that cannot save.
            model.addAttribute("topologyLocked", projectService.isRunning(project));
            SyncConfig editConfig = projectService.loadConfig(project);
            model.addAttribute("fanoutMaxTargets", properties.getFanout().getMaxTargets());
            model.addAttribute("fanoutSelected",
                    editConfig == null || editConfig.getFanoutTargetDbIds() == null
                            ? java.util.List.of()
                            : editConfig.getFanoutTargetDbIds());
            model.addAttribute("fanoutKafkaSelected",
                    editConfig == null || editConfig.getFanoutKafkaTargetIds() == null
                            ? java.util.List.of()
                            : editConfig.getFanoutKafkaTargetIds());
            model.addAttribute("fanoutTransport", normalizedTransport(editConfig));
            model.addAttribute("fanoutRedisTargetId",
                    editConfig == null ? null : editConfig.getFanoutRedisTargetId());
            model.addAttribute("fanoutRedisTargets", fanoutRedisCandidates(project,
                    editConfig == null ? null : editConfig.getFanoutRedisTargetId()));
            addDatabaseOptions(model, project);
            addRedisOptions(model, project);
            addKafkaOptions(model, project);
            addFanoutKafkaOptions(model, project);
            return "project-form";
        }).orElseGet(() -> {
            flash.addFlashAttribute("error", "error.project.not.found");
            return "redirect:/projects";
        });
    }

    /**
     * Source/target selectors only list connections classified for that role. A project's
     * currently selected connection is still appended when its role no longer matches (legacy
     * data edge case), so the selector renders the real value instead of silently losing it.
     */
    private void addDatabaseOptions(Model model, Project project) {
        String scope = optionScope(project.getOwnerUsername(), AccessGuard.current());
        model.addAttribute("sourceDatabases",
                optionsForRole(ConnectionRole.SOURCE, project.getSourceDbId(), scope));
        model.addAttribute("targetDatabases",
                optionsForRole(ConnectionRole.TARGET, project.getTargetDbId(), scope));
    }

    /**
     * Redis endpoints are not {@link DatabaseConfig}s and carry no role: they are always a
     * sync target, never a source, so the form gets them as one flat list.
     */
    private void addRedisOptions(Model model, Project project) {
        String scope = optionScope(project.getOwnerUsername(), AccessGuard.current());
        model.addAttribute("redisTargets", scoped(redisTargetService.findAll(), scope,
                RedisTarget::getOwnerUsername));
    }

    private void addKafkaOptions(Model model, Project project) {
        if (kafkaTargetService == null) {
            model.addAttribute("kafkaTargets", List.of());
            return;
        }
        String scope = optionScope(project.getOwnerUsername(), AccessGuard.current());
        model.addAttribute("kafkaTargets", scoped(kafkaTargetService.findAll(), scope,
                com.qqmu.jync.model.KafkaTarget::getOwnerUsername));
    }

    /** Additional Kafka sinks for a JDBC fan-out project (never the primary target). */
    private void addFanoutKafkaOptions(Model model, Project project) {
        if (kafkaTargetService == null) {
            model.addAttribute("fanoutKafkaTargets", List.of());
            return;
        }
        String scope = optionScope(project.getOwnerUsername(), AccessGuard.current());
        // Both MQ types are valid sinks; the applier dispatches on the row's mqType.
        model.addAttribute("fanoutKafkaTargets", scoped(kafkaTargetService.findAll(), scope,
                com.qqmu.jync.model.KafkaTarget::getOwnerUsername));
    }

    private List<DatabaseConfig> optionsForRole(ConnectionRole role, Long selectedId,
                                               String scope) {
        // The two selectors ask different questions: a polling-only engine can read a source
        // but must never appear as a target.
        java.util.function.Predicate<DatabaseConfig> eligible =
                role == ConnectionRole.TARGET
                        ? DatabaseConfig::supportsSyncTarget
                        : DatabaseConfig::supportsSyncSource;
        List<DatabaseConfig> options = scoped(databaseConfigService.findByRole(role), scope,
                DatabaseConfig::getOwnerUsername).stream()
                .filter(eligible)
                .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        // The current selection is appended even when it is no longer eligible: an existing
        // project keeps rendering the connection it was saved with instead of silently
        // losing the value and saving the change back to a different one.
        if (selectedId != null && options.stream().noneMatch(c -> selectedId.equals(c.getId()))) {
            databaseConfigService.findById(selectedId).ifPresent(options::add);
        }
        return options;
    }

    /**
     * The connection scope for a form: the owner of the resource being edited, otherwise the
     * caller. An administrator gets everything only when neither applies.
     */
    private static String optionScope(String resourceOwner, AccessGuard access) {
        if (resourceOwner != null) {
            return resourceOwner;
        }
        return access.isAdmin() ? null : access.username();
    }

    private static <T> List<T> scoped(List<T> all, String scope,
                                      java.util.function.Function<T, String> owner) {
        return scope == null ? all
                : all.stream().filter(item -> scope.equals(owner.apply(item))).toList();
    }

    @PostMapping("/save")
    public String save(@ModelAttribute Project project,
                       @RequestParam(name = "copyFrom", required = false) Long copyFrom,
                       @RequestParam(name = "fanoutTargetIds", required = false)
                       List<Long> fanoutTargetIds,
                       @RequestParam(name = "fanoutKafkaTargetIds", required = false)
                       List<Long> fanoutKafkaTargetIds,
                       @RequestParam(name = "fanoutTransport", required = false)
                       String fanoutTransport,
                       @RequestParam(name = "fanoutRedisTargetId", required = false)
                       Long fanoutRedisTargetId,
                       RedirectAttributes flash) {
        try {
            validateFanoutTargets(project, fanoutTargetIds, fanoutKafkaTargetIds);
            boolean fanout = (fanoutTargetIds != null && !fanoutTargetIds.isEmpty())
                    || (fanoutKafkaTargetIds != null && !fanoutKafkaTargetIds.isEmpty());
            validateFanoutTransport(project, fanout, fanoutTransport, fanoutRedisTargetId);
            // The clone is created and its settings copied in one transaction; a failure
            // leaves neither an empty project nor a half-initialized one behind.
            Project saved = copyFrom != null
                    ? projectService.saveCloneWithFanout(project, copyFrom, fanoutTargetIds,
                            fanoutKafkaTargetIds, fanoutTransport, fanoutRedisTargetId,
                            AccessGuard.current())
                    : projectService.saveWithFanout(project, fanoutTargetIds,
                            fanoutKafkaTargetIds, fanoutTransport, fanoutRedisTargetId,
                            AccessGuard.current());
            flash.addFlashAttribute("message", "msg.project.saved");
            return "redirect:/projects/" + saved.getId();
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return project.getId() != null
                    ? "redirect:/projects/" + project.getId() + "/edit"
                    : "redirect:/projects/new";
        }
    }

    /**
     * Project detail: configuration, object selection, progress and recent activity.
     *
     * <p>Source object discovery needs a live connection, so a failure there is surfaced as a
     * warning on the page rather than an error page — the rest of the detail view is still
     * useful when the source is temporarily unreachable.
     */
    /**
     * Adopts an externally dumped MySQL target as a completed baseline. The operator supplies
     * the dump's binlog file/position; Jync only verifies the file is still listed and the
     * position is inside it, then starts streaming from there instead of running a full load.
     */
    @PostMapping("/{id}/cdc/adopt-baseline")
    public String adoptExternalBaseline(@PathVariable Long id,
            @RequestParam(name = "binlogFile", required = false) String binlogFile,
            @RequestParam(name = "binlogPos", required = false) Long binlogPos,
            @RequestParam(name = "gtidSet", required = false) String gtidSet,
            @RequestParam(name = "lsn", required = false) String lsn,
            @RequestParam(name = "scn", required = false) Long scn,
            @RequestParam(name = "confirmed", required = false) String confirmed,
            RedirectAttributes flash) {
        if (!AccessGuard.current().isAdmin()) {
            flash.addFlashAttribute("error", AccessGuard.current().canWrite()
                    ? "error.accessDenied" : "error.forbidden");
            return "redirect:/projects/" + id;
        }
        if (confirmed == null || confirmed.isBlank()) {
            flash.addFlashAttribute("error", "error.cdc.external.confirmRequired");
            return "redirect:/projects/" + id;
        }
        try {
            cdcOperationsService.adoptExternalBaseline(id, binlogFile, binlogPos, gtidSet,
                    lsn, scn);
            flash.addFlashAttribute("message", "msg.cdc.external.adopted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/projects/" + id;
    }

    /**
     * Names of the source/target connections that share the metadata store's physical
     * database instance, or null when neither does. Shown as an advisory because a large full
     * load on that shared instance can exhaust its memory, disk or binlog space and take every
     * Jync page down with it; the engine also caps this project's full-load parallelism.
     */
    private String metadataSharedEndpointSummary(DatabaseConfig source, DatabaseConfig target) {
        java.util.LinkedHashSet<String> names = new java.util.LinkedHashSet<>();
        addIfSharedWithMetadata(names, source);
        addIfSharedWithMetadata(names, target);
        return names.isEmpty() ? null : String.join(" / ", names);
    }

    private void addIfSharedWithMetadata(java.util.Set<String> names, DatabaseConfig config) {
        if (!MetadataStoreEndpoint.sharesInstance(metadataDatasourceUrl, config)) {
            return;
        }
        String name = config.getName();
        names.add(name == null || name.isBlank() ? "ID " + config.getId() : name);
    }

    /**
     * Advisory hints for the detail page (never blocking):
     * <ul>
     *   <li>PG logical CDC tasks sharing one source database each create a replication slot
     *       and decode the same database WAL independently — name the peer tasks so the
     *       operator can consolidate them.</li>
     *   <li>When more enabled CDC tasks share the target connection than its pool seats,
     *       they queue for target connections and consume slower; suggest a pool size.</li>
     * </ul>
     */
    private void addCdcAdvisories(Model model, Project project, CaptureStrategy current,
                                  DatabaseConfig target) {
        if (current == CaptureStrategy.PG_LOGICAL_CDC && project.getSourceDbId() != null) {
            java.util.List<String> peers = new java.util.ArrayList<>();
            java.util.List<Project> sameSource =
                    projectService.findBySourceDbId(project.getSourceDbId());
            if (sameSource != null) {
                for (Project peer : sameSource) {
                    if (peer == null || peer.getId() == null
                            || peer.getId().equals(project.getId())) {
                        continue;
                    }
                    if (CaptureStrategyParser.parse(peer.getSyncConfig())
                            == CaptureStrategy.PG_LOGICAL_CDC) {
                        peers.add(peer.getName() == null ? String.valueOf(peer.getId())
                                : peer.getName());
                    }
                }
            }
            if (!peers.isEmpty()) {
                model.addAttribute("pgSameSourcePeerCount", peers.size());
                model.addAttribute("pgSameSourcePeerSummary", String.join(", ", peers));
            }
        }
        if (current.isLogCdc() && target != null && project.getTargetDbId() != null) {
            String endpointKey = com.qqmu.jync.util.DatabaseEndpointKey.of(target);
            int sameConfigTasks = 0;
            java.util.LinkedHashSet<String> otherConfigPeerNames =
                    new java.util.LinkedHashSet<>();
            java.util.LinkedHashSet<Long> neededConfigIds = new java.util.LinkedHashSet<>();
            java.util.List<Project> enabled = projectService.findEnabled();
            java.util.Map<Long, Boolean> logCdcPeerCache = new java.util.HashMap<>();
            if (enabled != null) {
                for (Project peer : enabled) {
                    if (peer == null || !Boolean.TRUE.equals(peer.getEnabled())) {
                        continue;
                    }
                    boolean peerLogCdc = peer.getSyncConfig() == null ? false
                            : CaptureStrategyParser.parse(peer.getSyncConfig()).isLogCdc();
                    if (peer.getId() != null) {
                        logCdcPeerCache.put(peer.getId(), peerLogCdc);
                    }
                    if (!peerLogCdc) {
                        continue;
                    }
                    Long peerTargetId = peer.getTargetDbId();
                    if (peerTargetId == null) {
                        continue;
                    }
                    if (peerTargetId.equals(project.getTargetDbId())) {
                        sameConfigTasks++;
                    } else {
                        neededConfigIds.add(peerTargetId);
                    }
                }
            }
            if (!neededConfigIds.isEmpty() && endpointKey != null) {
                java.util.Map<Long, DatabaseConfig> configs = new java.util.HashMap<>();
                java.util.List<DatabaseConfig> loaded =
                        databaseConfigService.findAllById(neededConfigIds);
                if (loaded != null) {
                    for (DatabaseConfig cfg : loaded) {
                        if (cfg != null && cfg.getId() != null) {
                            configs.put(cfg.getId(), cfg);
                        }
                    }
                }
                for (Project peer : enabled) {
                    if (peer == null || !Boolean.TRUE.equals(peer.getEnabled())
                            || peer.getTargetDbId() == null
                            || peer.getTargetDbId().equals(project.getTargetDbId())
                            || !Boolean.TRUE.equals(peer.getId() == null ? null
                                    : logCdcPeerCache.get(peer.getId()))) {
                        continue;
                    }
                    DatabaseConfig peerTarget = configs.get(peer.getTargetDbId());
                    if (peerTarget != null
                            && endpointKey.equals(
                                    com.qqmu.jync.util.DatabaseEndpointKey.of(peerTarget))) {
                        otherConfigPeerNames.add(peer.getName() == null
                                ? String.valueOf(peer.getId()) : peer.getName());
                    }
                }
            }
            int poolSize = FullLoadCapacity.poolSize(properties, target);
            if (sameConfigTasks > poolSize) {
                model.addAttribute("targetPoolCdcTaskCount", sameConfigTasks);
                model.addAttribute("targetPoolSize", poolSize);
                model.addAttribute("targetPoolName",
                        target.getName() == null ? "" : target.getName());
                model.addAttribute("targetPoolRecommended", Math.min(100, sameConfigTasks + 2));
            }
            if (!otherConfigPeerNames.isEmpty()) {
                model.addAttribute("targetEndpointPeerCount", otherConfigPeerNames.size());
                model.addAttribute("targetEndpointPeerSummary",
                        String.join(", ", otherConfigPeerNames));
            }
        }
    }

    @GetMapping("/{id}")
    public String detail(@PathVariable Long id, Model model, RedirectAttributes flash) {
        var maybeProject = projectService.findById(id);
        if (maybeProject.isEmpty()) {
            flash.addFlashAttribute("error", "error.project.not.found");
            return "redirect:/projects";
        }
        Project project = maybeProject.get();
        SyncConfig config = projectService.loadConfig(project);
        if (project.getSourceKindOrDefault() != com.qqmu.jync.model.SyncSourceKind.JDBC) {
            return kafkaSourceDetail(project, config, model);
        }
        // The live inspections below dial the production source. The equivalent APIs
        // (/api/projects/*/preview|columns|cursor-candidates|cdc-probe|row-count|precheck)
        // are writer-only AND ownership-checked for exactly that reason; a viewer or a
        // non-owner opening the detail page must not get the same source probe (or pay
        // ~15 s of source queries per tab load). Stored state still renders for everyone.
        boolean liveSourceAllowed = AccessGuard.current().canEdit(project.getOwnerUsername());
        // Start the independent source probes now and collect them where their results are
        // used. Sequential 3s budgets used to add up to ~14s on a cold page against a slow
        // source; running them together bounds the page at the slowest one.
        boolean advisoryProbesApply = project.getTargetKindOrDefault()
                != SyncTargetKind.REDIS;
        java.util.concurrent.Future<ProjectService.FullCompareLoadReport> fullCompareProbe =
                liveSourceAllowed && advisoryProbesApply
                        ? com.qqmu.jync.util.AdvisoryProbe.submit(
                                () -> projectService.inspectFullCompareLoad(id, config))
                        : null;
        java.util.concurrent.Future<java.util.List<ProjectService.StringConcatWarning>>
                stringConcatProbe = liveSourceAllowed && advisoryProbesApply
                        ? com.qqmu.jync.util.AdvisoryProbe.submit(
                                () -> projectService.findStringConcatenationWarnings(id))
                        : null;
        java.util.concurrent.Future<ProjectService.SourceObjects> sourceObjectsProbe =
                liveSourceAllowed
                        ? com.qqmu.jync.util.AdvisoryProbe.submit(
                                () -> projectService.listSourceObjects(id))
                        : null;

        model.addAttribute("project", project);
        model.addAttribute("config", config);
        // A Redis target is a cache projection, not a database: the page renders the
        // projection card and the table picker, and skips every JDBC-only card. The target
        // id is resolved here rather than in the template so a stale id cannot 500 the page.
        boolean isRedisTarget = project.getTargetKindOrDefault() == SyncTargetKind.REDIS;
        boolean isKafkaTarget = project.getTargetKindOrDefault() == SyncTargetKind.KAFKA;
        model.addAttribute("isKafkaTarget", isKafkaTarget);
        RedisTarget redisTarget = isRedisTarget && project.getTargetRedisId() != null
                ? redisTargetService.find(project.getTargetRedisId()).orElse(null)
                : null;
        com.qqmu.jync.model.KafkaTarget kafkaTarget = isKafkaTarget
                && project.getTargetKafkaId() != null && kafkaTargetService != null
                ? kafkaTargetService.find(project.getTargetKafkaId()).orElse(null) : null;
        model.addAttribute("kafkaTarget", kafkaTarget);
        // 详情页同样遵守安全加固：viewer 在任何档位下都不应看到目标端真实地址。
        boolean masked = maskEndpoints();
        addRedisProjectionView(project, config, model, redisTarget, masked);
        model.addAttribute("kafkaTargetBootstrap", kafkaTarget == null ? null
                : (masked ? com.qqmu.jync.util.ConnectionMask.bootstrapServers(
                        kafkaTarget.getBootstrapServers())
                        : kafkaTarget.getBootstrapServers()));
        // Drives the disabled state of start/sync-now plus the reason shown on the page.
        model.addAttribute("noSyncWorkMessage", noSyncWorkMessage(project, config));
        model.addAttribute("startBlockedMessage", startBlockedMessage(project, config));
        SyncTask task = projectService.findTask(id).orElse(null);
        model.addAttribute("task", task);
        // The polling cycle executing on this node, if any: the next-run block uses it to
        // tell a slow round from a wedged one, the lock block to tell a live lease from the
        // row a finished round left behind.
        ProjectService.CycleView activeCycle = projectService.activeCycle(id);
        model.addAttribute("activeCycle", activeCycle);
        boolean cycleRunning = activeCycle != null && activeCycle.running();
        // Lock visibility: a held lease explains why start/sync-now/delete may refuse, and an
        // expired one tells the admin the holder is gone but the row has not been reclaimed.
        boolean lockHeld = task != null && task.getLockOwner() != null;
        boolean lockExpired = lockHeld && task.getLockExpiresAt() != null
                && task.getLockExpiresAt().isBefore(java.time.Instant.now());
        model.addAttribute("lockHeld", lockHeld);
        model.addAttribute("lockExpired", lockExpired);
        // An expired lease with nothing running here is just leftover state: the next
        // acquire accepts an expired lease and takes it over, so it blocks nothing and
        // force-unlock — which only clears that row — has nothing to offer.
        model.addAttribute("lockStale", lockExpired && !cycleRunning);
        var progressList = projectService.findProgress(id);
        // 列清洗卡按表名查该表的游标策略与累计同步行数（键大小写无关）；表名清单供筛选下拉。
        Map<String, SyncProgress> progressByTable = new HashMap<>();
        for (SyncProgress p : progressList) {
            if (p.getObjectName() != null) {
                progressByTable.put(p.getObjectName().toUpperCase(Locale.ROOT), p);
            }
        }
        model.addAttribute("progressByTable", progressByTable);
        java.util.concurrent.Future<java.util.Set<String>> cursorIndexProbe =
                liveSourceAllowed && !config.getCaptureStrategyOrDefault().isLogCdc()
                        ? com.qqmu.jync.util.AdvisoryProbe.submit(
                                () -> projectService.findUnindexedCursorTables(id, progressList))
                        : null;
        Map<String, ProjectService.FullLoadProgress> fullLoad = filterFullLoadToSelection(
                projectService.findFullLoadProgress(id), config);
        model.addAttribute("statusFragmentData", false);
        if (!isRedisTarget) {
            addTableStatuses(project, config, fullLoad, model);
        }
        model.addAttribute("incrementalPaths", IncrementalPathStats.snapshot(id));
        model.addAttribute("copyPhaseTotals", IncrementalPathStats.copyPhaseTotals());
        DatabaseType targetType = project.getTargetDbId() == null ? null
                : databaseConfigService.findById(project.getTargetDbId())
                        .map(DatabaseConfig::effectiveType).orElse(null);
        CaptureStrategy storedStrategy = config.getCaptureStrategyOrDefault();
        boolean parallelIncrementalApplies = !storedStrategy.isLogCdc()
                && storedStrategy != CaptureStrategy.FULL_COMPARE;
        if (targetType != null && parallelIncrementalApplies) {
            Integer projectThreshold = config.getIncrementalParallelMinRows();
            int globalThreshold = properties.incrementalParallelMinRowsFor(targetType);
            int effectiveThreshold = projectThreshold != null
                    ? Math.max(0, projectThreshold) : globalThreshold;
            model.addAttribute("parallelThresholdProject", projectThreshold);
            model.addAttribute("parallelThresholdGlobal", globalThreshold);
            model.addAttribute("parallelThresholdEffective", effectiveThreshold);
            model.addAttribute("parallelThresholdOverride", projectThreshold != null);
            model.addAttribute("parallelThresholdTarget", targetType.name());
            IncrementalPathStats.ThresholdSuggestion suggestion =
                    IncrementalPathStats.parallelThresholdSuggestion(id, effectiveThreshold);
            if (suggestion != null) {
                model.addAttribute("parallelCopyHint", messages.get(
                        "incremental.parallel.hint", LocaleContextHolder.getLocale(),
                        suggestion.observedRows(), targetType.name(),
                        suggestion.suggestedMinRows()));
                model.addAttribute("parallelCopyHintConfig",
                        "sync.incremental-parallel-min-rows-by-target."
                                + targetType.name() + "=" + suggestion.suggestedMinRows());
                java.util.List<Long> recent = IncrementalPathStats.recentWindowRows(id);
                if (!recent.isEmpty()) {
                    model.addAttribute("parallelCopyRecentText", messages.get(
                            "incremental.parallel.recent",
                            LocaleContextHolder.getLocale(),
                            recent.stream().map(String::valueOf)
                                    .collect(java.util.stream.Collectors.joining(" → "))));
                }
            }
        }
        if (parallelIncrementalApplies) {
            long parallelFallback = IncrementalPathStats.parallelFallbackCount();
            long parallelBlocked = IncrementalPathStats.parallelBlockedCount();
            if (parallelFallback > 0 || parallelBlocked > 0) {
                model.addAttribute("parallelMetricsText", messages.get(
                        "incremental.parallel.metrics", LocaleContextHolder.getLocale(),
                        parallelFallback, parallelBlocked));
            }
        }
        Set<String> columnRuleTables = new TreeSet<>();
        for (ColumnRule r : config.getColumnRules()) {
            if (r.getTable() != null && !r.getTable().isBlank()) {
                columnRuleTables.add(r.getTable());
            }
        }
        model.addAttribute("columnRuleTables", columnRuleTables);
        List<Map<String, Object>> fanoutStatuses = buildFanoutStatuses(id, project, config);
        if (!fanoutStatuses.isEmpty()) {
            model.addAttribute("fanoutStatuses", fanoutStatuses);
            model.addAttribute("fanoutTransportLabel", fanoutTransportLabel(config));
        }
        // In-flight chunked full loads (checkpoints exist only while a load is unfinished):
        // lets the page show chunk progress and the resume promise per table.
        addFullLoadProgress(fullLoad, model);
        model.addAttribute("scheduled", projectService.isScheduled(id));
        // "When will it actually run?" has to be visible before the time comes: a stopped
        // project and a project whose job failed to register look identical otherwise, and
        // the fire time silently passes. Null when nothing is scheduled.
        java.time.LocalDateTime nextRunAt = projectService.nextFireTime(id);
        model.addAttribute("nextRunAt", nextRunAt);
        // A fire that is still executing keeps its trigger out of Quartz's time wheel
        // (@DisallowConcurrentExecution), so the stored next-fire time stays frozen in the
        // past while every later fire is skipped. The page has to say that, or the number
        // reads as "the scheduler is late" and the operator just waits. The grace covers a
        // normal cycle that simply has not finished by the time the page renders.
        model.addAttribute("nextRunOverdue", nextRunAt != null
                && nextRunAt.isBefore(java.time.LocalDateTime.now().minusSeconds(60)));
        model.addAttribute("serverZone", java.time.ZoneId.systemDefault().getId());

        // --- capture-strategy cards (C1) ---------------------------------------------------
        // A CDC card renders only when the backend would accept that strategy for this
        // source. That test is asked of CaptureStrategyParser.supportedFor — the same call
        // the save path and the bulk-create page make — instead of re-deriving families
        // here. The second copy drifted exactly once already: YashanDB declares the ORACLE
        // family and passes the LogMiner gate, yet has no DBMS_LOGMNR (measured, see
        // docs/dm-logminer-spike.md §7), so the bulk page hides the option while this page
        // still offered a card whose probe could only fail.
        DatabaseConfig source = project.getSourceDbId() == null ? null
                : databaseConfigService.findById(project.getSourceDbId()).orElse(null);
        List<CaptureStrategy> supportedStrategies = source == null
                ? List.of()
                : CaptureStrategyParser.supportedFor(source.getType(), source.resolvedFamily());
        boolean isMysqlSource = supportedStrategies.contains(CaptureStrategy.BINLOG_CDC);
        boolean isOracleSource = supportedStrategies.contains(CaptureStrategy.LOGMINER_CDC);
        boolean isPostgresSource = supportedStrategies.contains(CaptureStrategy.PG_LOGICAL_CDC);
        boolean isSqlServerSource = supportedStrategies.contains(CaptureStrategy.SQLSERVER_CDC);
        boolean isYashanSource = supportedStrategies.contains(CaptureStrategy.YSTREAM_CDC);
        boolean isKingbaseSource = source != null
                && source.getType() == DatabaseType.KINGBASE;
        model.addAttribute("isMysqlSource", isMysqlSource);
        model.addAttribute("isOracleSource", isOracleSource);
        model.addAttribute("isPostgresSource", isPostgresSource);
        model.addAttribute("isSqlServerSource", isSqlServerSource);
        model.addAttribute("isYashanSource", isYashanSource);
        model.addAttribute("isKingbaseSource", isKingbaseSource);
        // DM's LogMiner only mines ARCHIVED files: a source update surfaces after the next
        // archive switch, which users routinely mistake for a lost change.
        model.addAttribute("isDmSource", source != null
                && source.getType() == DatabaseType.DM);

        // The worker count is clamped by the connection pools (FullLoadCapacity), so the card
        // shows what the saved value will actually run as: "受连接池上限约束" alone leaves a
        // saved 8 looking effective when the pool seats 4.
        DatabaseConfig target = project.getTargetDbId() == null ? null
                : databaseConfigService.findById(project.getTargetDbId()).orElse(null);
        // Show both pools: a one-sided override silently makes the other side the binding
        // constraint, and a single number hides which connection to widen.
        model.addAttribute("fullLoadSourcePool",
                FullLoadCapacity.poolSize(properties, source));
        model.addAttribute("fullLoadTargetPool",
                FullLoadCapacity.poolSize(properties, target));
        String metadataSharedEndpoint = metadataSharedEndpointSummary(source, target);
        int fullLoadParallelismCap = FullLoadCapacity.effectiveCap(properties, source, target);
        if (metadataSharedEndpoint != null) {
            fullLoadParallelismCap = Math.min(fullLoadParallelismCap,
                    properties.getMetadataSharedInstanceParallelismCap());
        }
        model.addAttribute("fullLoadParallelismCap", fullLoadParallelismCap);
        // Only Oracle-family dialects fold bare identifiers, and only they can honour the
        // preserve-case option; on every other target it is a no-op, so the switch is not
        // rendered there at all.
        model.addAttribute("isOracleTarget", target != null
                && target.resolvedFamily() == DatabaseType.DialectFamily.ORACLE);
        // PG-family sequence alignment is a pre-cutover helper (logical replication carries
        // rows, not sequence positions); show the action only where it is implemented.
        boolean sequenceAlignSupported = source != null && target != null
                && source.resolvedFamily() == DatabaseType.DialectFamily.POSTGRES
                && target.resolvedFamily() == DatabaseType.DialectFamily.POSTGRES;
        model.addAttribute("sequenceAlignSupported", sequenceAlignSupported);
        // The staging merge stages in the TARGET database (the COPY/CTAS/MERGE syntax is the
        // target's), so the switch is rendered by target type, not source type. Native
        // PostgreSQL, KingbaseES (PostgreSQL compatibility mode), the MySQL family, native
        // Oracle, DM8 and native SQL Server are supported.
        model.addAttribute("bulkMergeTarget", target != null
                && (target.effectiveType() == DatabaseType.POSTGRESQL
                    || target.effectiveType() == DatabaseType.KINGBASE
                    || target.resolvedFamily() == DatabaseType.DialectFamily.MYSQL
                    || target.effectiveType() == DatabaseType.ORACLE
                    || target.effectiveType() == DatabaseType.DM
                    || target.effectiveType() == DatabaseType.SQLSERVER));
        boolean bulkMergeDefault = properties.isBulkMergeBaseline()
                || (target != null && (target.effectiveType() == DatabaseType.POSTGRESQL
                    || target.effectiveType() == DatabaseType.KINGBASE));
        model.addAttribute("bulkMergeDefault", bulkMergeDefault);

        CaptureStrategy current = config.getCaptureStrategyOrDefault();
        // Decoding plugin choices belong to the SOURCE side: native PostgreSQL offers
        // test_decoding/pgoutput, KingbaseES offers test_decoding/syslogical_output. Each
        // option is rendered only for its own source family (pg-options.html).
        model.addAttribute("pgPluginSelectable", source != null
                && (source.getType() == DatabaseType.POSTGRESQL || isKingbaseSource)
                && current == CaptureStrategy.PG_LOGICAL_CDC);
        String globalPlugin = properties.getCdc().getPg().getPlugin();
        if (globalPlugin == null || globalPlugin.isBlank()) {
            globalPlugin = "auto";
        }
        globalPlugin = globalPlugin.trim().toLowerCase(java.util.Locale.ROOT);
        if (!isKingbaseSource && "syslogical_output".equalsIgnoreCase(globalPlugin)) {
            globalPlugin = "test_decoding";
        }
        model.addAttribute("pgPluginDefault", globalPlugin);
        model.addAttribute("pgStreamingDefault", properties.getCdc().getPg().isStreaming());
        model.addAttribute("pgGroupCommitDefault", properties.getCdc().getPg().isGroupCommit());
        CdcProbeResult cdcProbe = null;
        boolean cdcRecommended = false;
        CaptureStrategy recommendedStrategy = null;
        // Recommendation only pre-selects CDC for a project the user has NEVER explicitly
        // configured (raw field absent). Gating on current==POLLING is wrong: getCaptureStrategyOrDefault()
        // maps both "field absent" and "user saved POLLING" to POLLING, so a saved polling project would
        // be re-overridden back to CDC on every render (it could never stay polling).
        if ((isYashanSource || isMysqlSource || isOracleSource || isPostgresSource
                || isSqlServerSource)
                && config.getCaptureStrategy() == null && progressList.isEmpty()) {
            // A brand-new MySQL/Oracle/PG/SQLServer project that never synced: probe live
            // and preselect the CDC card when it passes. A failing probe must never block
            // rendering — same rule as B2 (a failed probe does not block saving).
            try {
                cdcProbe = liveSourceAllowed
                        ? com.qqmu.jync.util.AdvisoryProbe.run("cdc-probe",
                                () -> cdcOperationsService.probeProject(id))
                        : null;
                cdcRecommended = cdcProbe != null && cdcProbe.passed();
                if (cdcRecommended) {
                    if (isYashanSource) {
                        // The only log engine a YashanDB instance has; isOracleSource is false
                        // here because supportedFor hides LogMiner for this product.
                        recommendedStrategy = CaptureStrategy.YSTREAM_CDC;
                    } else if (isMysqlSource) {
                        recommendedStrategy = CaptureStrategy.BINLOG_CDC;
                    } else if (isOracleSource) {
                        recommendedStrategy = CaptureStrategy.LOGMINER_CDC;
                    } else if (isPostgresSource) {
                        recommendedStrategy = CaptureStrategy.PG_LOGICAL_CDC;
                    } else if (isSqlServerSource) {
                        recommendedStrategy = CaptureStrategy.SQLSERVER_CDC;
                    }
                }
            } catch (RuntimeException e) {
                log.debug("CDC probe failed for project {}; rendering without recommendation: {}",
                        id, e.toString());
            }
        }
        // An event target has no polling path at all. If a legacy row still stores a
        // polling strategy, preselect its source's log engine so the page never renders
        // with zero selected strategies; the dirty badge correctly asks for one save.
        if (project.getTargetKindOrDefault().isEventTarget()
                && (recommendedStrategy == null) && !current.isLogCdc()) {
            recommendedStrategy = supportedStrategies.stream()
                    .filter(CaptureStrategy::isLogCdc).findFirst().orElse(null);
        }
        model.addAttribute("cdcProbe", cdcProbe);
        model.addAttribute("cdcProbePassed", cdcProbe != null && cdcProbe.passed());
        model.addAttribute("cdcMissingChecks",
                cdcProbe == null ? List.of() : cdcProbe.failures());
        model.addAttribute("cdcRecommended", cdcRecommended);
        // Single source of truth for which card is checked — and for the form's
        // data-original-strategy, which the B8 confirm dialog compares against. The
        // recommendation wins over the stored value, so two cards can never both check.
        CaptureStrategy selected = recommendedStrategy != null ? recommendedStrategy : current;
        model.addAttribute("selectedStrategy", selected.name());
        // The object/option switches below are polling-only — except the index switch, which
        // the baseline honours exactly as saved and therefore stays visible. Keyed off the
        // SELECTION (including an unsaved recommendation) so the hidden ones disappear the
        // moment a CDC card is picked; app.js keeps it in sync after.
        model.addAttribute("selectedCdc", selected.isLogCdc());
        // The persisted value, deliberately distinct from selectedStrategy: a CDC card
        // pre-selected by the probe recommendation is NOT saved, and the form's baseline
        // (dirty detection + the CDC-switch confirmation) must compare against what the
        // Start button will actually run, or Start silently launches polling while the
        // CDC card looks checked.
        model.addAttribute("storedStrategy", current.name());

        // An explicit FULL_COMPARE choice skips the resolver's row cap, and even a table
        // within the cap can be heavy for a short poll interval. Say so before the first
        // cycle instead of letting the source load explain it. A snapshot read failure must
        // not take the page down — the banner is advisory.
        ProjectService.FullCompareLoadReport fullCompareLoad = null;
        if (!isRedisTarget && liveSourceAllowed) {
            try {
                fullCompareLoad = com.qqmu.jync.util.AdvisoryProbe.await(
                        fullCompareProbe, com.qqmu.jync.util.AdvisoryProbe.PAGE_TIMEOUT_MS,
                        "full-compare-load", null);
            } catch (RuntimeException e) {
                log.debug("Could not estimate FULL_COMPARE load for project {}: {}",
                        id, e.toString());
            }
        }
        model.addAttribute("fullCompareLoad", fullCompareLoad);

        // Oracle-style '||' concatenation is logical OR on MySQL-family targets: the view or
        // routine is created and only returns the wrong rows afterwards. Name the objects
        // here, where an override can still be supplied before the first run. Advisory — a
        // source that cannot answer loses the warning, not the page.
        if (!isRedisTarget && liveSourceAllowed) {
            try {
                model.addAttribute("stringConcatWarnings",
                        com.qqmu.jync.util.AdvisoryProbe.await(stringConcatProbe,
                                com.qqmu.jync.util.AdvisoryProbe.PAGE_TIMEOUT_MS,
                                "string-concat", null));
            } catch (RuntimeException e) {
                log.debug("Could not inspect '||' usage for project {}: {}", id, e.toString());
            }
        }

        // --- CDC status panel (C3) ------------------------------------------------------
        // Keyed off the STORED strategy, not selectedStrategy: a merely-recommended CDC
        // card (probe passed on a pristine POLLING project) has no position and no
        // consumer yet, so the panel would only confuse. statsFor() == null means this
        // node does not hold the consumer (other node / no lease) — the template renders
        // the not-holder state plus the persisted position, which is node-independent.
        // Liveness is NEVER read from sync_task.status: a clean stop leaves it RUNNING
        // by design (T13), so holder-ship comes from statsFor and the snapshot alone.
        boolean cdcActive = current.isLogCdc();
        model.addAttribute("cdcActive", cdcActive);
        // External baseline adoption is a strict admin-only, MySQL-binlog, single-target,
        // stopped-project operation; keep the entry point off every other page state.
        boolean externalBaselineEligible = cdcActive
                && project.getTargetKindOrDefault() == SyncTargetKind.JDBC
                && !Boolean.TRUE.equals(project.getEnabled())
                && AccessGuard.current().isAdmin()
                && (config == null
                    || ((config.getFanoutTargetDbIds() == null
                         || config.getFanoutTargetDbIds().isEmpty())
                        && (config.getFanoutKafkaTargetIds() == null
                            || config.getFanoutKafkaTargetIds().isEmpty())));
        model.addAttribute("externalBaselineEligible", externalBaselineEligible);
        model.addAttribute("externalBaselineMode", current.name());
        // Cursor priority is meaningful only for an incremental polling cycle. Full compare
        // re-reads every row and never consults a cursor column, so hiding the editor avoids
        // a setting that would silently do nothing.
        model.addAttribute("cursorPriorityApplicable",
                !cdcActive && current != CaptureStrategy.FULL_COMPARE);

        // The polling path reads by cursor column only: without an index leading with that
        // column every incremental read scans the whole source table, which is the read that
        // reaches the statement timeout on a large table. The sync log says so once; this is
        // where the operator who can add the index actually sees it. Advisory — a source
        // that cannot answer loses the hint, not the page.
        if (!cdcActive && liveSourceAllowed) {
            try {
                model.addAttribute("unindexedCursorTables",
                        com.qqmu.jync.util.AdvisoryProbe.await(cursorIndexProbe,
                                com.qqmu.jync.util.AdvisoryProbe.PAGE_TIMEOUT_MS,
                                "cursor-index", null));
            } catch (RuntimeException e) {
                log.debug("Could not inspect cursor-column indexes for project {}: {}",
                        id, e.toString());
            }
        }
        CdcPosition cdcPosition = null;
        Map<String, Object> cdcStats = null;
        if (cdcActive) {
            cdcPosition = cdcPositionStore.find(id).orElse(null);
            CdcRuntimeStats stats = cdcConsumerManager.statsFor(id);
            // snapshot() is the display contract of CdcRuntimeStats: every counter and
            // status the panel shows, already in display order (skip counters have no
            // individual getters by design).
            cdcStats = stats == null ? null : stats.snapshot();
        }
        model.addAttribute("cdcPosition", cdcPosition);
        model.addAttribute("cdcStats", cdcStats);
        model.addAttribute("cdcTxBudget", cdcActive && cdcBudgetEscalation != null
                ? cdcBudgetEscalation.statusFor(id, properties) : null);
        model.addAttribute("cdcSlotName", cdcSlotName(project, current, cdcPosition));
        model.addAttribute("cdcPgTransport", cdcPgTransport(current, config, source));
        model.addAttribute("cdcPositionAgeSeconds", positionAgeSeconds(cdcPosition));
        model.addAttribute("cdcPositionAgeLabel", positionAgeLabel(cdcPosition));
        boolean cdcBaselinePending = cdcActive
                && (cdcPosition == null || !Boolean.TRUE.equals(cdcPosition.isBaselineDone()));
        model.addAttribute("cdcBaselinePending", cdcBaselinePending);
        model.addAttribute("cdcBaselineRunning",
                cdcBaselineRunning(project, cdcPosition, cdcStats, task));
        // The co-location warning is only actionable while a heavy first load is still ahead
        // (a new/cloned project, or a CDC baseline not yet completed). Once the target is
        // populated, an already healthy shared instance does not need a permanent banner; the
        // parallelism cap stays in place for any later manual full reload/rebaseline.
        Object tableStatusesAttr = model.getAttribute("tableStatuses");
        boolean hasTableStatuses = tableStatusesAttr instanceof java.util.Collection<?> statuses
                && !statuses.isEmpty();
        boolean allTablesCompleted = hasTableStatuses
                && Boolean.TRUE.equals(model.getAttribute("fullLoadAllDone"));
        boolean initialFullLoadPending = cdcActive
                ? cdcBaselinePending
                : config.isSyncData() && !config.hasNoSyncObjects()
                        && !allTablesCompleted
                        && (hasTableStatuses || progressList.isEmpty() || !fullLoad.isEmpty()
                                || progressList.stream().anyMatch(p ->
                                        !Boolean.TRUE.equals(p.getInitialLoadDone())));
        if (liveSourceAllowed && initialFullLoadPending && metadataSharedEndpoint != null) {
            model.addAttribute("metadataSharedEndpoint", metadataSharedEndpoint);
            model.addAttribute("metadataSharedParallelismCap",
                    properties.getMetadataSharedInstanceParallelismCap());
        }
        addCdcAdvisories(model, project, current, target);
        // Mirrors CdcOperationsService.baselineInProgress: a position row without an anchor
        // is not a running baseline, so the rebuild button must stay enabled for it.
        model.addAttribute("cdcBaselineAnchored", cdcPosition != null
                && com.qqmu.jync.service.cdc.CdcBaselineService.hasAnchor(cdcPosition));
        model.addAttribute("externalScopeBackfillEligible",
                externalScopeBackfillEligible(project, cdcPosition));

        if (!liveSourceAllowed) {
            // Not a fault: this account may not edit the project, so the page never dials
            // the live source. Say that, not "check the connection" — the template's
            // sourceObjects consumers are all null-safe.
            model.addAttribute("sourceWarning", "msg.source.objects.restricted");
            return "project-detail";
        }
        try {
            // The picker is core content, so it keeps a longer budget than the advisory
            // hints. It was started as soon as the page was authorized, so the other probes
            // and the model assembly ran while it was in flight.
            ProjectService.SourceObjects objects = com.qqmu.jync.util.AdvisoryProbe.await(
                    sourceObjectsProbe, 5_000L, "source-objects",
                    e -> log.warn("Could not list source objects for project {}: {}",
                            id, e.getMessage(), e));
            if (objects != null) {
                model.addAttribute("sourceObjects", objects);
            } else {
                model.addAttribute("sourceWarning", "msg.source.objects.unavailable");
            }
        } catch (RuntimeException e) {
            // Keep the raw detail (SQL/connection internals) server-side; the page only ever sees
            // this bundle key, which the template already knows how to resolve.
            log.warn("Could not list source objects for project {}: {}", id, e.getMessage(), e);
            model.addAttribute("sourceWarning", "msg.source.objects.unavailable");
        }
        return "project-detail";
    }

    /**
     * Lightweight CDC-panel fragment for the detail page's 5s auto-refresh (app.js
     * bindCdcRefresh). Deliberately NOT {@link #detail}: the full page model re-runs
     * {@code listSourceObjects} against the LIVE source database (and, for a pristine
     * MySQL project, the readiness probe) on every request — up to ~15s per cycle on a
     * slow source, once per open tab every 5 seconds. This handler builds only what
     * {@code project-detail/cdc-status :: cdc-card} reads: the persisted position plus this node's
     * runtime stats snapshot (both cheap, in-memory/metadata-store reads; the card's
     * unsupported-table badges come from the stats snapshot, never from a live listing).
     *
     * <p>Authorization is identical to the detail page: a GET under /projects/**,
     * authenticated for both roles, no state mutated. A session expiry therefore answers
     * with the login redirect exactly like the detail URL would.
     *
     * <p>When the project is gone or has been switched away from BINLOG_CDC, cdcActive
     * stays false and the fragment renders EMPTY; the browser-side refresh treats a
     * missing #cdc-card as "reload the page" and lets the full detail route (or the login
     * redirect) show the real state.
     */
    /** Sets or clears this project's incremental parallel row threshold without a restart. */
    @PostMapping("/{id}/progress/parallel-threshold")
    public String saveParallelThreshold(@PathVariable Long id,
                                        @RequestParam(required = false) String minRows,
                                        RedirectAttributes flash) {
        try {
            Integer value = null;
            if (minRows != null && !minRows.isBlank()) {
                try {
                    value = Integer.parseInt(minRows.trim());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("error.project.parallelThreshold.range");
                }
            }
            projectService.updateParallelThreshold(id, value, AccessGuard.current());
            flash.addFlashAttribute("message", value == null
                    ? "msg.project.parallelThreshold.reset"
                    : "msg.project.parallelThreshold.saved");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.project.parallelThreshold.range" : e.getMessage());
        }
        return "redirect:/projects/" + id;
    }

    /** Parsed config cache for polling fragments; keyed by project id + updatedAt. */
    private record CachedProjectConfig(java.time.Instant updatedAt,
                                       com.qqmu.jync.dto.SyncConfig config) {
    }

    private final java.util.Map<Long, CachedProjectConfig> fragmentConfigCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    private com.qqmu.jync.dto.SyncConfig loadConfigCached(Project project) {
        if (project == null) {
            return null;
        }
        Long id = project.getId();
        java.time.Instant updatedAt = project.getUpdatedAt();
        if (id != null && updatedAt != null) {
            CachedProjectConfig cached = fragmentConfigCache.get(id);
            if (cached != null && updatedAt.equals(cached.updatedAt())) {
                return cached.config();
            }
        }
        com.qqmu.jync.dto.SyncConfig config = projectService.loadConfig(project);
        if (id != null && updatedAt != null) {
            if (fragmentConfigCache.size() >= 256) {
                fragmentConfigCache.clear();
            }
            fragmentConfigCache.put(id, new CachedProjectConfig(updatedAt, config));
        }
        return config;
    }

    @GetMapping("/{id}/full-load-card")
    public String fullLoadCardFragment(@PathVariable Long id, Model model) {
        Project project = projectService.findById(id).orElse(null);
        if (project == null) {
            // The browser treats a missing #full-load-card as "reload"; rendering the normal
            // fragment here would dereference project.id and turn a deleted project into a
            // 500 that the poller keeps retrying.
            return "project-detail/full-load-progress :: missing";
        }
        SyncConfig config = loadConfigCached(project);
        Map<String, ProjectService.FullLoadProgress> fullLoad = filterFullLoadToSelection(
                projectService.findFullLoadProgress(id), config);
        model.addAttribute("project", project);
        model.addAttribute("statusFragmentData", true);
        addTableStatuses(project, config, fullLoad, model);
        model.addAttribute("incrementalPaths", IncrementalPathStats.snapshot(id));
        addFullLoadProgress(fullLoad, model);
        return "project-detail/full-load-progress :: data";
    }

    /**
     * Selected-table statuses (including tables that have not started yet) plus the four
     * counters the summary badge needs. Shared by the detail page and the 2-second
     * full-load fragment so both always describe the same table list.
     */
    private void addTableStatuses(Project project, SyncConfig config,
                                  Map<String, ProjectService.FullLoadProgress> fullLoad,
                                  Model model) {
        // The caller already holds the project: passing its scalars avoids a second
        // sync_config LOB read on every 2–5 second poll of the fragment.
        List<ProjectService.TableSyncStatus> tableStatuses =
                projectService.findTableSyncStatuses(
                        project == null ? null : project.getId(), config, fullLoad,
                        project != null && Boolean.TRUE.equals(project.getEnabled()),
                        project == null ? null : project.getTargetDbId());
        if (tableStatuses == null) {
            return;
        }
        model.addAttribute("tableStatuses", tableStatuses);
        // One pass for every counter: the full-load fragment runs this every 2 seconds, and
        // a dozen separate stream passes over a project with thousands of tables is pure
        // CPU while the load is running.
        long completed = 0;
        long inProgress = 0;
        long queued = 0;
        long incomplete = 0;
        long notStarted = 0;
        long incRunning = 0;
        long incPaused = 0;
        long incError = 0;
        long incNotStarted = 0;
        long incLimited = 0;
        long incWaiting = 0;
        boolean allDone = !tableStatuses.isEmpty();
        String inProgressName = null;
        for (ProjectService.TableSyncStatus status : tableStatuses) {
            switch (status.state()) {
                case COMPLETED -> completed++;
                case IN_PROGRESS -> {
                    if (status.queued()) {
                        queued++;
                    } else {
                        inProgress++;
                        if (inProgressName == null) {
                            inProgressName = status.name();
                        }
                    }
                }
                case INCOMPLETE -> incomplete++;
                case NOT_STARTED -> notStarted++;
            }
            if (status.state() != ProjectService.SyncState.COMPLETED
                    || status.fullLoadPercent() == null
                    || status.fullLoadPercent() != 100) {
                allDone = false;
            }
            switch (status.incremental()) {
                case RUNNING -> incRunning++;
                case PAUSED -> incPaused++;
                case ERROR -> incError++;
                case NOT_STARTED -> incNotStarted++;
                case LIMITED -> incLimited++;
                case WAITING -> incWaiting++;
            }
        }
        // Every visible value being exactly 100% makes the column constant noise; only keep
        // it when at least one row still has something to say (a live or partial load).
        model.addAttribute("fullLoadAllDone", allDone);
        model.addAttribute("tableStatusCompleted", completed);
        model.addAttribute("tableStatusInProgress", inProgress);
        model.addAttribute("tableStatusQueued", queued);
        model.addAttribute("tableStatusIncomplete", incomplete);
        model.addAttribute("tableStatusNotStarted", notStarted);
        model.addAttribute("tableStatusIncRunning", incRunning);
        model.addAttribute("tableStatusIncPaused", incPaused);
        model.addAttribute("tableStatusIncError", incError);
        model.addAttribute("tableStatusIncNotStarted", incNotStarted);
        model.addAttribute("tableStatusIncLimited", incLimited);
        model.addAttribute("tableStatusIncWaiting", incWaiting);
        // Before the first chunk checkpoint there is no full-load row to point at; the
        // progress row created when the table's work started is the best current-table hint.
        model.addAttribute("tableStatusInProgressName", inProgressName);
    }

    /**
     * Checkpoint-derived detail for the progress summary: rows copied, last update, stale
     * flag and the current table. Table counts come from {@link #addTableStatuses}, which
     * still knows about completed tables after the last checkpoint disappears.
     */
    private void addFullLoadProgress(Map<String, ProjectService.FullLoadProgress> fullLoadProgress,
                                     Model model) {
        // The panel says "当前表 <name> 已写入行数 <rows>": both values must describe the SAME
        // table. Summing every unfinished load here made a project with a second table's
        // leftover checkpoints show a total next to one table's name, disagreeing with that
        // table's own row in the list.
        Map.Entry<String, ProjectService.FullLoadProgress> current =
                fullLoadProgress.entrySet().stream()
                        .filter(entry -> entry.getValue().getLastUpdatedAt() != null)
                        .max(java.util.Comparator.comparing(
                                entry -> entry.getValue().getLastUpdatedAt()))
                        .orElse(null);
        java.time.Instant fullLoadUpdatedAt =
                current == null ? null : current.getValue().getLastUpdatedAt();
        model.addAttribute("fullLoadTableCount", fullLoadProgress.size());
        model.addAttribute("fullLoadRows",
                current == null ? 0L : current.getValue().getRowsCopied());
        model.addAttribute("fullLoadUpdatedAt", fullLoadUpdatedAt);
        model.addAttribute("fullLoadStale", fullLoadUpdatedAt != null
                && fullLoadUpdatedAt.isBefore(java.time.Instant.now().minusSeconds(600)));
        model.addAttribute("fullLoadCurrentTable", current == null ? null : current.getKey());
    }

    /**
     * Checkpoints of tables the project no longer selects are historical leftovers: they must
     * not inflate the full-load summary or keep the 「全量进度」 column visible. A legacy
     * project without an explicit selection ("all") has no list to filter by and keeps every
     * entry; an explicitly empty selection keeps none.
     */
    private static Map<String, ProjectService.FullLoadProgress> filterFullLoadToSelection(
            Map<String, ProjectService.FullLoadProgress> fullLoad, SyncConfig config) {
        if (config == null || config.getTables() == null || config.getTables().isEmpty()) {
            return config != null && config.isObjectSelectionExplicit()
                    ? Map.of() : fullLoad;
        }
        Set<String> selected = new LinkedHashSet<>();
        for (String table : config.getTables()) {
            if (table != null) {
                selected.add(table.toUpperCase(Locale.ROOT));
            }
        }
        Map<String, ProjectService.FullLoadProgress> filtered = new LinkedHashMap<>();
        fullLoad.forEach((table, progress) -> {
            if (table != null && selected.contains(table.toUpperCase(Locale.ROOT))) {
                filtered.put(table, progress);
            }
        });
        return filtered;
    }

    /** Polled by the detail page so per-target positions and spool backlog stay live. */
    @GetMapping("/{id}/fanout-status")
    public String fanoutStatusFragment(@PathVariable Long id, Model model) {
        Project project = projectService.findById(id).orElse(null);
        if (project == null) {
            return "project-detail/fanout-card :: rows";
        }
        SyncConfig config = loadConfigCached(project);
        model.addAttribute("fanoutStatuses", buildFanoutStatuses(id, project, config));
        return "project-detail/fanout-card :: rows";
    }

    private List<Map<String, Object>> buildFanoutStatuses(Long projectId, Project project,
                                                          SyncConfig config) {
        boolean hasDb = config != null && config.getFanoutTargetDbIds() != null
                && !config.getFanoutTargetDbIds().isEmpty();
        boolean hasKafka = config != null && config.getFanoutKafkaTargetIds() != null
                && !config.getFanoutKafkaTargetIds().isEmpty();
        if (fanoutPositionStore == null || !(hasDb || hasKafka)) {
            return List.of();
        }
        List<Long> ids = new ArrayList<>();
        if (project.getTargetDbId() != null) {
            ids.add(project.getTargetDbId());
        }
        if (hasDb) {
            ids.addAll(config.getFanoutTargetDbIds());
        }
        if (hasKafka) {
            for (Long kafkaId : config.getFanoutKafkaTargetIds()) {
                if (kafkaId != null) {
                    // Negative key, matching FanoutRuntimeFactory / the position rows.
                    ids.add(-kafkaId);
                }
            }
        }
        String transport = config.getFanoutTransport();
        if (transport == null || transport.isBlank()) {
            transport = properties.getFanout().getTransport().name();
        }
        // One bounded query per kind (connections, Kafka targets) and one for the positions,
        // not a full table scan plus one lookup per target: the card polls every five seconds
        // even with twenty targets.
        List<Long> dbIds = ids.stream().filter(id -> id > 0).distinct().toList();
        List<Long> kafkaIds = ids.stream().filter(id -> id < 0).map(id -> -id).distinct().toList();
        java.util.Map<Long, DatabaseConfig> configs = databaseConfigService.findAllById(dbIds)
                .stream()
                .collect(java.util.stream.Collectors.toMap(DatabaseConfig::getId,
                        java.util.function.Function.identity(), (a, b) -> a));
        java.util.Map<Long, com.qqmu.jync.model.KafkaTarget> kafkaTargets =
                kafkaTargetService == null ? java.util.Map.of()
                        : kafkaTargetService.findAllByIds(kafkaIds).stream()
                                .collect(java.util.stream.Collectors.toMap(
                                        com.qqmu.jync.model.KafkaTarget::getId,
                                        java.util.function.Function.identity(), (a, b) -> a));
        java.util.Map<Long, com.qqmu.jync.model.FanoutPosition> positions =
                fanoutPositionStore.list(projectId).stream()
                        .collect(java.util.stream.Collectors.toMap(
                                com.qqmu.jync.model.FanoutPosition::getTargetDbId,
                                java.util.function.Function.identity(), (a, b) -> a));
        List<Map<String, Object>> statuses = new ArrayList<>();
        for (Long targetId : ids) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("targetId", targetId);
            row.put("transport", transport);
            DatabaseConfig target = targetId < 0 ? null : configs.get(targetId);
            com.qqmu.jync.model.KafkaTarget kafka = targetId < 0
                    ? kafkaTargets.get(-targetId) : null;
            row.put("name", kafka != null ? kafka.getName()
                    : (target == null ? "#" + targetId : target.getName()));
            row.put("type", kafka != null
                    ? (kafka.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ
                            ? "ROCKETMQ" : "KAFKA")
                    : (target == null || target.getType() == null
                            ? null : target.getType().name()));
            String endpoint = kafka != null ? kafka.getBootstrapServers()
                    : (target == null ? null : target.getHost() + ":" + target.getPort());
            if (endpoint != null && maskEndpoints()) {
                endpoint = kafka != null
                        ? com.qqmu.jync.util.ConnectionMask.bootstrapServers(endpoint)
                        : com.qqmu.jync.util.ConnectionMask.address(
                                target.getHost(), target.getPort());
            }
            row.put("endpoint", endpoint);
            row.put("primary", targetId > 0
                    && java.util.Objects.equals(targetId, project.getTargetDbId()));
            row.put("ageSeconds", null);
            row.put("lsn", null);
            row.put("scn", null);
            com.qqmu.jync.model.FanoutPosition position = positions.get(targetId);
            if (position != null) {
                row.put("file", position.getBinlogFile());
                row.put("pos", position.getBinlogPos());
                // Non-binlog engines resume by LSN/SCN; show the token they actually use
                // instead of pretending every fan-out source is MySQL.
                row.put("lsn", position.getLsn());
                row.put("scn", position.getScn());
                if (position.getUpdatedAt() != null) {
                    row.put("ageSeconds", Math.max(0L,
                            java.time.Duration.between(position.getUpdatedAt(),
                                    java.time.Instant.now()).getSeconds()));
                }
            } else {
                row.put("file", null);
            }
            java.nio.file.Path spool = java.nio.file.Path.of("data", "fanout",
                    String.valueOf(projectId), targetId + ".log");
            try {
                long spoolBytes = java.nio.file.Files.exists(spool)
                        ? java.nio.file.Files.size(spool) : 0L;
                row.put("spoolBytes", spoolBytes);
                row.put("spoolText", com.qqmu.jync.util.SizeFormat.bytes(spoolBytes));
            } catch (java.io.IOException e) {
                row.put("spoolBytes", 0L);
                row.put("spoolText", com.qqmu.jync.util.SizeFormat.bytes(0L));
            }
            statuses.add(row);
        }
        attachWorkerStates(projectId, statuses);
        return statuses;
    }

    /**
     * Adds the live worker state of this node (alive / last error / applied transactions).
     * On another node the registry has no runtime and the DB position is all the page can
     * show — the same split the single-target CDC card already has.
     */
    private void attachWorkerStates(Long projectId, List<Map<String, Object>> statuses) {
        // The keys must exist even when this node runs no runtime: Thymeleaf's map lookup
        // throws on a missing key, which would 500 the whole status fragment.
        for (Map<String, Object> row : statuses) {
            row.put("workerAlive", null);
            row.put("workerError", null);
            row.put("appliedTransactions", null);
        }
        com.qqmu.jync.service.fanout.FanoutRuntime runtime =
                fanoutRuntimes == null ? null : fanoutRuntimes.get(projectId);
        if (runtime == null) {
            return;
        }
        Map<Long, com.qqmu.jync.service.fanout.FanoutRuntime.TargetState> live =
                new java.util.HashMap<>();
        try {
            for (com.qqmu.jync.service.fanout.FanoutRuntime.TargetState state
                    : runtime.workerStates()) {
                live.put(state.targetDbId(), state);
            }
        } catch (RuntimeException e) {
            // A runtime closing between the registry lookup and this read must not turn the
            // status fragment into a 500; the DB-backed columns still render.
            return;
        }
        for (Map<String, Object> row : statuses) {
            com.qqmu.jync.service.fanout.FanoutRuntime.TargetState state =
                    live.get((Long) row.get("targetId"));
            if (state != null) {
                row.put("workerAlive", state.alive());
                row.put("workerError", state.lastError());
                row.put("appliedTransactions", state.appliedTransactions());
            }
        }
    }

    private boolean externalScopeBackfillEligible(Project project, CdcPosition position) {
        return project != null && !Boolean.TRUE.equals(project.getEnabled())
                && position != null && Boolean.TRUE.equals(position.isBaselineDone())
                && !position.hasExternalBaseline()
                && cdcOperationsService.hasLegacyExternalBaselineEvidence(project.getId());
    }

    /**
     * The PostgreSQL logical replication slot name for this project, shown in the CDC card
     * so an operator can inspect or drop it on the source without guessing. A project that
     * is not a PG logical CDC task has no slot; an invalid configured prefix also leaves the
     * field empty rather than breaking the page. When a baseline recorded the slot actually
     * used (a slot-prefix change afterwards keeps it), that recorded name wins over today's
     * configured prefix.
     */
    private String cdcSlotName(Project project, CaptureStrategy strategy, CdcPosition position) {
        if (project == null || strategy != CaptureStrategy.PG_LOGICAL_CDC) {
            return null;
        }
        if (position != null && position.getPgSlotName() != null
                && !position.getPgSlotName().isBlank()) {
            return position.getPgSlotName();
        }
        try {
            return PgLogicalCdcConsumer.slotName(project.getId(), properties);
        } catch (RuntimeException e) {
            log.debug("Could not compute the PG replication slot name for project {}: {}",
                    project.getId(), e.toString());
            return null;
        }
    }

    /**
     * The transport the PG logical CDC card reports when no consumer runs on this node:
     * streaming for an explicit streaming plugin, pull for explicit test_decoding or
     * disabled streaming, and "auto"/"auto-kingbase" while the inherited plugin still has
     * to be resolved (the running consumer replaces it with its actual resolved transport);
     * the two auto values let the card name the right preferred plugin. KingbaseES mirrors
     * its own plugin set (syslogical_output / test_decoding) and the separate
     * kingbase-streaming switch. Null for other strategies.
     */
    private String cdcPgTransport(CaptureStrategy strategy, SyncConfig config,
                                  DatabaseConfig source) {
        if (strategy != CaptureStrategy.PG_LOGICAL_CDC) {
            return null;
        }
        Boolean override = config == null ? null : config.getPgStreaming();
        boolean streaming = override != null
                ? override : properties.getCdc().getPg().isStreaming();
        if (source != null && source.getType() == DatabaseType.KINGBASE) {
            // PgLogicalCdcConsumer's Kingbase branch ignores the global PG plugin default
            // when the project inherits: it probes syslogical_output and falls back to
            // test_decoding. Respect the separate kingbase-streaming switch as well.
            if (!streaming || !properties.getCdc().getPg().isKingbaseStreaming()) {
                return "polling";
            }
            String projectPlugin = config == null ? null : config.getPgPlugin();
            if (projectPlugin == null || projectPlugin.isBlank()) {
                return "auto-kingbase";
            }
            return "syslogical_output".equalsIgnoreCase(projectPlugin.trim())
                    ? "streaming" : "polling";
        }
        String plugin = config == null ? null : config.getPgPlugin();
        if (plugin == null || plugin.isBlank()) {
            plugin = properties.getCdc().getPg().getPlugin();
        }
        // Mirror PgLogicalCdcConsumer's capability gate for the remaining PG-family forks
        // (openGauss/GaussDB and other non-native presets): no pgoutput, so pull only.
        boolean pgOutputCapable = source == null
                || source.getType() == DatabaseType.POSTGRESQL
                || source.getType() == DatabaseType.CUSTOM;
        if (!pgOutputCapable) {
            return "polling";
        }
        boolean autoPlugin = plugin == null || plugin.isBlank()
                || "auto".equalsIgnoreCase(plugin);
        if (!streaming) {
            return "polling";
        }
        if (autoPlugin) {
            // The plugin default resolves at runtime (existing slot wins; fresh slots
            // probe pgoutput then test_decoding), so the stopped-project card must not
            // claim streaming until the consumer reports its effective transport.
            return "auto";
        }
        return "pgoutput".equalsIgnoreCase(plugin) ? "streaming" : "polling";
    }

    /** Age of the persisted position, including when the consumer lives on another node. */
    private static Long positionAgeSeconds(CdcPosition position) {
        if (position == null || position.getUpdatedAt() == null) {
            return null;
        }
        return Math.max(0L, java.time.Duration.between(
                position.getUpdatedAt(), java.time.Instant.now()).getSeconds());
    }

    private static String positionAgeLabel(CdcPosition position) {
        Long seconds = positionAgeSeconds(position);
        return seconds == null ? null
                : com.qqmu.jync.util.DurationFormat.format(seconds * 1000L);
    }

    /**
     * Whether a baseline is actually running or owned by another live node. A disabled task,
     * a parked ERROR task, or an enabled task with no local consumer/licence has no baseline
     * progress to show even when the persisted position still says baselineDone=false.
     */
    private static boolean cdcBaselineRunning(Project project, CdcPosition position,
                                              Map<String, Object> stats, SyncTask task) {
        if (project == null || !Boolean.TRUE.equals(project.getEnabled())
                || (position != null && Boolean.TRUE.equals(position.isBaselineDone()))) {
            return false;
        }
        if (task != null && task.getStatus() == com.qqmu.jync.model.TaskStatus.ERROR) {
            return false;
        }
        if (stats != null) {
            return true;
        }
        if (task == null || task.getLockOwner() == null) {
            return false;
        }
        return task.getLockExpiresAt() == null
                || task.getLockExpiresAt().isAfter(java.time.Instant.now());
    }

    @GetMapping("/{id}/cdc-card")
    public String cdcCardFragment(@PathVariable Long id, Model model) {
        boolean cdcActive = false;
        CdcPosition cdcPosition = null;
        Map<String, Object> cdcStats = null;
        var maybeProject = projectService.findById(id);
        if (maybeProject.isPresent()) {
            Project project = maybeProject.get();
            // The card's data-refresh-url is built from the project id; keep the fragment
            // self-contained so the browser can keep polling after adopting fresh markup.
            model.addAttribute("project", project);
            SyncConfig pgConfig = loadConfigCached(project);
            CaptureStrategy strategy = pgConfig.getCaptureStrategyOrDefault();
            cdcActive = strategy.isLogCdc();
            if (cdcActive) {
                cdcPosition = cdcPositionStore.find(id).orElse(null);
                CdcRuntimeStats stats = cdcConsumerManager.statsFor(id);
                cdcStats = stats == null ? null : stats.snapshot();
            }
            model.addAttribute("cdcSlotName", cdcSlotName(project, strategy, cdcPosition));
            model.addAttribute("task", projectService.findTask(id).orElse(null));
            // The fragment runs every 5 seconds: only PG projects need the source row
            // (to tell native PostgreSQL from PG-family forks); skip the lookup otherwise.
            DatabaseConfig source = strategy == CaptureStrategy.PG_LOGICAL_CDC
                    && project.getSourceDbId() != null
                    ? databaseConfigService.findById(project.getSourceDbId()).orElse(null)
                    : null;
            model.addAttribute("cdcPgTransport", cdcPgTransport(strategy, pgConfig, source));
        }
        model.addAttribute("cdcActive", cdcActive);
        model.addAttribute("cdcPosition", cdcPosition);
        model.addAttribute("cdcStats", cdcStats);
        model.addAttribute("cdcTxBudget", cdcActive && cdcBudgetEscalation != null
                ? cdcBudgetEscalation.statusFor(id, properties) : null);
        model.addAttribute("cdcPositionAgeSeconds", positionAgeSeconds(cdcPosition));
        model.addAttribute("cdcPositionAgeLabel", positionAgeLabel(cdcPosition));
        boolean fragmentBaselinePending = cdcActive
                && (cdcPosition == null || !Boolean.TRUE.equals(cdcPosition.isBaselineDone()));
        model.addAttribute("cdcBaselinePending", fragmentBaselinePending);
        model.addAttribute("cdcBaselineRunning",
                cdcBaselineRunning(maybeProject.orElse(null), cdcPosition,
                        cdcStats, maybeProject.isPresent()
                                ? projectService.findTask(id).orElse(null) : null));
        model.addAttribute("externalScopeBackfillEligible",
                externalScopeBackfillEligible(maybeProject.orElse(null), cdcPosition));
        return "project-detail/cdc-status :: cdc-card";
    }

    /**
     * Live fragment for the message-queue target card. The poller swaps only the consumer and
     * sent rows (stable ids), so the health badge's one-shot probe — bound to the cells present
     * at page load — survives every refresh; before this endpoint the card's counters froze at
     * the last full page render while the CDC card next to it kept ticking.
     */
    @GetMapping("/{id}/mq-card")
    public String mqCardFragment(@PathVariable Long id, Model model) {
        Project project = projectService.findById(id).orElse(null);
        boolean isKafkaTarget = project != null
                && project.getTargetKindOrDefault() == SyncTargetKind.KAFKA;
        model.addAttribute("project", project);
        model.addAttribute("isKafkaTarget", isKafkaTarget);
        com.qqmu.jync.model.KafkaTarget cardKafka = isKafkaTarget
                && project.getTargetKafkaId() != null && kafkaTargetService != null
                ? kafkaTargetService.find(project.getTargetKafkaId()).orElse(null) : null;
        model.addAttribute("kafkaTarget", cardKafka);
        model.addAttribute("kafkaTargetBootstrap", cardKafka == null ? null
                : (maskEndpoints() ? com.qqmu.jync.util.ConnectionMask.bootstrapServers(
                        cardKafka.getBootstrapServers())
                        : cardKafka.getBootstrapServers()));
        CdcRuntimeStats stats = isKafkaTarget ? cdcConsumerManager.statsFor(id) : null;
        model.addAttribute("cdcStats", stats == null ? null : stats.snapshot());
        boolean cdcBaselinePending = false;
        if (isKafkaTarget) {
            SyncConfig mqConfig = loadConfigCached(project);
            if (mqConfig != null && mqConfig.getCaptureStrategyOrDefault().isLogCdc()) {
                var position = cdcPositionStore.find(id).orElse(null);
                cdcBaselinePending = position == null
                        || !Boolean.TRUE.equals(position.isBaselineDone());
            }
        }
        model.addAttribute("cdcBaselinePending", cdcBaselinePending);
        return "project-detail/mq-target :: mq-card";
    }

    /** Header value that routes a save to the JSON answer instead of the PRG redirect. */
    static final String AJAX_SAVE_HEADER = "X-Jync-Ajax=1";

    /**
     * Saves the object selection and sync options (plain form POST).
     *
     * <p>The detail page has a background twin, {@link #saveConfigAjax}; both run
     * {@link #applyConfig}, so the two entry points cannot drift apart field by field.
     * This variant keeps the PRG redirect and flash banner for clients without JavaScript
     * and for direct posts.
     */
    @PostMapping("/{id}/config")
    public String saveConfig(@PathVariable Long id, @ModelAttribute SyncConfigForm form,
                            RedirectAttributes flash) {
        ConfigSaveOutcome outcome = applyConfig(id, form);
        if (outcome.error() != null) {
            flash.addFlashAttribute("error", outcome.error());
        }
        if (outcome.message() != null) {
            flash.addFlashAttribute("message", outcome.message());
        }
        return "redirect:/projects/" + id;
    }

    /**
     * Background save for the detail page: JSON instead of a redirect.
     *
     * <p>A window reload after saving re-runs {@code listSourceObjects} against the live
     * source (thousands of tables on a large schema), discards the scroll position, and
     * re-renders a page the user did not leave. The answer carries what the page cannot
     * infer locally: the localized result, whether start/sync-now have work
     * ({@code noSyncWork}), and whether the page must re-render anyway because the capture
     * strategy moved the CDC panel on or off it ({@code reload}).
     */
    @PostMapping(value = "/{id}/config", headers = AJAX_SAVE_HEADER)
    @ResponseBody
    public ResponseEntity<Map<String, Object>> saveConfigAjax(
            @PathVariable Long id, @ModelAttribute SyncConfigForm form) {
        ConfigSaveOutcome outcome;
        try {
            outcome = applyConfig(id, form);
        } catch (org.springframework.security.access.AccessDeniedException e) {
            // The AJAX caller cannot read the HTML redirect the security filter would send;
            // answer in the shape it parses so the page shows "permission denied" instead
            // of a generic network error.
            String key = e.getMessage();
            return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of(
                    "ok", false,
                    "message", localize(key == null || key.isBlank()
                            ? "error.accessDenied" : key),
                    "reload", false));
        } catch (RuntimeException e) {
            log.warn("Background config save for project {} failed: {}", id, e.toString());
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(Map.of(
                    "ok", false, "message", localize("error.unexpected"), "reload", false));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", outcome.error() == null);
        String key = outcome.error() != null ? outcome.error() : outcome.message();
        if (key != null) {
            body.put("message", localize(key));
        }
        body.put("reload", outcome.reload());
        if (outcome.noSyncWork() != null) {
            body.put("noSyncWork", outcome.noSyncWork());
        }
        return ResponseEntity
                .status(outcome.error() == null ? HttpStatus.OK : HttpStatus.BAD_REQUEST)
                .body(body);
    }

    /** What one save produced, before it becomes a redirect or a JSON body. */
    private record ConfigSaveOutcome(String error, String message, boolean reload,
                                     String noSyncWork) {
        static ConfigSaveOutcome error(String key) {
            return new ConfigSaveOutcome(key, null, false, null);
        }
    }

    /**
     * Applies a submitted configuration. Shared by the form and AJAX mappings, it returns
     * i18n keys rather than writing flash attributes so neither caller has to guess.
     */
    private ConfigSaveOutcome applyConfig(Long id, SyncConfigForm form) {
        try {
            var project = projectService.findById(id)
                    .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
            AccessGuard.current().requireEditable(project.getOwnerUsername());
            // 运行中的项目不允许改配置:改完要下次启动才生效,运行中改完看不到反馈。
            // 前端 fieldset 已经 disabled,这层是防直接 POST 的兜底。
            if (Boolean.TRUE.equals(project.getEnabled())) {
                return ConfigSaveOutcome.error("error.project.stop.before.config");
            }
            SyncConfig config = projectService.loadConfig(project);
            if (project.getSourceKindOrDefault()
                    != com.qqmu.jync.model.SyncSourceKind.JDBC) {
                // The focused MQ-source page submits only its topic/group/offset fields;
                // passing them through the database/CDC mapping below would re-default
                // unrelated settings the page never rendered.
                config.setKafkaSourceTopic(trimToNull(form.getKafkaSourceTopic()));
                config.setKafkaSourceConsumerGroup(
                        trimToNull(form.getKafkaSourceConsumerGroup()));
                String reset = trimToNull(form.getKafkaSourceOffsetReset());
                config.setKafkaSourceOffsetReset(reset == null ? null
                        : reset.toUpperCase(java.util.Locale.ROOT));
                config.setKafkaSourceTags(trimToNull(form.getKafkaSourceTags()));
                if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
                    String invalidProjection = applyRedisProjection(form, config, project.getId());
                    if (invalidProjection != null) {
                        return ConfigSaveOutcome.error(invalidProjection);
                    }
                }
                projectService.saveConfig(id, config, null, AccessGuard.current());
                return new ConfigSaveOutcome(null, "msg.config.saved", false,
                        noSyncWorkMessage(project, config));
            }

            // The strategy radio is normalized up front: an unknown value is flagged and
            // dropped (the stored strategy stays), but must not fail the rest of the form.
            String captureStrategy = form.getCaptureStrategy();
            String strategyParam = null;
            String strategyError = null;
            if (captureStrategy != null && !captureStrategy.isBlank()) {
                try {
                    strategyParam = CaptureStrategy.valueOf(captureStrategy.trim()).name();
                } catch (IllegalArgumentException e) {
                    strategyError = "error.project.strategy.invalid";
                }
            }

            List<String> tables = form.getTables();
            List<String> views = form.getViews();
            List<String> procedures = form.getProcedures();
            // Object selection. An empty submission is ambiguous, so the form tells us which
            // reading it is:
            //  - flag present: the pickers were rendered and this is the user's full choice.
            //    An empty list means "sync none of this kind" — a legitimate no-op, not an error.
            //  - flag absent: the source listing failed, or an old/direct client posted. An
            //    empty payload then carries NO selection information, so the stored sets are
            //    kept instead of being silently wiped to "sync nothing".
            if (form.isObjectSelectionExplicit()) {
                config.setTables(tables == null ? new LinkedHashSet<>() : new LinkedHashSet<>(tables));
                config.setViews(views == null ? new LinkedHashSet<>() : new LinkedHashSet<>(views));
                config.setProcedures(procedures == null ? new LinkedHashSet<>()
                        : new LinkedHashSet<>(procedures));
                config.setObjectSelectionExplicit(true);
            } else if ((tables != null && !tables.isEmpty())
                    || (views != null && !views.isEmpty())
                    || (procedures != null && !procedures.isEmpty())) {
                // Legacy payload: names present, flag missing. Store it with the old reading.
                config.setTables(tables == null ? new LinkedHashSet<>() : new LinkedHashSet<>(tables));
                config.setViews(views == null ? new LinkedHashSet<>() : new LinkedHashSet<>(views));
                config.setProcedures(procedures == null ? new LinkedHashSet<>()
                        : new LinkedHashSet<>(procedures));
            }
            // 表名映射:只有面板真的渲染了这些行才按提交内容整体替换。字段缺席有两种
            // 来源——源库列举失败/旧客户端提交,此时不能把已存映射清空;面板渲染了但
            // 所有行都没勾选,此时 mappingSource 同样缺席(未勾选行不提交映射),而
            // 提交的映射仍是完整事实,已存映射必须一起清掉。
            List<String> mappingSource = form.getMappingSource();
            if (mappingSource != null || form.isObjectSelectionExplicit()) {
                config.setTableNameMapping(readTableNameMapping(
                        mappingSource == null ? List.of() : mappingSource,
                        form.getMappingTarget() == null ? List.of() : form.getMappingTarget(),
                        config));
            }
            // CDC 空闲轮询间隔:留空=引擎默认;给值就不得低于安全下限,
            // 否则等于对源库做紧密挖掘会话循环(读侧还有一层兜底 clamp)。
            Long cdcIdlePollMs = form.getCdcIdlePollMs();
            if (cdcIdlePollMs != null && cdcIdlePollMs < CdcReconnectBackoff.MIN_IDLE_POLL_MS) {
                return ConfigSaveOutcome.error("error.project.cdc.idle.poll.too.small");
            }
            DatabaseConfig pluginSource = project.getSourceDbId() == null ? null
                    : databaseConfigService.findById(project.getSourceDbId()).orElse(null);
            boolean kingbasePluginSource = pluginSource != null
                    && pluginSource.getType() == DatabaseType.KINGBASE;
            String pgPlugin = form.getPgPlugin();
            if (pgPlugin != null && !pgPlugin.isBlank()) {
                String normalized = pgPlugin.trim().toLowerCase(java.util.Locale.ROOT);
                boolean allowed = "test_decoding".equals(normalized)
                        || (kingbasePluginSource && "syslogical_output".equals(normalized))
                        || (!kingbasePluginSource && "pgoutput".equals(normalized));
                if (!allowed) {
                    return ConfigSaveOutcome.error("error.project.cdc.pgPlugin.invalid");
                }
            }
            config.setPgPlugin(pgPlugin == null || pgPlugin.isBlank()
                    ? null : pgPlugin.trim().toLowerCase(java.util.Locale.ROOT));
            // Streaming pushes the plugin's output over START_REPLICATION: native
            // PostgreSQL uses pgoutput; KingbaseES uses syslogical_output only when the
            // opt-in kingbase-streaming switch is enabled. Reject an explicit contradiction
            // at save time instead of parking the project at the first cycle.
            if (Boolean.TRUE.equals(form.getPgStreaming())) {
                String effectivePlugin = pgPlugin == null || pgPlugin.isBlank()
                        ? properties.getCdc().getPg().getPlugin() : pgPlugin.trim();
                boolean autoPlugin = effectivePlugin == null || effectivePlugin.isBlank()
                        || "auto".equalsIgnoreCase(effectivePlugin);
                boolean allowed = kingbasePluginSource
                        ? properties.getCdc().getPg().isKingbaseStreaming()
                                && (autoPlugin || "syslogical_output"
                                        .equalsIgnoreCase(effectivePlugin))
                        : autoPlugin || "pgoutput".equalsIgnoreCase(effectivePlugin);
                if (!allowed) {
                    return ConfigSaveOutcome.error(
                            "error.project.cdc.pgStreaming.requiresPgOutput");
                }
            }
            config.setPgStreaming(form.getPgStreaming());
            config.setPgGroupCommit(form.getPgGroupCommit());

            // The option, schedule and performance cards are not rendered for an event/cache
            // target (see project-detail.html), so their fields are absent from the submission.
            // The form defaults would overwrite what a converted project saved while it still
            // had a database target — the baseline load still uses batch size and worker count.
            // Write only what the page actually renders.
            if (!project.getTargetKindOrDefault().isEventTarget()) {
                config.setSyncStructure(form.isSyncStructure());
                config.setSyncData(form.isSyncData());
                config.setSyncIndexes(form.isSyncIndexes());
                config.setSyncViews(form.isSyncViews());
                config.setSyncProcedures(form.isSyncProcedures());
                config.setAllowDrop(form.isAllowDrop());
                config.setSyncDeletes(form.isSyncDeletes());
                config.setDisableTargetConstraints(form.isDisableTargetConstraints());
                config.setTruncateBeforeInitialLoad(form.isTruncateBeforeInitialLoad());
                config.setBulkMergeBaseline(form.getBulkMergeBaseline());
                // Enabling snapshots the source tables NOW. The old lazy snapshot ran on the
                // first scan, so a table created between saving the switch and that scan was
                // recorded as pre-existing and silently never auto-added. A source that
                // cannot be reached leaves the list null and falls back to the lazy path.
                boolean autoSync = form.isAutoSyncNewTables();
                if (autoSync && !config.isAutoSyncNewTables()) {
                    config.setAutoSyncKnownTables(
                            project.getSourceKindOrDefault()
                                    == com.qqmu.jync.model.SyncSourceKind.JDBC
                                    ? projectService.autoSyncSnapshotTables(id)
                                    : null);
                }
                config.setAutoSyncNewTables(autoSync);
                config.setCdcAutoAddColumns(form.isCdcAutoAddColumns());
                if (form.getTargetIdentifierCase() != null
                        && !form.getTargetIdentifierCase().isBlank()) {
                    com.qqmu.jync.model.TargetIdentifierCase mode =
                            com.qqmu.jync.model.TargetIdentifierCase.parse(
                                    form.getTargetIdentifierCase());
                    config.setTargetIdentifierCase(mode);
                    config.setPreserveTargetIdentifierCase(mode
                            == com.qqmu.jync.model.TargetIdentifierCase.KEEP);
                } else {
                    // Legacy clients submit only the old Oracle-only checkbox.
                    config.setTargetIdentifierCase(null);
                    config.setPreserveTargetIdentifierCase(
                            form.isPreserveTargetIdentifierCase());
                }
                // A strategy switch away from binlog leaves no fan-out to run; stale extra
                // targets would otherwise sit in the config and surprise a later switch back.
                CaptureStrategy effectiveForFanout = strategyParam != null
                        ? CaptureStrategy.valueOf(strategyParam)
                        : config.getCaptureStrategyOrDefault();
                if (!effectiveForFanout.isLogCdc()) {
                    if (config.getFanoutTargetDbIds() != null) {
                        config.setFanoutTargetDbIds(new ArrayList<>());
                    }
                    if (config.getFanoutKafkaTargetIds() != null) {
                        config.setFanoutKafkaTargetIds(new ArrayList<>());
                    }
                }
                // 自定义调度开关:关闭时清空调度的两个字段,让引擎回退到全局默认值。
                // 开启时透传表单值(空字符串 → null,保持"留空=默认"语义)。
                if (form.isCustomSchedule()) {
                    config.setPollIntervalMs(form.getPollIntervalMs());
                    String cron = form.getCronExpression();
                    config.setCronExpression(cron == null || cron.isBlank() ? null : cron.trim());
                } else {
                    config.setPollIntervalMs(null);
                    config.setCronExpression(null);
                }
                // 加载性能与调度无关(CDC 项目的基线全量同样吃这两个值),因此不受上面开关影响。
                // 留空 → null = 用全局默认;越界在服务端收敛到边界并记账,绝不静默接受。
                config.setBatchSize(clampFullLoadBatchSize(form.getBatchSize()));
                config.setFullLoadParallelism(
                        clampFullLoadParallelism(form.getFullLoadParallelism()));
            }
            // 与自定义调度无关:三个轮询式日志 CDC 引擎(LogMiner/PG/SQLServer)
            // 的空闲休眠;留空回退引擎默认。binlog 引擎不轮询,忽略此值。
            config.setCdcIdlePollMs(cdcIdlePollMs);
            config.setDmSwitchArchiveOnDemand(form.isDmSwitchArchiveOnDemand());

            // The projection card is rendered only for a Redis target; the fields it submits
            // are meaningless (and must not be stored) for a database project.
            if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
                String invalidProjection = applyRedisProjection(form, config, project.getId());
                if (invalidProjection != null) {
                    return ConfigSaveOutcome.error(invalidProjection);
                }
            }

            CaptureStrategy before = config.getCaptureStrategyOrDefault();
            projectService.saveConfig(id, config, strategyParam, AccessGuard.current());
            // A real switch gets its own confirmation copy: the C2 side effects (reload,
            // consumer start/stop) make it more than a settings save. The page must also
            // re-render: the CDC panel and the full-compare banner follow the saved
            // strategy, not the radio the user just clicked.
            boolean switched = strategyParam != null && !strategyParam.equals(before.name());
            String message = strategyError != null ? null
                    : (switched ? "msg.project.strategy.switched" : "msg.config.saved");
            return new ConfigSaveOutcome(strategyError, message, switched,
                    noSyncWorkMessage(project, config));
        } catch (IllegalArgumentException | IllegalStateException e) {
            return ConfigSaveOutcome.error(e.getMessage());
        }
    }

    /**
     * Copies the Redis projection inputs onto the config.
     *
     * <p>Bounds (prefix shape, TTL, value size, command count) are enforced once in
     * {@code RedisProjectionPolicy}; this method only maps the flat form fields. A value the
     * enum cannot parse is refused here, because the policy has no vocabulary for it.
     *
     * @return the i18n key of the first invalid value, or null when the projection is usable
     */
    private static String applyRedisProjection(SyncConfigForm form, SyncConfig config,
                                               Long projectId) {
        RedisProjectionConfig projection = config.getRedisProjection();
        if (projection == null) {
            projection = RedisProjectionConfig.defaultFor(projectId);
            config.setRedisProjection(projection);
        }
        if (form.getKeyPrefix() != null) {
            projection.setKeyPrefix(form.getKeyPrefix());
        }
        if (form.getValueFormat() != null && !form.getValueFormat().isBlank()) {
            try {
                projection.setValueFormat(RedisValueFormat.valueOf(form.getValueFormat().trim()));
            } catch (IllegalArgumentException e) {
                return "error.project.redis.valueFormat.invalid";
            }
        }
        if (form.getFieldNamingStrategy() != null) {
            String rawStrategy = form.getFieldNamingStrategy().trim();
            try {
                projection.setFieldNamingStrategy(rawStrategy.isEmpty()
                        ? RedisFieldNamingStrategy.NONE
                        : RedisFieldNamingStrategy.valueOf(
                                rawStrategy.toUpperCase(Locale.ROOT)));
            } catch (IllegalArgumentException e) {
                return "error.project.redis.fieldNaming.invalid";
            }
        }
        if (form.getFieldMappingsJson() != null) {
            String rawMappings = form.getFieldMappingsJson().trim();
            if (rawMappings.isEmpty()) {
                projection.setFieldMappings(new LinkedHashMap<>());
            } else {
                try {
                    Map<String, Map<String, String>> parsed = FIELD_MAPPING_JSON.readValue(
                            rawMappings, new TypeReference<Map<String, Map<String, String>>>() {});
                    projection.setFieldMappings(parsed == null
                            ? new LinkedHashMap<>() : parsed);
                } catch (RuntimeException e) {
                    return "error.project.redis.fieldMapping.invalid";
                }
            }
        }
        if (form.getTtlSeconds() != null) {
            projection.setTtlSeconds(form.getTtlSeconds());
        }
        if (form.getMaxValueBytes() != null) {
            projection.setMaxValueBytes(form.getMaxValueBytes());
        }
        if (form.getMaxCommandsPerTransaction() != null) {
            projection.setMaxCommandsPerTransaction(form.getMaxCommandsPerTransaction());
        }
        if (form.getExcludedColumns() != null) {
            projection.setExcludedColumns(splitColumns(form.getExcludedColumns()));
        }
        return null;
    }

    /** Comma-separated column list from one text input; blank entries are ignored. */
    private static java.util.Set<String> splitColumns(String raw) {
        java.util.Set<String> columns = new LinkedHashSet<>();
        for (String part : raw.split(",")) {
            String column = part.trim();
            if (!column.isEmpty()) {
                columns.add(column);
            }
        }
        return columns;
    }

    /**
     * Resolves a save's message key for the JSON answer the same way the layout resolves a
     * flash banner: a plain key becomes its translation, and {@code key:context} keeps the
     * context readable after the localized prefix. An unknown key is shown as-is.
     */
    private String localize(String key) {
        Locale locale = LocaleContextHolder.getLocale();
        int colon = key.indexOf(':');
        if (colon < 0) {
            return messages.get(key, locale);
        }
        String headKey = key.substring(0, colon);
        String head = messages.get(headKey, locale);
        if (head.equals(headKey)) {
            return key;
        }
        String context = key.substring(colon + 1).trim();
        return context.isEmpty() ? head : head + " " + context;
    }

    /**
     * Pairs the form's per-table mapping rows: the hidden {@code mappingSource} and the
     * {@code mappingTarget} input are submitted in document order, one pair per source
     * table. Only checked tables keep a mapping — an unchecked table is not synced, so it
     * has no target table to rename even if its input still shows an old value.
     *
     * <p>Values are stored as typed; whitespace stripping and blank/self-mapping removal
     * happen once in {@link ProjectService#saveConfig}, which also guards direct callers.
     */
    private static Map<String, String> readTableNameMapping(List<String> sources,
                                                             List<String> targets,
                                                             SyncConfig config) {
        Map<String, String> mapping = new LinkedHashMap<>();
        if (targets == null) {
            return mapping;
        }
        int rows = Math.min(sources.size(), targets.size());
        for (int i = 0; i < rows; i++) {
            String source = sources.get(i);
            String target = targets.get(i);
            if (source == null || source.isBlank() || target == null
                    || !config.includesTable(source)) {
                continue;
            }
            mapping.put(source, target);
        }
        return mapping;
    }

    /** Server-side bounds for the full-load knobs; the form's min/max is only a hint. */
    private static final int MAX_FULL_LOAD_BATCH = 20_000;

    /**
     * Null stays null ("use the global default"); out-of-range values are pulled to the
     * nearest bound rather than rejected, so an old form or a direct POST cannot make the
     * project unsaveable.
     */
    private Integer clampFullLoadBatchSize(Integer value) {
        if (value == null) {
            return null;
        }
        int clamped = Math.max(1, Math.min(value, MAX_FULL_LOAD_BATCH));
        if (clamped != value) {
            log.info("Full-load batch size {} out of range; storing {}", value, clamped);
        }
        return clamped;
    }

    /** Same contract as {@link #clampFullLoadBatchSize}: null = global default. */
    private Integer clampFullLoadParallelism(Integer value) {
        if (value == null) {
            return null;
        }
        int clamped = Math.max(1, Math.min(value, FullLoadCapacity.MAX_PARALLELISM));
        if (clamped != value) {
            log.info("Full-load parallelism {} out of range; storing {}", value, clamped);
        }
        return clamped;
    }

    /**
     * Appends one column-cleansing rule. The closed rule set is validated here rather than
     * in the sync engine: a bad rule must be refused when it is saved, not discovered
     * mid-load. A running project is refused for the same reason as any other config change.
     */
    @PostMapping("/{id}/column-rules")
    public String addColumnRule(@PathVariable Long id,
                                @RequestParam(required = false) String tableName,
                                @RequestParam(name = "columnName", required = false)
                                        String columnName,
                                @RequestParam(required = false) String ruleType,
                                @RequestParam(required = false) String ruleArg,
                                @RequestParam(required = false) String ruleReplacement,
                                RedirectAttributes flash) {
        try {
            var project = projectService.findById(id)
                    .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
            AccessGuard.current().requireEditable(project.getOwnerUsername());
            if (Boolean.TRUE.equals(project.getEnabled())) {
                flash.addFlashAttribute("error", "error.project.stop.before.config");
                return "redirect:/projects/" + id;
            }
            String table = trimToNull(tableName);
            String column = trimToNull(columnName);
            if (table == null || column == null) {
                flash.addFlashAttribute("error", "error.columnrule.required");
                return "redirect:/projects/" + id;
            }
            ColumnRuleType type = parseRuleType(ruleType);
            String arg = trimToNull(ruleArg);
            String replacement = trimToNull(ruleReplacement);
            String invalid = validateRuleArgs(type, arg, replacement);
            if (invalid != null) {
                flash.addFlashAttribute("error", invalid);
                return "redirect:/projects/" + id;
            }
            SyncConfig config = projectService.loadConfig(project);
            ColumnRule rule = new ColumnRule();
            rule.setTable(table);
            rule.setColumn(column);
            rule.setType(type);
            rule.setArg(arg);
            rule.setReplacement(replacement);
            // The cleanser applies rules in stored order, so an identical rule saved twice
            // runs twice (two prefixes stripped, two regex passes) and the panel lists the
            // same row twice. Table/column are matched case-insensitively at sync time, so a
            // case difference is the same rule; the argument and replacement are not.
            if (hasDuplicate(config.getColumnRules(), rule)) {
                flash.addFlashAttribute("error", "error.columnrule.duplicate");
                return "redirect:/projects/" + id;
            }
            config.getColumnRules().add(rule);
            projectService.saveConfig(id, config, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.columnrule.saved");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/projects/" + id;
    }

    /** Removes one rule by its position in the stored list. */
    @PostMapping("/{id}/column-rules/delete")
    public String deleteColumnRule(@PathVariable Long id,
                                   @RequestParam(defaultValue = "-1") int index,
                                   RedirectAttributes flash) {
        try {
            var project = projectService.findById(id)
                    .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
            AccessGuard.current().requireEditable(project.getOwnerUsername());
            if (Boolean.TRUE.equals(project.getEnabled())) {
                flash.addFlashAttribute("error", "error.project.stop.before.config");
                return "redirect:/projects/" + id;
            }
            SyncConfig config = projectService.loadConfig(project);
            if (index < 0 || index >= config.getColumnRules().size()) {
                flash.addFlashAttribute("error", "error.columnrule.notfound");
                return "redirect:/projects/" + id;
            }
            config.getColumnRules().remove(index);
            projectService.saveConfig(id, config, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.columnrule.saved");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/projects/" + id;
    }

    /** Unknown rule names are a user error, not a 500. */
    private static ColumnRuleType parseRuleType(String ruleType) {
        if (ruleType == null || ruleType.isBlank()) {
            throw new IllegalArgumentException("error.columnrule.type.invalid");
        }
        try {
            return ColumnRuleType.valueOf(ruleType.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("error.columnrule.type.invalid");
        }
    }

    /** Returns the message key for an invalid argument, or null when the rule is usable. */
    private static String validateRuleArgs(ColumnRuleType type, String arg, String replacement) {
        boolean requiresArg = type == ColumnRuleType.STRIP_PREFIX
                || type == ColumnRuleType.STRIP_SUFFIX
                || type == ColumnRuleType.REGEX_REPLACE;
        if (requiresArg && arg == null) {
            return "error.columnrule.arg.required";
        }
        if (type == ColumnRuleType.REGEX_REPLACE) {
            java.util.regex.Pattern pattern;
            try {
                pattern = java.util.regex.Pattern.compile(arg);
            } catch (java.util.regex.PatternSyntaxException e) {
                return "error.columnrule.regex.invalid";
            }
            // Matcher parses the replacement lazily, at the first match; an invalid one would
            // therefore save cleanly and then fail every sync cycle. Validate the syntax here.
            if (!ColumnCleanser.isValidReplacement(pattern, replacement)) {
                return "error.columnrule.replacement.invalid";
            }
        }
        return null;
    }

    /**
     * A rule is identified by table, column, type, argument and replacement. Table and column
     * are database identifiers, matched case-insensitively by {@code ColumnCleanser}, so a
     * case difference names the same rule; the argument and replacement are compared as-is
     * (a prefix or regex is case-sensitive at sync time).
     */
    private static boolean hasDuplicate(List<ColumnRule> rules, ColumnRule candidate) {
        if (rules == null) {
            return false;
        }
        for (ColumnRule existing : rules) {
            if (existing == null || existing.getType() != candidate.getType()) {
                continue;
            }
            if (existing.getTable() == null || existing.getColumn() == null) {
                continue;
            }
            if (!existing.getTable().equalsIgnoreCase(candidate.getTable())
                    || !existing.getColumn().equalsIgnoreCase(candidate.getColumn())) {
                continue;
            }
            if (java.util.Objects.equals(existing.getArg(), candidate.getArg())
                    && java.util.Objects.equals(existing.getReplacement(),
                            candidate.getReplacement())) {
                return true;
            }
        }
        return false;
    }

    private static String trimToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    /**
     * Sets an explicit cursor column for one table, overriding auto-detection.
     *
     * <p>The service owns the rules that make the override safe: a running project refuses
     * it, and a changed column re-baselines the table (the stored watermark belongs to the
     * column that produced it).
     */
    @PostMapping("/{id}/cursor")
    public String saveCursor(@PathVariable Long id,
                            @RequestParam String tableName,
                            @RequestParam(required = false) String cursorColumn,
                            RedirectAttributes flash) {
        try {
            projectService.saveCursorColumn(id, tableName, cursorColumn, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.cursor.saved");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/projects/" + id;
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash) {
        try {
            projectService.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.project.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/projects";
    }
}
