package com.qqmu.jync.service.kafka;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.KafkaTargetForm;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.KafkaKeyMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.fanout.FanoutPositionStore;
import com.qqmu.jync.service.fanout.FanoutProgressStore;
import com.qqmu.jync.service.fanout.FanoutStreamCleanup;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.CryptoUtil;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

/** CRUD, validation and connectivity checks for Kafka event-stream targets. */
@Service
@Slf4j
public class KafkaTargetService {

    private static final Set<String> PROTOCOLS =
            Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    private static final Set<String> MECHANISMS =
            Set.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");
    private static final Set<String> COMPRESSIONS =
            Set.of("none", "lz4", "snappy", "gzip", "zstd");
    private static final Set<String> STORE_TYPES = Set.of("JKS", "PKCS12", "PEM");
    private static final long HEALTH_TTL_MS = 60_000;
    /** Shared page budget: one unreachable broker must not hold up every other row. */
    private static final long HEALTH_BUDGET_MS = 10_000;
    /** Finish each probe before the page budget cancels the future, so pool slots are freed. */
    private static final long HEALTH_PROBE_TIMEOUT_MS = 8_000;
    private static final int HEALTH_PARALLELISM = 4;
    private final Map<Long, CachedHealth> healthCache = new ConcurrentHashMap<>();

    private final KafkaTargetRepository targets;
    private final ProjectRepository projects;
    private final CryptoUtil cryptoUtil;
    private final AdminAuditService auditService;
    private final KafkaClients clients;
    private final CdcPositionStore positions;
    private final SyncTaskStore taskStore;
    private final ObjectMapper objectMapper;
    private final FanoutPositionStore fanoutPositions;
    private final FanoutProgressStore fanoutProgress;
    private final FanoutStreamCleanup fanoutStreamCleanup;

    /** Optional so a unit-built service (tests, tools) still works without the ETL repositories. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlBatchRepository etlBatches;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlTaskRepository etlTasks;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.etl.EtlExecutionGuard etlGuard;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private RocketMqClients rocketMqClients;
    /** Optional like the ETL repositories above; only the delivery-change reset uses it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.KafkaSourceOffsetRepository sourceOffsets;

    public KafkaTargetService(KafkaTargetRepository targets, ProjectRepository projects,
                              CryptoUtil cryptoUtil, AdminAuditService auditService,
                              KafkaClients clients, CdcPositionStore positions,
                              SyncTaskStore taskStore, ObjectMapper objectMapper,
                              FanoutPositionStore fanoutPositions,
                              FanoutProgressStore fanoutProgress,
                              FanoutStreamCleanup fanoutStreamCleanup) {
        this.targets = targets;
        this.projects = projects;
        this.cryptoUtil = cryptoUtil;
        this.auditService = auditService;
        this.clients = clients;
        this.positions = positions;
        this.taskStore = taskStore;
        this.objectMapper = objectMapper;
        this.fanoutPositions = fanoutPositions;
        this.fanoutProgress = fanoutProgress;
        this.fanoutStreamCleanup = fanoutStreamCleanup;
    }

    public List<KafkaTarget> findAll() {
        return targets.findAllByOrderByNameAsc();
    }

    public Optional<KafkaTarget> findByName(String name) {
        return targets.findByName(name);
    }

    public Optional<KafkaTarget> find(Long id) {
        return targets.findById(id);
    }

    /** Batched lookup for the fan-out status card, which used to query each target separately. */
    public List<KafkaTarget> findAllByIds(java.util.Collection<Long> ids) {
        return ids == null || ids.isEmpty() ? List.of() : targets.findAllById(ids);
    }

    public KafkaTargetForm formFor(Long id) {
        return targets.findById(id)
                .map(KafkaTargetForm::from)
                .orElseThrow(() -> new IllegalArgumentException("error.kafka.target.not.found"));
    }

    @Transactional
    public KafkaTarget save(KafkaTargetForm form, String rawPassword, AccessGuard actor) {
        validate(form, rawPassword, form.getId() == null);

        String name = form.getName().trim();
        KafkaTarget entity;
        boolean isNew = form.getId() == null;
        boolean deliveryChanged = false;
        String previousBootstrap = null;
        String previousTopic = null;
        boolean previousSkip = false;
        KafkaKeyMode previousKeyMode = null;
        com.qqmu.jync.model.MqType previousMqType = null;
        String previousTags = null;
        String previousNamespace = null;
        List<Project> inUse = List.of();
        List<Project> sourceUse = List.of();
        if (isNew) {
            targets.findByName(name).ifPresent(found -> {
                throw new IllegalArgumentException("error.kafka.target.name.duplicate");
            });
            entity = new KafkaTarget();
            entity.setOwnerUsername(actor.username());
        } else {
            Long id = form.getId();
            targets.findByName(name).ifPresent(found -> {
                if (!found.getId().equals(id)) {
                    throw new IllegalArgumentException("error.kafka.target.name.duplicate");
                }
            });
            entity = targets.findById(id)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.kafka.target.not.found"));
            previousBootstrap = entity.getBootstrapServers();
            previousTopic = entity.getTopicTemplate();
            previousSkip = entity.isSkipFullLoad();
            previousKeyMode = normalizeKeyMode(entity.getKeyMode());
            previousMqType = entity.getMqTypeOrDefault();
            previousTags = entity.getTags();
            previousNamespace = entity.getNamespace();
            actor.requireEditable(entity.getOwnerUsername());
            inUse = projectsUsing(id);
            sourceUse = projects.findBySourceKafkaId(id);
            List<Project> running = new java.util.ArrayList<>(
                    inUse.stream().filter(this::isRunning).toList());
            running.addAll(sourceUse.stream().filter(this::isRunning).toList());
            running = running.stream().distinct().toList();
            if (etlTasks != null && etlGuard != null) {
                for (com.qqmu.jync.model.EtlTask task : etlTasks
                        .findByTargetKindAndTargetDbId(
                                com.qqmu.jync.model.EtlTargetKind.KAFKA, id)) {
                    if (etlGuard.isRunning(task.getId())
                            || (task.getBatchId() != null
                                && etlGuard.isRunning("batch:" + task.getBatchId()))) {
                        throw new IllegalStateException(
                                "error.kafka.target.edit.etlRunning:" + task.getName());
                    }
                }
            }
            if (!running.isEmpty()) {
                // "Stop the project" is actionable only when one is actually enabled; a
                // stopped project that still holds its lease ends on its own.
                boolean anyEnabled = running.stream()
                        .anyMatch(project -> Boolean.TRUE.equals(project.getEnabled()));
                throw new IllegalStateException(anyEnabled
                        ? "error.kafka.target.edit.running:" + joinNames(running)
                        : "error.project.stillStopping");
            }
        }

        entity.setName(name);
        entity.setMqType(form.getMqType() == null
                ? com.qqmu.jync.model.MqType.KAFKA : form.getMqType());
        entity.setProducerGroup(blankToNull(form.getProducerGroup()));
        entity.setAccessKey(blankToNull(form.getAccessKey()));
        if (form.getAccessKey() == null || form.getAccessKey().isBlank()) {
            entity.setSecretKeyEnc(null);
        }
        entity.setNamespace(blankToNull(form.getNamespace()));
        entity.setTags(blankToNull(form.getTags()));
        if (form.getSecretKey() != null && !form.getSecretKey().isBlank()) {
            entity.setSecretKeyEnc(cryptoUtil.encrypt(form.getSecretKey()));
        }
        entity.setBootstrapServers(form.getBootstrapServers().trim());
        entity.setTopicTemplate(form.getTopicTemplate().trim());
        entity.setClientId(blankToNull(form.getClientId()));
        entity.setSecurityProtocol(normalizeProtocol(form.getSecurityProtocol()));
        entity.setSaslMechanism(normalizeMechanism(form.getSaslMechanism()));
        entity.setSaslUsername(blankToNull(form.getSaslUsername()));
        entity.setSkipFullLoad(form.isSkipFullLoad());
        entity.setTombstoneDeletes(form.isTombstoneDeletes());
        entity.setIncludeBefore(form.isIncludeBefore());
        entity.setBeforeMaxBytes(form.getBeforeMaxBytes() == null
                ? 262_144 : form.getBeforeMaxBytes());
        entity.setKeyMode(normalizeKeyMode(form.getKeyMode()));
        entity.setSslStoreType(normalizeStoreType(form.getSslStoreType()));
        entity.setSslTruststoreLocation(blankToNull(form.getSslTruststoreLocation()));
        entity.setSslKeystoreLocation(blankToNull(form.getSslKeystoreLocation()));
        applySslSecrets(entity, form, entity);
        entity.setCompressionType(normalizeCompression(form.getCompressionType()));
        entity.setLingerMs(form.getLingerMs() == null ? 5 : form.getLingerMs());
        entity.setMaxRequestBytes(form.getMaxRequestBytes() == null
                ? 1_048_576 : form.getMaxRequestBytes());
        entity.setDescription(blankToNull(form.getDescription()));
        if (rawPassword != null && !rawPassword.isEmpty()) {
            entity.setSaslPasswordEnc(cryptoUtil.encrypt(rawPassword));
        }

        deliveryChanged = !isNew && (entity.getMqTypeOrDefault()
                != (previousMqType == null ? com.qqmu.jync.model.MqType.KAFKA : previousMqType)
                || !java.util.Objects.equals(previousBootstrap, entity.getBootstrapServers())
                || !java.util.Objects.equals(previousTopic, entity.getTopicTemplate())
                || previousSkip != entity.isSkipFullLoad()
                || previousKeyMode != entity.getKeyMode()
                // For RocketMQ the tag and namespace are part of the delivery contract:
                // events already delivered under the old tag/namespace cannot be replayed
                // by resuming the position.
                || (entity.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ
                    && (!java.util.Objects.equals(previousTags, entity.getTags())
                        || !java.util.Objects.equals(previousNamespace,
                                entity.getNamespace()))));
        boolean resetBaseline = deliveryChanged;
        KafkaTarget saved = targets.save(entity);
        if (resetBaseline) {
            // A stopped project whose broker/topic/snapshot/key contract changed must not
            // resume at the old position: the new topic never received the old snapshot.
            // Clearing the position makes the next start run a fresh baseline. A fan-out
            // reference also needs its per-target progress and spool dropped, or the next
            // baseline would replay events produced for the old endpoint.
            for (Project project : inUse) {
                positions.delete(project.getId());
                if (!java.util.Objects.equals(project.getTargetKafkaId(), saved.getId())) {
                    resetFanoutTargetState(project);
                }
            }
            // Projects consuming this row as their SOURCE keep their resume point on the
            // broker (Kafka group / RocketMQ group), but the stored offset rows describe the
            // OLD broker/topic. Left in place the detail page shows stale offsets until the
            // first new record overwrites them.
            if (sourceOffsets != null) {
                for (Project project : sourceUse) {
                    sourceOffsets.deleteByProjectId(project.getId());
                }
            }
        }
        healthCache.remove(saved.getId());
        // A saved edit may change broker or credentials; drop the cached producers so the
        // next publish reconnects with the new settings instead of idling on old sockets.
        clients.evict(saved.getId());
        if (rocketMqClients != null) {
            rocketMqClients.evict(saved.getId());
        }
        auditService.record(AuditAction.KAFKA_TARGET_SAVE,
                AuditDetail.of("audit.detail.kafkaTargetSave",
                        isNew ? "@created" : "@updated", saved.getName()));
        log.info("Saved Kafka target '{}'", saved.getName());
        return saved;
    }

    @Transactional
    public void delete(Long id, AccessGuard actor) {
        KafkaTarget victim = targets.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.kafka.target.not.found"));
        actor.requireEditable(victim.getOwnerUsername());
        if (!projectsUsing(id).isEmpty() || projects.existsBySourceKafkaId(id)) {
            // A source reference has no position row to inspect: the project page would keep
            // a dangling broker id and never start again after this row was deleted.
            throw new IllegalStateException("error.kafka.target.inUse");
        }
        if (etlBatches != null && (etlBatches.existsByTargetKindAndTargetDbId(
                com.qqmu.jync.model.EtlTargetKind.KAFKA, id)
                || (etlTasks != null && etlTasks.existsByTargetKindAndTargetDbId(
                        com.qqmu.jync.model.EtlTargetKind.KAFKA, id)))) {
            throw new IllegalStateException("error.kafka.target.inUse");
        }
        targets.deleteById(id);
        healthCache.remove(id);
        clients.evict(id);
        if (rocketMqClients != null) {
            rocketMqClients.evict(id);
        }
        auditService.record(AuditAction.KAFKA_TARGET_DELETE,
                AuditDetail.of("audit.detail.kafkaTargetDelete", victim.getName()));
        log.info("Deleted Kafka target {}", id);
    }

    /** Whether a concrete topic already exists; does not let metadata requests create it. */
    public boolean topicExists(KafkaTarget target, String topic) {
        if (target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
            if (rocketMqClients == null) {
                throw new IllegalStateException("RocketMQ client is not wired");
            }
            rocketMqClients.topicExists(target, topic);
            return true;
        }
        return clients.topicExists(target, topic);
    }

    public KafkaTarget requireEditable(Long id, AccessGuard actor) {
        KafkaTarget target = targets.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.kafka.target.not.found"));
        actor.requireEditable(target.getOwnerUsername());
        return target;
    }

    /**
     * Live broker checks for the list's automatic health dots. Nothing is persisted: the
     * database connection page probes its endpoints the same way, so a stale "not tested"
     * badge is never mistaken for Kafka being usable.
     *
     * <p>Checks run in parallel behind one shared budget, exactly like the database page: a
     * single unreachable broker would otherwise make every later row wait for its own
     * timeout before the page could paint a verdict.
     */
    public List<Health> health(List<Long> ids, AccessGuard actor, boolean refresh) {
        List<KafkaTarget> candidates;
        if (ids == null || ids.isEmpty()) {
            candidates = findAll();
        } else {
            // Up to 40 ids per health request: one IN query instead of one SELECT per id.
            Map<Long, KafkaTarget> byId = new LinkedHashMap<>();
            for (KafkaTarget target : targets.findAllById(ids)) {
                if (target != null && target.getId() != null) {
                    byId.put(target.getId(), target);
                }
            }
            candidates = ids.stream().map(byId::get)
                    .filter(java.util.Objects::nonNull).toList();
        }
        Map<Long, Health> results = new LinkedHashMap<>();
        List<KafkaTarget> pending = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (KafkaTarget target : candidates) {
            if (!actor.canEdit(target.getOwnerUsername())) {
                continue;
            }
            CachedHealth cached = healthCache.get(target.getId());
            if (!refresh && cached != null && now - cached.atMillis() < HEALTH_TTL_MS) {
                results.put(target.getId(), new Health(target.getId(), cached.ok(),
                        cached.message(), cached.elapsedMs()));
            } else {
                pending.add(target);
            }
        }
        probeAll(pending, results);
        List<Health> out = new ArrayList<>(results.size());
        for (KafkaTarget target : candidates) {
            Health health = results.get(target.getId());
            if (health != null) {
                out.add(health);
            }
        }
        return out;
    }

    /**
     * Shared probe pool: the list page re-probes on every cache miss, and creating (and
     * tearing down) a thread pool per request wasted threads for work that is mostly
     * waiting on broker sockets.
     */
    private final ExecutorService probePool = new ThreadPoolExecutor(
            HEALTH_PARALLELISM, HEALTH_PARALLELISM, 0L, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(64), runnable -> {
                Thread thread = new Thread(runnable, "kafka-health");
                thread.setDaemon(true);
                return thread;
            }, new ThreadPoolExecutor.AbortPolicy());

    @jakarta.annotation.PreDestroy
    void shutdownProbePool() {
        probePool.shutdownNow();
    }

    private void probeAll(List<KafkaTarget> pending, Map<Long, Health> results) {
        if (pending.isEmpty()) {
            return;
        }
        ExecutorService executor = probePool;
        {
            List<Future<Health>> futures = new ArrayList<>(pending.size());
            for (KafkaTarget target : pending) {
                try {
                    futures.add(executor.submit(() -> probeOne(target)));
                } catch (RejectedExecutionException saturated) {
                    // Queue full: report this target as timed out for this request instead
                    // of queueing behind an unbounded backlog of other pages' probes.
                    futures.add(CompletableFuture.completedFuture(
                            new Health(target.getId(), false, "error.db.health.timeout", 0L)));
                }
            }
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(HEALTH_BUDGET_MS);
            for (int i = 0; i < pending.size(); i++) {
                KafkaTarget target = pending.get(i);
                Health health;
                try {
                    long remaining = Math.max(0L, deadline - System.nanoTime());
                    health = futures.get(i).get(remaining, TimeUnit.NANOSECONDS);
                } catch (TimeoutException e) {
                    // The probe is abandoned, not interrupted: it closes its AdminClient when
                    // the broker call returns. The timeout verdict is cached like any other.
                    futures.get(i).cancel(false);
                    health = new Health(target.getId(), false, "error.db.health.timeout", 0L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    futures.get(i).cancel(false);
                    health = new Health(target.getId(), false, "error.db.health.timeout", 0L);
                } catch (ExecutionException e) {
                    health = new Health(target.getId(), false,
                            detailOf(e.getCause() == null ? e : e.getCause(), null), 0L);
                }
                results.put(target.getId(), health);
                healthCache.put(target.getId(), new CachedHealth(health.ok(), health.message(),
                        health.elapsedMs(), System.currentTimeMillis()));
            }
        }
    }

    private Health probeOne(KafkaTarget target) {
        long started = System.nanoTime();
        if (target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
            try {
                if (rocketMqClients == null) {
                    throw new IllegalStateException("RocketMQ client is not wired");
                }
                if (target.getTopicTemplate() != null
                        && !target.getTopicTemplate().contains("{")) {
                    rocketMqClients.verify(target);
                } else {
                    rocketMqClients.verifyCluster(target);
                }
                return new Health(target.getId(), true, null,
                        (System.nanoTime() - started) / 1_000_000L);
            } catch (RuntimeException e) {
                return new Health(target.getId(), false, detailOf(e, null),
                        (System.nanoTime() - started) / 1_000_000L);
            }
        }
        String password;
        try {
            password = target.getSaslPasswordEnc() == null
                    || target.getSaslPasswordEnc().isBlank()
                    ? null : cryptoUtil.decrypt(target.getSaslPasswordEnc());
        } catch (RuntimeException e) {
            // A rotated crypto key must not turn the whole page's health call into a 500;
            // report this row and let the other targets answer.
            return new Health(target.getId(), false, detailOf(e, null), 0L);
        }
        VerifyResult result = probeTarget(target, password,
                Duration.ofMillis(HEALTH_PROBE_TIMEOUT_MS));
        return new Health(target.getId(), result.ok(), result.ok() ? null : result.detail(),
                (System.nanoTime() - started) / 1_000_000L);
    }

    public record Health(Long id, boolean ok, String message, long elapsedMs) {
    }

    private record CachedHealth(boolean ok, String message, long elapsedMs, long atMillis) {
    }

    /**
     * Broker reachability plus, for a literal topic template, the topic itself. A template
     * with placeholders is left to the first real table: probing a synthetic name would
     * either create a junk topic or report a false failure.
     */
    private VerifyResult probeTarget(KafkaTarget target, String password) {
        return probeTarget(target, password, Duration.ofSeconds(15));
    }

    private VerifyResult probeTarget(KafkaTarget target, String password, Duration timeout) {
        try {
            String literalTopic = KafkaTopics.isLiteral(target.getTopicTemplate())
                    ? KafkaTopics.resolve(target.getTopicTemplate(), 0L, null, null) : null;
            KafkaClients.ProbeResult probe = clients.probe(target, password, literalTopic,
                    timeout);
            if (literalTopic != null && !probe.topicExists()) {
                return new VerifyResult(false, "kafka.target.verify.failed",
                        "Topic not found: " + literalTopic);
            }
            return new VerifyResult(true, "kafka.target.verify.ok", probe.clusterId());
        } catch (RuntimeException e) {
            return new VerifyResult(false, "kafka.target.verify.failed",
                    detailOf(e, password));
        }
    }

    /** Probes a saved target with its stored credential; used by the project precheck. */
    public String probe(KafkaTarget target) {
        if (target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
            if (rocketMqClients == null) {
                throw new IllegalStateException("RocketMQ client is not wired");
            }
            if (KafkaTopics.isLiteral(target.getTopicTemplate())) {
                rocketMqClients.verify(target);
            } else {
                rocketMqClients.verifyCluster(target);
            }
            return "RocketMQ " + target.getBootstrapServers();
        }
        String password = target.getSaslPasswordEnc() == null
                || target.getSaslPasswordEnc().isBlank()
                ? null : cryptoUtil.decrypt(target.getSaslPasswordEnc());
        return clients.verify(target, password);
    }

    /** Probes the broker; a blank password on edit reuses the stored credential. */
    public VerifyResult verify(KafkaTargetForm form, String rawPassword, AccessGuard actor) {
        String password = rawPassword;
        KafkaTarget existing = null;
        if (form.getId() != null) {
            existing = targets.findById(form.getId()).orElse(null);
            if (existing != null) {
                actor.requireEditable(existing.getOwnerUsername());
                if ((password == null || password.isEmpty())
                        && existing.getSaslPasswordEnc() != null) {
                    try {
                        password = cryptoUtil.decrypt(existing.getSaslPasswordEnc());
                    } catch (RuntimeException e) {
                        return new VerifyResult(false, "kafka.target.verify.failed",
                                detailOf(e, null));
                    }
                }
            }
        }
        KafkaTarget target = form.toEntity();
        applySslSecrets(target, form, existing);
        VerifyResult result;
        try {
            validate(form, password, form.getId() == null);
            if (target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
                if (rocketMqClients == null) {
                    throw new IllegalStateException("RocketMQ client is not wired");
                }
                if (form.getSecretKey() != null && !form.getSecretKey().isBlank()) {
                    target.setSecretKeyEnc(cryptoUtil.encrypt(form.getSecretKey()));
                } else if (existing != null) {
                    target.setSecretKeyEnc(existing.getSecretKeyEnc());
                }
                if (KafkaTopics.isLiteral(target.getTopicTemplate())) {
                    rocketMqClients.verify(target);
                } else {
                    rocketMqClients.verifyCluster(target);
                }
                result = new VerifyResult(true, "kafka.target.verify.ok",
                        "RocketMQ " + target.getBootstrapServers());
            } else {
                result = probeTarget(target, password);
            }
        } catch (RuntimeException e) {
            result = new VerifyResult(false, "kafka.target.verify.failed",
                    detailOf(e, password));
        }
        return result;
    }

    private void validate(KafkaTargetForm form, String rawPassword, boolean creating) {
        if (form.getName() == null || form.getName().isBlank()) {
            throw new IllegalArgumentException("error.kafka.target.name.required");
        }
        // The browser enforces maxlength, but a direct POST does not: catch the column
        // limits here so a long value is a validation message, not a commit-time 500.
        if (form.getName().trim().length() > 128) {
            throw new IllegalArgumentException("error.kafka.target.name.too.long");
        }
        com.qqmu.jync.model.MqType mqType = form.getMqType() == null
                ? com.qqmu.jync.model.MqType.KAFKA : form.getMqType();
        if (form.getBootstrapServers() == null || form.getBootstrapServers().isBlank()) {
            throw new IllegalArgumentException("error.kafka.target.bootstrap.required");
        }
        if (form.getBootstrapServers().trim().length() > 512) {
            throw new IllegalArgumentException("error.kafka.target.bootstrap.too.long");
        }
        String bootstrap = form.getBootstrapServers().trim();
        String bootstrapSep = mqType == com.qqmu.jync.model.MqType.ROCKETMQ ? "[,;]" : ",";
        if (!bootstrap.matches("[\\w.-]+:\\d{1,5}(" + bootstrapSep
                + "[\\w.-]+:\\d{1,5})*")) {
            // A typo here otherwise surfaces only at connect time, on every project start.
            throw new IllegalArgumentException("error.kafka.target.bootstrap.invalid");
        }
        if (form.getClientId() != null && form.getClientId().trim().length() > 128) {
            throw new IllegalArgumentException("error.kafka.target.clientId.too.long");
        }
        if (form.getSaslUsername() != null && form.getSaslUsername().trim().length() > 255) {
            throw new IllegalArgumentException("error.kafka.target.username.too.long");
        }
        if (form.getDescription() != null && form.getDescription().trim().length() > 512) {
            throw new IllegalArgumentException("error.kafka.target.description.too.long");
        }
        if (form.getSslTruststoreLocation() != null
                && form.getSslTruststoreLocation().trim().length() > 512) {
            throw new IllegalArgumentException("error.kafka.target.ssl.path.too.long");
        }
        if (form.getSslKeystoreLocation() != null
                && form.getSslKeystoreLocation().trim().length() > 512) {
            throw new IllegalArgumentException("error.kafka.target.ssl.path.too.long");
        }
        for (String storePath : new String[] {form.getSslTruststoreLocation(),
                form.getSslKeystoreLocation()}) {
            if (storePath != null && !storePath.isBlank() && !java.nio.file.Files.isReadable(
                    java.nio.file.Path.of(storePath.trim()))) {
                // The keystores live on this server; an unreadable path can only fail at
                // connect time otherwise, once per project start.
                throw new IllegalArgumentException("error.kafka.target.ssl.path.unreadable");
            }
        }
        if (!STORE_TYPES.contains(normalizeStoreType(form.getSslStoreType()))) {
            throw new IllegalArgumentException("error.kafka.target.ssl.storeType.invalid");
        }
        if (form.getTopicTemplate() == null || form.getTopicTemplate().isBlank()) {
            throw new IllegalArgumentException("error.kafka.topic.required");
        }
        if (form.getBeforeMaxBytes() != null
                && (form.getBeforeMaxBytes() < 0
                    || form.getBeforeMaxBytes() > 20 * 1024 * 1024)) {
            throw new IllegalArgumentException("error.kafka.target.beforeMax.invalid");
        }
        if (!COMPRESSIONS.contains(normalizeCompression(form.getCompressionType()))) {
            throw new IllegalArgumentException("error.kafka.target.compression.invalid");
        }
        if (form.getLingerMs() != null
                && (form.getLingerMs() < 0 || form.getLingerMs() > 1000)) {
            throw new IllegalArgumentException("error.kafka.target.linger.invalid");
        }
        if (form.getMaxRequestBytes() != null
                && (form.getMaxRequestBytes() < 1024
                    || form.getMaxRequestBytes() > 20 * 1024 * 1024)) {
            throw new IllegalArgumentException("error.kafka.target.maxRequest.invalid");
        }
        if (mqType == com.qqmu.jync.model.MqType.ROCKETMQ) {
            if (form.isTombstoneDeletes()) {
                // RocketMQ has no tombstone / log-compaction semantics: every DELETE goes
                // out as a JSON event. Saving the flag anyway would promise compaction
                // behaviour the wire can never show, so refuse it up front.
                throw new IllegalArgumentException("error.kafka.target.tombstone.rocketmq");
            }
            RocketMqTopics.sample(form.getTopicTemplate());
            if (normalizeKeyMode(form.getKeyMode()) == com.qqmu.jync.model.KafkaKeyMode.PK_ONLY
                    && !form.getTopicTemplate().contains("{table}")) {
                // A PK-only key without the table name would let two tables collide in a
                // shared RocketMQ topic and delete each other's rows, exactly as in Kafka.
                throw new IllegalArgumentException("error.kafka.target.keyMode.topic");
            }
            if (form.getProducerGroup() != null
                    && form.getProducerGroup().trim().length() > 120) {
                throw new IllegalArgumentException("error.kafka.target.producerGroup.tooLong");
            }
            // RocketMQ rejects group / namespace names outside this alphabet at startup;
            // catch it in the form instead of on every project start.
            if (form.getProducerGroup() != null && !form.getProducerGroup().isBlank()
                    && !form.getProducerGroup().trim().matches("[A-Za-z0-9_-]{1,120}")) {
                throw new IllegalArgumentException("error.mq.rocketmq.group.invalid");
            }
            if (form.getNamespace() != null && form.getNamespace().trim().length() > 128) {
                throw new IllegalArgumentException("error.kafka.target.namespace.tooLong");
            }
            if (form.getAccessKey() != null && form.getAccessKey().trim().length() > 128) {
                throw new IllegalArgumentException("error.kafka.target.accessKey.tooLong");
            }
            if (form.getNamespace() != null && !form.getNamespace().isBlank()
                    && !form.getNamespace().trim().matches("[A-Za-z0-9_-]{1,128}")) {
                throw new IllegalArgumentException("error.kafka.target.namespace.invalid");
            }
            if (form.getTags() != null && !form.getTags().isBlank()
                    && !form.getTags().trim().matches("[A-Za-z0-9_-]{1,256}")) {
                throw new IllegalArgumentException("error.mq.rocketmq.tags.invalid");
            }
            boolean hasAccess = form.getAccessKey() != null && !form.getAccessKey().isBlank();
            boolean hasSecret = form.getSecretKey() != null && !form.getSecretKey().isBlank();
            boolean storedSecret = !creating && form.getId() != null
                    && targets.findById(form.getId())
                            .map(t -> t.getSecretKeyEnc() != null
                                    && !t.getSecretKeyEnc().isBlank()).orElse(false);
            if ((hasAccess && !hasSecret && !storedSecret) || (!hasAccess && hasSecret)) {
                throw new IllegalArgumentException("error.mq.rocketmq.credentials.pair");
            }
            return;
        }
        KafkaTopics.check(KafkaTopics.sample(form.getTopicTemplate()));
        com.qqmu.jync.model.KafkaKeyMode keyMode = normalizeKeyMode(form.getKeyMode());
        if (keyMode == com.qqmu.jync.model.KafkaKeyMode.PK_ONLY
                && !form.getTopicTemplate().contains("{table}")) {
            // With keys such as {"pk":{"id":42}}, rows from different tables share a key in a
            // shared topic and a tombstone deletes the wrong row. PK_ONLY needs a per-table
            // topic (at least {table} in the template).
            throw new IllegalArgumentException("error.kafka.target.keyMode.topic");
        }
        if (form.isTombstoneDeletes()
                && keyMode == com.qqmu.jync.model.KafkaKeyMode.PK_ONLY) {
            // A Jync Kafka source rejects a tombstone whose key has no table name, so this
            // combination would make every DELETE undecodable downstream.
            throw new IllegalArgumentException("error.kafka.target.tombstone.pkOnly");
        }
        String protocol = normalizeProtocol(form.getSecurityProtocol());
        if (!PROTOCOLS.contains(protocol)) {
            throw new IllegalArgumentException("error.kafka.target.protocol.invalid");
        }
        if (protocol.startsWith("SASL")) {
            String mechanism = normalizeMechanism(form.getSaslMechanism());
            if (!MECHANISMS.contains(mechanism)) {
                throw new IllegalArgumentException("error.kafka.target.mechanism.invalid");
            }
            if (form.getSaslUsername() == null || form.getSaslUsername().isBlank()) {
                throw new IllegalArgumentException("error.kafka.target.username.required");
            }
            if (creating && (rawPassword == null || rawPassword.isEmpty())) {
                throw new IllegalArgumentException("error.kafka.target.password.required");
            }
            if (!creating && (rawPassword == null || rawPassword.isEmpty())
                    && form.getId() != null) {
                KafkaTarget existing = targets.findById(form.getId()).orElse(null);
                if (existing != null && (existing.getSaslPasswordEnc() == null
                        || existing.getSaslPasswordEnc().isBlank())) {
                    throw new IllegalArgumentException("error.kafka.target.password.required");
                }
            }
        }
    }

    private static String normalizeProtocol(String value) {
        return value == null || value.isBlank()
                ? "PLAINTEXT" : value.trim().toUpperCase(Locale.ROOT);
    }

    private static String normalizeCompression(String value) {
        return value == null || value.isBlank()
                ? "lz4" : value.trim().toLowerCase(Locale.ROOT);
    }

    private static String normalizeMechanism(String value) {
        return value == null || value.isBlank() ? null : value.trim().toUpperCase(Locale.ROOT);
    }

    private static KafkaKeyMode normalizeKeyMode(KafkaKeyMode value) {
        return value == null ? KafkaKeyMode.TABLE_AND_PK : value;
    }

    private static String normalizeStoreType(String value) {
        return value == null || value.isBlank()
                ? "JKS" : value.trim().toUpperCase(Locale.ROOT);
    }

    /**
     * Keeps a blank form field as the stored encrypted secret (edit) and encrypts a newly
     * typed one. The raw values never leave the form object or reach the template again.
     */
    private void applySslSecrets(KafkaTarget target, KafkaTargetForm form, KafkaTarget stored) {
        target.setSslTruststorePasswordEnc(resolveSecret(form.getSslTruststorePassword(),
                stored == null ? null : stored.getSslTruststorePasswordEnc()));
        target.setSslKeystorePasswordEnc(resolveSecret(form.getSslKeystorePassword(),
                stored == null ? null : stored.getSslKeystorePasswordEnc()));
        target.setSslKeyPasswordEnc(resolveSecret(form.getSslKeyPassword(),
                stored == null ? null : stored.getSslKeyPasswordEnc()));
    }

    private String resolveSecret(String raw, String storedEnc) {
        return raw != null && !raw.isEmpty() ? cryptoUtil.encrypt(raw) : storedEnc;
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    /**
     * Enabled, or still winding down while its lease is live — the same rule as
     * {@code ProjectService.isRunning}. A stopped project can still own a consumer on another
     * node (or one that has not joined yet); clearing its position underneath that stream would
     * split the capture anchor from the target being written.
     */
    private boolean isRunning(Project project) {
        if (Boolean.TRUE.equals(project.getEnabled())) {
            return true;
        }
        return taskStore.find(project.getId())
                .map(task -> task.getLockOwner() != null
                        && (task.getLockExpiresAt() == null
                        || task.getLockExpiresAt().isAfter(Instant.now())))
                .orElse(false);
    }

    /**
     * Projects that reference this target either as their primary Kafka target or as one of
     * the additional Kafka sinks in a fan-out project. The second reference lives inside the
     * project's sync-config JSON, not in a column, so a scan is the only way to honour the
     * edit/delete guard there. Target administration is rare enough for that scan.
     */
    private List<Project> projectsUsing(Long targetId) {
        java.util.LinkedHashMap<Long, Project> found = new java.util.LinkedHashMap<>();
        for (Project project : projects.findByTargetKafkaId(targetId)) {
            found.put(project.getId(), project);
        }
        if (objectMapper != null) {
            for (Project project : projects.findAll()) {
                if (found.containsKey(project.getId()) || project.getSyncConfig() == null
                        || !project.getSyncConfig().contains("fanoutKafkaTargetIds")) {
                    continue;
                }
                try {
                    JsonNode ids = objectMapper.readTree(project.getSyncConfig())
                            .get("fanoutKafkaTargetIds");
                    if (ids == null || !ids.isArray()) {
                        continue;
                    }
                    for (JsonNode id : ids) {
                        if (id.asLong() == targetId) {
                            found.put(project.getId(), project);
                            break;
                        }
                    }
                } catch (RuntimeException ignored) {
                    // An unreadable project config is not a reason to allow the edit; the
                    // start path will surface it. Keep scanning the other projects.
                }
            }
        }
        return new java.util.ArrayList<>(found.values());
    }

    /** Drops fan-out per-target progress and queued events after the target contract changes. */
    private void resetFanoutTargetState(Project project) {
        Long projectId = project.getId();
        if (fanoutPositions != null) {
            fanoutPositions.deleteByProjectId(projectId);
        }
        if (fanoutProgress != null) {
            fanoutProgress.deleteByProjectId(projectId);
        }
        // The local spool is dropped below; a Redis Stream would otherwise replay events
        // produced for the old broker/topic into the new endpoint before the fresh baseline.
        if (fanoutStreamCleanup != null && project.getSyncConfig() != null) {
            try {
                JsonNode root = objectMapper.readTree(project.getSyncConfig());
                JsonNode transport = root.get("fanoutTransport");
                JsonNode redisTarget = root.get("fanoutRedisTargetId");
                fanoutStreamCleanup.deleteStream(projectId,
                        transport != null && transport.isString()
                                ? transport.asString() : null,
                        redisTarget != null && !redisTarget.isNull()
                                ? redisTarget.asLong() : null);
            } catch (RuntimeException e) {
                log.warn("Could not clear the fan-out Redis stream of project {} after a"
                        + " Kafka target change: {}", projectId, e.toString());
            }
        }
        java.nio.file.Path dir = java.nio.file.Path.of("data", "fanout",
                String.valueOf(projectId));
        if (!java.nio.file.Files.isDirectory(dir)) {
            return;
        }
        try (java.util.stream.Stream<java.nio.file.Path> files =
                     java.nio.file.Files.list(dir)) {
            files.forEach(file -> {
                try {
                    java.nio.file.Files.deleteIfExists(file);
                } catch (java.io.IOException e) {
                    log.warn("Could not remove fan-out queue file {} of project {}: {}",
                            file, projectId, e.toString());
                }
            });
        } catch (java.io.IOException e) {
            log.warn("Could not clear the fan-out queue directory of project {}: {}",
                    projectId, e.toString());
        }
    }

    private static String joinNames(List<Project> projects) {
        return projects.stream().map(Project::getName)
                .reduce((a, b) -> a + ", " + b).orElse("");
    }

    private static String detailOf(Throwable e, String password) {
        String message = e.getClass().getSimpleName()
                + (e.getMessage() == null ? "" : ": " + e.getMessage());
        if (password != null && !password.isEmpty()) {
            message = message.replace(password, "***");
        }
        return message.length() > 300 ? message.substring(0, 300) : message;
    }

    public record VerifyResult(boolean ok, String messageKey, String detail) {
    }
}
