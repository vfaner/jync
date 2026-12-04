package com.qqmu.jync.service.kafka;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.KafkaTargetForm;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.CryptoUtil;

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
    private static final long HEALTH_TTL_MS = 60_000;
    /** Shared page budget: one unreachable broker must not hold up every other row. */
    private static final long HEALTH_BUDGET_MS = 10_000;
    private static final int HEALTH_PARALLELISM = 4;
    private final Map<Long, CachedHealth> healthCache = new ConcurrentHashMap<>();

    private final KafkaTargetRepository targets;
    private final ProjectRepository projects;
    private final CryptoUtil cryptoUtil;
    private final AdminAuditService auditService;
    private final KafkaClients clients;
    private final CdcPositionStore positions;
    private final SyncTaskStore taskStore;

    public KafkaTargetService(KafkaTargetRepository targets, ProjectRepository projects,
                              CryptoUtil cryptoUtil, AdminAuditService auditService,
                              KafkaClients clients, CdcPositionStore positions,
                              SyncTaskStore taskStore) {
        this.targets = targets;
        this.projects = projects;
        this.cryptoUtil = cryptoUtil;
        this.auditService = auditService;
        this.clients = clients;
        this.positions = positions;
        this.taskStore = taskStore;
    }

    public List<KafkaTarget> findAll() {
        return targets.findAllByOrderByNameAsc();
    }

    public Optional<KafkaTarget> find(Long id) {
        return targets.findById(id);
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
            actor.requireEditable(entity.getOwnerUsername());
            List<Project> running = projects.findByTargetKafkaId(id).stream()
                    .filter(this::isRunning)
                    .toList();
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
        entity.setBootstrapServers(form.getBootstrapServers().trim());
        entity.setTopicTemplate(form.getTopicTemplate().trim());
        entity.setClientId(blankToNull(form.getClientId()));
        entity.setSecurityProtocol(normalizeProtocol(form.getSecurityProtocol()));
        entity.setSaslMechanism(normalizeMechanism(form.getSaslMechanism()));
        entity.setSaslUsername(blankToNull(form.getSaslUsername()));
        entity.setSkipFullLoad(form.isSkipFullLoad());
        entity.setCompressionType(normalizeCompression(form.getCompressionType()));
        entity.setLingerMs(form.getLingerMs() == null ? 5 : form.getLingerMs());
        entity.setMaxRequestBytes(form.getMaxRequestBytes() == null
                ? 1_048_576 : form.getMaxRequestBytes());
        entity.setDescription(blankToNull(form.getDescription()));
        if (rawPassword != null && !rawPassword.isEmpty()) {
            entity.setSaslPasswordEnc(cryptoUtil.encrypt(rawPassword));
        }

        deliveryChanged = !isNew && (!java.util.Objects.equals(previousBootstrap,
                entity.getBootstrapServers())
                || !java.util.Objects.equals(previousTopic, entity.getTopicTemplate())
                || previousSkip != entity.isSkipFullLoad());
        boolean resetBaseline = deliveryChanged;
        KafkaTarget saved = targets.save(entity);
        if (resetBaseline) {
            // A stopped project whose broker/topic/snapshot contract changed must not
            // resume at the old position: the new topic never received the old snapshot.
            // Clearing the position makes the next start run a fresh baseline.
            for (Project project : projects.findByTargetKafkaId(saved.getId())) {
                positions.delete(project.getId());
            }
        }
        healthCache.remove(saved.getId());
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
        if (projects.existsByTargetKafkaId(id)) {
            throw new IllegalStateException("error.kafka.target.inUse");
        }
        targets.deleteById(id);
        healthCache.remove(id);
        clients.evict(id);
        auditService.record(AuditAction.KAFKA_TARGET_DELETE,
                AuditDetail.of("audit.detail.kafkaTargetDelete", victim.getName()));
        log.info("Deleted Kafka target {}", id);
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
            candidates = ids.stream().map(targets::findById).flatMap(Optional::stream).toList();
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

    private void probeAll(List<KafkaTarget> pending, Map<Long, Health> results) {
        if (pending.isEmpty()) {
            return;
        }
        ExecutorService executor = Executors.newFixedThreadPool(
                Math.min(HEALTH_PARALLELISM, pending.size()), runnable -> {
                    Thread thread = new Thread(runnable, "kafka-health");
                    thread.setDaemon(true);
                    return thread;
                });
        try {
            List<Future<Health>> futures = new ArrayList<>(pending.size());
            for (KafkaTarget target : pending) {
                futures.add(executor.submit(() -> probeOne(target)));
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
        } finally {
            executor.shutdown();
        }
    }

    private Health probeOne(KafkaTarget target) {
        long started = System.nanoTime();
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
        VerifyResult result = probeTarget(target, password);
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
        try {
            String clusterId = clients.verify(target, password);
            if (KafkaTopics.isLiteral(target.getTopicTemplate())) {
                String topic = KafkaTopics.resolve(target.getTopicTemplate(), 0L, null, null);
                if (!clients.topicExists(target, password, topic)) {
                    return new VerifyResult(false, "kafka.target.verify.failed",
                            "Topic not found: " + topic);
                }
            }
            return new VerifyResult(true, "kafka.target.verify.ok", clusterId);
        } catch (RuntimeException e) {
            return new VerifyResult(false, "kafka.target.verify.failed",
                    detailOf(e, password));
        }
    }

    /** Probes a saved target with its stored credential; used by the project precheck. */
    public String probe(KafkaTarget target) {
        String password = target.getSaslPasswordEnc() == null
                || target.getSaslPasswordEnc().isBlank()
                ? null : cryptoUtil.decrypt(target.getSaslPasswordEnc());
        return clients.verify(target, password);
    }

    /** Probes the broker; a blank password on edit reuses the stored credential. */
    public VerifyResult verify(KafkaTargetForm form, String rawPassword, AccessGuard actor) {
        String password = rawPassword;
        if (form.getId() != null) {
            KafkaTarget existing = targets.findById(form.getId()).orElse(null);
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
        VerifyResult result;
        try {
            validate(form, password, form.getId() == null);
            result = probeTarget(target, password);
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
        if (form.getBootstrapServers() == null || form.getBootstrapServers().isBlank()) {
            throw new IllegalArgumentException("error.kafka.target.bootstrap.required");
        }
        if (form.getBootstrapServers().trim().length() > 512) {
            throw new IllegalArgumentException("error.kafka.target.bootstrap.too.long");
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
        if (form.getTopicTemplate() == null || form.getTopicTemplate().isBlank()) {
            throw new IllegalArgumentException("error.kafka.topic.required");
        }
        KafkaTopics.check(KafkaTopics.sample(form.getTopicTemplate()));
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
