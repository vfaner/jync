package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import jakarta.persistence.Version;

import org.hibernate.annotations.JdbcType;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * A Kafka cluster used only as a {@link SyncTargetKind#KAFKA} target.
 *
 * <p>Jync publishes CDC changes as JSON events; it never consumes from Kafka and never creates
 * the target's business topics beyond what the broker's auto-create policy allows. The
 * credential lives only in {@link #saslPasswordEnc}; the edit form never receives it.
 */
@Entity
@Table(name = "kafka_target", uniqueConstraints = {
        @UniqueConstraint(name = "uk_kafka_target_name", columnNames = "name")
})
@Getter
@Setter
public class KafkaTarget {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    @Column(name = "bootstrap_servers", nullable = false, length = 512)
    private String bootstrapServers;

    /**
     * Topic name or template. Supported placeholders: {@code {table}}, {@code {schema}} and
     * {@code {projectId}}; no placeholder means one topic for every table.
     */
    @Column(name = "topic_template", nullable = false, length = 255)
    private String topicTemplate = "jync-changes";

    @Column(name = "client_id", length = 128)
    private String clientId;

    /** PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL. */
    @Column(name = "security_protocol", nullable = false, length = 32)
    private String securityProtocol = "PLAINTEXT";

    /** PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512; null for PLAINTEXT and SSL. */
    @Column(name = "sasl_mechanism", length = 32)
    private String saslMechanism;

    @Column(name = "sasl_username", length = 255)
    private String saslUsername;

    @JdbcType(LongTextJdbcType.class)
    @Column(name = "sasl_password_enc", length = Integer.MAX_VALUE)
    private String saslPasswordEnc;

    /**
     * When true a fresh consumer records its starting position and starts streaming without
     * publishing the existing rows as SNAPSHOT events. Default false: the first start emits a
     * snapshot, then the changes after it.
     */
    @Column(name = "skip_full_load", nullable = false)
    private boolean skipFullLoad;

    /** none / lz4 / snappy / gzip / zstd; lz4 is a low-CPU throughput default. */
    @Column(name = "compression_type", length = 16)
    private String compressionType = "lz4";

    /** Producer linger; a few milliseconds lets the client form batches without adding latency. */
    @Column(name = "linger_ms")
    private Integer lingerMs = 5;

    /** Producer max.request.size; broker message.max.bytes still has the final say. */
    @Column(name = "max_request_bytes")
    private Integer maxRequestBytes = 1_048_576;

    @Column(length = 512)
    private String description;

    /**
     * The account that created this resource; never bound from a form — see
     * {@link com.qqmu.jync.service.auth.AccessGuard}.
     */
    @Column(name = "owner_username", length = 64)
    private String ownerUsername;

    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "updated_at")
    private Instant updatedAt;

    @Version
    @Column(name = "opt_version")
    private Long optVersion;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
        if (this.topicTemplate == null || this.topicTemplate.isBlank()) {
            this.topicTemplate = "jync-changes";
        }
        if (this.securityProtocol == null || this.securityProtocol.isBlank()) {
            this.securityProtocol = "PLAINTEXT";
        }
        if (this.compressionType == null || this.compressionType.isBlank()) {
            this.compressionType = "lz4";
        }
        if (this.lingerMs == null || this.lingerMs < 0) {
            this.lingerMs = 5;
        }
        if (this.maxRequestBytes == null || this.maxRequestBytes <= 0) {
            this.maxRequestBytes = 1_048_576;
        }
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }
}
