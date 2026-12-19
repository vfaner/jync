package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import jakarta.persistence.Version;

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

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

    /** Which MQ implementation this row drives. Legacy rows are Kafka. */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "mq_type", length = 16)
    private MqType mqType = MqType.KAFKA;

    /** RocketMQ producer group; blank falls back to the client id / target name. */
    @Column(name = "producer_group", length = 128)
    private String producerGroup;

    @Column(name = "access_key", length = 128)
    private String accessKey;

    @JdbcType(LongTextJdbcType.class)
    @Column(name = "secret_key_enc", length = Integer.MAX_VALUE)
    private String secretKeyEnc;

    @Column(name = "mq_namespace", length = 128)
    private String namespace;

    /** Optional RocketMQ tags; blank means no tag filter/expression. */
    @Column(name = "mq_tags", length = 256)
    private String tags;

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

    /**
     * DELETE 事件是否发送 tombstone（value 为 null，key 仍保留）。compacted topic 只有看到
     * null value 才会删除该 key；JSON DELETE 只是又一条普通记录。
     *
     * <p>Nullable on purpose: an older metadata store already has {@code kafka_target} rows,
     * and {@code ddl-auto=update} cannot add a NOT NULL column without a default there.
     * Null (a row created before this option existed) means false.
     */
    @Column(name = "tombstone_deletes")
    private Boolean tombstoneDeletes = Boolean.FALSE;

    /** Null-safe accessor for the option above; legacy rows carry null. */
    public boolean isTombstoneDeletes() {
        return Boolean.TRUE.equals(tombstoneDeletes);
    }

    /**
     * Optional UPDATE pre-image in MQ events. Off by default and nullable for legacy rows;
     * only engines that can provide a complete old row emit the additive {@code before} field.
     */
    @Column(name = "include_before")
    private Boolean includeBefore = Boolean.FALSE;

    /** Null-safe accessor; legacy rows and missing migration values mean off. */
    public boolean isIncludeBefore() {
        return Boolean.TRUE.equals(includeBefore);
    }

    /**
     * Maximum UTF-8 bytes of the optional {@code before} JSON object. 0 disables this
     * before-only cap; the overall max-request guard still protects the combined event.
     * Nullable for legacy rows; default 256 KiB when absent.
     */
    @Column(name = "before_max_bytes")
    private Integer beforeMaxBytes = 262_144;

    public int effectiveBeforeMaxBytes() {
        return beforeMaxBytes == null ? 262_144 : Math.max(0, beforeMaxBytes);
    }

    public int effectiveMaxRequestBytes() {
        return maxRequestBytes == null || maxRequestBytes <= 0
                ? 1_048_576 : maxRequestBytes;
    }

    /** Record key shape; PK_ONLY is meant for a per-table topic template. */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "key_mode", length = 32)
    private KafkaKeyMode keyMode = KafkaKeyMode.TABLE_AND_PK;

    /** JKS / PKCS12 / PEM; used for both truststore and keystore when configured. */
    @Column(name = "ssl_store_type", length = 16)
    private String sslStoreType = "JKS";

    @Column(name = "ssl_truststore_location", length = 512)
    private String sslTruststoreLocation;

    @JdbcType(LongTextJdbcType.class)
    @Column(name = "ssl_truststore_password_enc", length = Integer.MAX_VALUE)
    private String sslTruststorePasswordEnc;

    @Column(name = "ssl_keystore_location", length = 512)
    private String sslKeystoreLocation;

    @JdbcType(LongTextJdbcType.class)
    @Column(name = "ssl_keystore_password_enc", length = Integer.MAX_VALUE)
    private String sslKeystorePasswordEnc;

    @JdbcType(LongTextJdbcType.class)
    @Column(name = "ssl_key_password_enc", length = Integer.MAX_VALUE)
    private String sslKeyPasswordEnc;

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

    /** Null (legacy rows) means Kafka. */
    public MqType getMqTypeOrDefault() {
        return mqType == null ? MqType.KAFKA : mqType;
    }

    @PrePersist
    void onCreate() {
        if (this.mqType == null) {
            this.mqType = MqType.KAFKA;
        }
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
        if (this.tombstoneDeletes == null) {
            this.tombstoneDeletes = Boolean.FALSE;
        }
        if (this.includeBefore == null) {
            this.includeBefore = Boolean.FALSE;
        }
        if (this.beforeMaxBytes == null) {
            this.beforeMaxBytes = 262_144;
        }
        if (this.keyMode == null) {
            this.keyMode = KafkaKeyMode.TABLE_AND_PK;
        }
        if (this.sslStoreType == null || this.sslStoreType.isBlank()) {
            this.sslStoreType = "JKS";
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
