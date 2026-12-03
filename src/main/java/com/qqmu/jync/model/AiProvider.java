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

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * An AI endpoint used to draft stored-procedure conversions.
 *
 * <p>Several may be configured but at most one is {@link #enabled}; the enabled one is what
 * {@link com.qqmu.jync.service.ai.AiProviderService#activeProvider()} hands out. Exclusivity is
 * enforced in the service inside a transaction, not in the browser, so two open tabs cannot
 * both switch one on.
 *
 * <p>The last probe result is stored rather than re-probed on render. Listing providers must
 * not reach out to the network: this tool's headline guarantee is that it works on an isolated
 * intranet and makes no outbound request unless asked to.
 */
@Entity
@Table(name = "ai_provider")
@Getter
@Setter
public class AiProvider {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(nullable = false, length = 32)
    private AiProtocol protocol = AiProtocol.OPENAI;

    /** Endpoint root, e.g. {@code https://api.deepseek.com/v1} or an intranet address. */
    @Column(name = "base_url", length = 512)
    private String baseUrl;

    @Column(length = 128)
    private String model;

    /** Stored encrypted; see {@link com.qqmu.jync.util.CryptoUtil}. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "api_key_enc", length = Integer.MAX_VALUE)
    private String apiKey;

    /** At most one row is enabled at a time. */
    @Column(nullable = false)
    private boolean enabled = false;

    @Column(name = "max_tokens")
    private Integer maxTokens = 4096;

    /**
     * 深度思考档位;null 与 {@link AiReasoningEffort#DEFAULT} 同义,即"一个参数都不发"。
     *
     * <p>可空是设计的一部分:加这一列之前存档的供应商读出来就是 null,行为与改动前
     * 一字不差 —— 新功能不该悄悄改变任何一个已有端点的请求。
     */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "reasoning_effort", length = 16)
    private AiReasoningEffort reasoningEffort = AiReasoningEffort.DEFAULT;

    /**
     * Applied to both the connect and the request phase. A conversion is one large
     * completion, so the default is generous compared with a JDBC probe.
     */
    @Column(name = "timeout_seconds")
    private Integer timeoutSeconds = 60;

    @Column(name = "last_test_at")
    private Instant lastTestAt;

    /** Null means never probed, which the UI shows differently from a failure. */
    @Column(name = "last_test_ok")
    private Boolean lastTestOk;

    @Column(name = "last_test_message", length = 512)
    private String lastTestMessage;

    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "updated_at")
    private Instant updatedAt;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }
}
