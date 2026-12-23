package com.qqmu.jync.service.settings;

/** Keys this application stores in {@code system_setting}. */
public enum SystemSettingKey {

    /** Whether plaintext requests are refused; see {@link RequireHttpsResolver}. */
    SECURITY_REQUIRE_HTTPS("security.require-https"),

    /** Whether Jync asks GitHub/Gitee for newer releases; see {@code UpdateCheckResolver}. */
    UPDATE_CHECK_ENABLED("update-check.enabled"),

    /**
     * How much of a connection's endpoint is shown: {@code full} / {@code masked} /
     * {@code strict}; see {@link ConnectionDetailsPolicy}. Stored as a raw string because the
     * boolean accessors of this enum cannot express three states.
     */
    SECURITY_CONNECTION_DETAILS("security.connection-details"),

    /**
     * 存储加密与摘要套件：{@code default} 或 {@code gm}；见 {@link CryptoSuiteResolver}。
     * Raw string for the same reason as the connection-details level.
     */
    SECURITY_CRYPTO_SUITE("security.crypto-suite"),

    /** Whether the AI assistant is on; see {@code AiAvailability}. */
    AI_ENABLED("ai.enabled"),

    /**
     * Whether this node registers itself in the cluster registry and writes heartbeats; see
     * {@code ClusterEnabledResolver}. Stored in the shared metadata store, so one save on
     * 集群管理 reaches every node sharing that store.
     */
    CLUSTER_ENABLED("cluster.enabled"),

    /** Whether ETL workflows may call external HTTP/API nodes. */
    ETL_WORKFLOW_HTTP_ENABLED("etl.workflow.http-enabled"),

    /** Whether ETL workflows may run SQL write-back nodes. */
    ETL_WORKFLOW_SCRIPT_ENABLED("etl.workflow.script-enabled"),

    /**
     * Local one-time marker: the {@code ops} account has already been seeded or deliberately
     * skipped. Excluded from configuration packages — it is machine state, not configuration.
     * Every {@code seed.*} key shares that rule.
     */
    LOCAL_OPS_SEEDED("seed.local-ops"),

    /** Scheduled report history kept per report (10–5000, default 100). */
    REPORT_HISTORY_MAX_ROWS("report.history-max-rows"),

    /** Scheduled report history retention in days (1–3650, default 180). */
    REPORT_HISTORY_RETENTION_DAYS("report.history-retention-days");

    private final String key;

    SystemSettingKey(String key) {
        this.key = key;
    }

    public String key() {
        return key;
    }
}
