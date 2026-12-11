package com.qqmu.jync.model;

/**
 * The kinds of events the admin audit trail records.
 *
 * <p>Kept small on purpose: sign-ins, destructive or hard-to-attribute mutations, and the
 * trimming of either log (which otherwise erases its own accountability). The trail is
 * append-only by default; a date-based purge is itself one of these events.
 */
public enum AuditAction {
    /** A form login that succeeded. */
    LOGIN,
    /** A form login that was rejected (bad credentials, unknown user). */
    LOGIN_FAILED,
    /** A project was created or updated. */
    PROJECT_SAVE,
    /** A project and all of its sync state were deleted. */
    PROJECT_DELETE,
    /** The sync lease was force-released by hand. */
    PROJECT_FORCE_UNLOCK,
    /** A project's capture strategy was switched (v1.5.0 C2, e.g. POLLING → BINLOG_CDC). */
    PROJECT_CAPTURE_SWITCH,
    /** A CDC project's baseline was rebuilt by hand (v1.5.0 B7 one-click recovery). */
    PROJECT_CDC_REBASELINE,
    /** A database connection was created or updated. */
    DB_SAVE,
    /** A database connection was deleted. */
    DB_DELETE,
    /** Change-log history was cleared. */
    CHANGELOG_CLEAR,
    /** Change-log history on or before a chosen day was purged (open DDL tasks kept). */
    CHANGELOG_PURGE,
    /** Audit history on or before a chosen day was purged by an administrator. */
    AUDIT_PURGE,
    /** Rolled system-log archives on or before a chosen day were deleted. */
    SYSTEM_LOG_PURGE,
    /** A diagnostics bundle was exported, including logs and configuration shape. */
    DIAGNOSTICS_EXPORT,
    /** A Kafka event target was created or updated. */
    KAFKA_TARGET_SAVE,
    /** A Kafka event target was deleted. */
    KAFKA_TARGET_DELETE,
    /** A Redis cache target was created or updated. */
    REDIS_TARGET_SAVE,
    /** A Redis cache target was deleted. */
    REDIS_TARGET_DELETE,
    /** A Redis project's cache was rebuilt by hand: prefix swept, stream re-anchored, baseline rerun. */
    REDIS_REBUILD,
    /** A dedicated-migration connection was created or updated. */
    MIGRATION_CONNECTION_SAVE,
    /** A dedicated-migration connection was deleted. */
    MIGRATION_CONNECTION_DELETE,
    /** A dedicated-migration task was created or updated. */
    MIGRATION_TASK_SAVE,
    /** A dedicated-migration task was deleted. */
    MIGRATION_TASK_DELETE,
    /** A system setting was changed from the 系统配置 page (currently the HTTPS switch). */
    SYSTEM_SETTING_SAVE,
    /** A user enabled TOTP two-factor authentication on their own account. */
    TOTP_ENABLE,
    /** A user disabled TOTP two-factor authentication on their own account. */
    TOTP_DISABLE,
    /** An older session of the same user was invalidated by the per-user session cap. */
    SESSION_PREEMPTED,
    /**
     * A masked connection endpoint was revealed on the connections list. Recorded because the
     * masking policy exists for audit: "who looked at the production address" is the whole point.
     */
    CONNECTION_DETAILS_REVEAL,
    /** A configuration package was exported. */
    CONFIG_EXPORT,
    /** A configuration package was imported into this (empty) metadata database. */
    CONFIG_IMPORT,
    /** A TLS certificate was uploaded on the 系统配置 page (applies after a restart). */
    TLS_CONFIG_SAVE,
    /** The saved TLS certificate was removed on the 系统配置 page (applies after a restart). */
    TLS_CONFIG_DELETE,
    /**
     * The alerting settings were saved, including the webhook target. The detail never carries
     * the URL or any part of it: it is a bearer credential.
     */
    ALERT_CONFIG_SAVE,
    /** The external-authentication settings were saved. The detail never carries the secret. */
    EXTERNAL_AUTH_SAVE,
    /**
     * The support assistant answered one question. The detail carries the tools used, the
     * duration and the outcome — never the question or the answer text, which would copy
     * table names and error details into the append-only audit table.
     */
    AI_SUPPORT_ASK,
    /**
     * The support assistant prepared a write (start/stop/run) and the user confirmed it. The
     * detail carries the action, the resource name and the outcome — never SQL or credentials.
     */
    AI_SUPPORT_ACTION,
    /** A local account's sign-in name was changed; the resources it owned moved with it. */
    USER_RENAME,
    /** A local account was created by an administrator. */
    USER_CREATE,
    /** A local account's role was changed. */
    USER_ROLE,
    /** An administrator set a new password for another local account. */
    USER_PASSWORD_RESET,
    /** A local account's resources were handed over to another account. */
    USER_TRANSFER,
    /** A local account was deleted (only once it owned nothing). */
    USER_DELETE,
    /**
     * An ETL workflow (DAG) was created, updated or imported. The detail carries the
     * node-kind counts, never script SQL or webhook material — same rule as the assistant's
     * confirmed actions.
     */
    ETL_WORKFLOW_SAVE,
    /** An ETL workflow and its run history were deleted. */
    ETL_WORKFLOW_DELETE,
    /**
     * A workflow run was started by hand. Scheduled fires are not audited: they are not a
     * user action, and the run row already carries the trigger type.
     */
    ETL_WORKFLOW_RUN,
    /** A running workflow run was asked to stop. */
    ETL_WORKFLOW_CANCEL,
    /**
     * Legacy: the 系统配置 metadata-database connection tester wrote this before it was
     * removed. Kept so the append-only rows still load ({@code @Enumerated(STRING)} is
     * strict); nothing records it any more.
     */
    SYSTEM_DB_TEST
}
