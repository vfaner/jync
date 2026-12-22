package com.qqmu.jync.service.alert;

import java.util.Locale;

import com.qqmu.jync.service.openapi.OpenApiEvent;

/**
 * The completion events a human channel may be told about. Success only: failures are the
 * alert categories' job. Each entry maps a tick in the settings to the event type the
 * engines already publish for the Open API, so no new signal source exists.
 */
public enum AlertCompletionKind {

    BASELINE_DONE(OpenApiEvent.BASELINE_DONE),
    ETL_RUN_FINISHED(OpenApiEvent.ETL_RUN_FINISHED),
    ETL_BATCH_RUN_FINISHED(OpenApiEvent.ETL_BATCH_RUN_FINISHED),
    WORKFLOW_RUN_FINISHED(OpenApiEvent.WORKFLOW_RUN_FINISHED),
    PROJECT_RUN_FINISHED(OpenApiEvent.PROJECT_RUN_FINISHED),
    MIGRATION_RUN_FINISHED(OpenApiEvent.MIGRATION_RUN_FINISHED);

    private final String eventType;

    AlertCompletionKind(String eventType) {
        this.eventType = eventType;
    }


    /** The settings CSV token (enum name) for one event type, or null when it is not ours. */
    public static AlertCompletionKind of(String eventType) {
        for (AlertCompletionKind kind : values()) {
            if (kind.eventType.equals(eventType)) {
                return kind;
            }
        }
        return null;
    }

    public static AlertCompletionKind parse(String token) {
        if (token == null) {
            return null;
        }
        try {
            return valueOf(token.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
