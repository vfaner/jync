package com.qqmu.jync.service.cdc;

import java.util.List;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;

/**
 * Target capabilities that govern whether partial row images (a CDC stream missing
 * unchanged columns) can be applied safely.
 *
 * <p>Only a single direct JDBC target has an update-only statement path that leaves
 * omitted target columns untouched. Fan-out transports, Redis projections and
 * Kafka/RocketMQ targets carry complete-row events: a partial image published there would
 * either overwrite omitted fields with NULL (JSON/event consumers) or break the event
 * contract, so those targets keep the skip-and-count behaviour.
 */
public final class CdcTargetCapabilities {

    private CdcTargetCapabilities() {
    }

    public static boolean supportsPartialUpdates(Project project, SyncConfig config) {
        if (project == null || project.getTargetKindOrDefault() != SyncTargetKind.JDBC) {
            return false;
        }
        if (config == null) {
            return true;
        }
        return isEmpty(config.getFanoutTargetDbIds())
                && isEmpty(config.getFanoutKafkaTargetIds());
    }

    private static boolean isEmpty(List<Long> ids) {
        return ids == null || ids.isEmpty();
    }
}
