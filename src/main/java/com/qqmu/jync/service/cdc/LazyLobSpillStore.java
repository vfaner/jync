package com.qqmu.jync.service.cdc;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.lob.LobSpillStore;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Lazily creates the single LOB spill store a CDC consumer shares across its engines.
 *
 * <p>{@link #get} returns {@code null} when LOB streaming is switched off, so every caller
 * can treat "no spilling" as a null store instead of re-checking the flag. The double-checked
 * creation keeps one store per consumer even if two engines first ask concurrently.
 */
final class LazyLobSpillStore {

    private volatile LobSpillStore store;

    LobSpillStore get(SyncProperties properties, boolean spillSafe) {
        if (!spillSafe || !properties.getLob().isStreamingEnabled()) {
            return null;
        }
        LobSpillStore current = store;
        if (current == null) {
            synchronized (this) {
                current = store;
                if (current == null) {
                    current = LobSpillStore.from(properties);
                    store = current;
                }
            }
        }
        return current;
    }

    /**
     * Whether a spilled value can reach this project's targets unchanged. Only the direct
     * JDBC applier binds LobValue; the Kafka/Redis encoders and the wrapped-engine fan-out
     * transport (Java serialization) cannot. Keeping the value inline is slower for huge
     * LOBs but correct: the transaction budget then trips with a clear error instead of a
     * parked/ silently-skipped row.
     */
    static boolean spillSafe(Project project, SyncContext ctx) {
        if (project == null || project.getTargetKindOrDefault() != SyncTargetKind.JDBC) {
            return false;
        }
        SyncConfig config = ctx == null ? null : ctx.getConfig();
        if (config == null) {
            return true;
        }
        return (config.getFanoutTargetDbIds() == null
                    || config.getFanoutTargetDbIds().isEmpty())
                && (config.getFanoutKafkaTargetIds() == null
                    || config.getFanoutKafkaTargetIds().isEmpty());
    }
}
