package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Spilled LOB handles are understood only by the direct JDBC applier. Kafka/Redis encoders
 * and the wrapped-engine fan-out transport (Java serialization) cannot carry them; keeping
 * the value inline is correct and lets the transaction budget report an oversized row.
 */
class LazyLobSpillStoreTest {

    private final SyncProperties properties = new SyncProperties();
    private final LazyLobSpillStore store = new LazyLobSpillStore();

    private static SyncContext ctx(SyncConfig config) {
        return SyncContext.builder().config(config).build();
    }

    private static Project project(SyncTargetKind kind) {
        Project project = new Project();
        project.setTargetKind(kind);
        return project;
    }

    @Test
    void aDirectJdbcTargetMaySpill() {
        SyncConfig config = new SyncConfig();
        assertThat(store.get(properties, LazyLobSpillStore.spillSafe(
                project(SyncTargetKind.JDBC), ctx(config)))).isNotNull();
    }

    @Test
    void kafkaAndRedisTargetsKeepValuesInline() {
        assertThat(LazyLobSpillStore.spillSafe(project(SyncTargetKind.KAFKA),
                ctx(new SyncConfig()))).isFalse();
        assertThat(LazyLobSpillStore.spillSafe(project(SyncTargetKind.REDIS),
                ctx(new SyncConfig()))).isFalse();
    }

    @Test
    void aFanoutProjectKeepsValuesInlineForTheWrappedEngines() {
        SyncConfig config = new SyncConfig();
        config.setFanoutTargetDbIds(List.of(2L));
        assertThat(LazyLobSpillStore.spillSafe(project(SyncTargetKind.JDBC),
                ctx(config))).isFalse();
        SyncConfig kafkaFanout = new SyncConfig();
        kafkaFanout.setFanoutKafkaTargetIds(List.of(3L));
        assertThat(LazyLobSpillStore.spillSafe(project(SyncTargetKind.JDBC),
                ctx(kafkaFanout))).isFalse();
    }
}
