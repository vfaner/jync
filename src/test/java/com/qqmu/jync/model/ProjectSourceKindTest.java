package com.qqmu.jync.model;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Legacy rows (no {@code source_kind}) must keep every reader on the JDBC branch. */
class ProjectSourceKindTest {

    @Test
    void aProjectWithoutSourceKindReadsAsJdbc() {
        Project project = new Project();

        assertThat(project.getSourceKind()).isNull();
        assertThat(project.getSourceKindOrDefault()).isEqualTo(SyncSourceKind.JDBC);
    }

    @Test
    void aKafkaSourceKeepsItsDeclaredKind() {
        Project project = new Project();
        project.setSourceKind(SyncSourceKind.KAFKA);

        assertThat(project.getSourceKindOrDefault()).isEqualTo(SyncSourceKind.KAFKA);
    }

    @Test
    void aRocketMqSourceKeepsItsDeclaredKind() {
        Project project = new Project();
        project.setSourceKind(SyncSourceKind.ROCKETMQ);

        assertThat(project.getSourceKindOrDefault()).isEqualTo(SyncSourceKind.ROCKETMQ);
    }
}
