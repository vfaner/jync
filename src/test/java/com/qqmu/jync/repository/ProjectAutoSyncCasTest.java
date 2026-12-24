package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;

import com.qqmu.jync.model.Project;

/** The timestamp compare-and-set behind auto-sync's config delta write. */
@DataJpaTest
class ProjectAutoSyncCasTest {

    @Autowired private ProjectRepository projects;
    @Autowired private JdbcTemplate jdbc;

    @Test
    void updateOnlySucceedsWhileTheRowTimestampMatchesTheReadSnapshot() {
        Project project = new Project();
        project.setName("prod");
        project = projects.saveAndFlush(project);
        Instant expected = project.getUpdatedAt();
        Instant firstWrite = Instant.now().plusSeconds(1);

        assertThat(projects.compareAndSetSyncConfig(project.getId(), expected, firstWrite,
                "{\"autoSyncKnownTables\":[\"A\"]}")).isEqualTo(1);
        assertThat(projects.compareAndSetSyncConfig(project.getId(), expected,
                firstWrite.plusSeconds(1), "{\"autoSyncKnownTables\":[\"B\"]}")).isZero();
        Project stored = projects.findById(project.getId()).orElseThrow();
        assertThat(stored.getSyncConfig())
                .isEqualTo("{\"autoSyncKnownTables\":[\"A\"]}");
        // Compare against the timestamp as the database persisted it (six-digit precision).
        Instant storedUpdatedAt = stored.getUpdatedAt();
        assertThat(projects.compareAndSetSyncConfig(project.getId(), storedUpdatedAt,
                firstWrite.plusSeconds(1), "{\"autoSyncKnownTables\":[\"B\"]}")).isEqualTo(1);
    }

    @Test
    void legacyNullTimestampCanBeClaimedAndThenComparedNormally() {
        Project project = new Project();
        project.setName("legacy");
        project = projects.saveAndFlush(project);
        jdbc.update("update project set updated_at = null where id = ?", project.getId());
        Instant now = Instant.now();

        assertThat(projects.compareAndSetSyncConfig(project.getId(), null, now, "{}"))
                .isEqualTo(1);
        assertThat(projects.compareAndSetSyncConfig(project.getId(), null,
                now.plusSeconds(1), "{}")).isZero();
        Instant storedUpdatedAt = projects.findById(project.getId()).orElseThrow()
                .getUpdatedAt();
        assertThat(projects.compareAndSetSyncConfig(project.getId(), storedUpdatedAt,
                now.plusSeconds(1), "{}")).isEqualTo(1);
    }
}
