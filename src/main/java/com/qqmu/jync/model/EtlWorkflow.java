package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/**
 * A DAG of existing ETL tasks: nodes reference tasks, edges order them.
 *
 * <p>The workflow is pure orchestration — extraction SQL, targets, write modes and checkpoints
 * stay on the referenced tasks, so a task keeps its precheck, run history and CSV/template
 * identity and can be a node of more than one workflow. A batch is still the "one connection
 * pair, one cron, sequential members" shape; a workflow is the "these steps depend on those"
 * shape, with independent branches running in parallel.
 */
@Entity
@Table(name = "etl_workflow")
@Getter
@Setter
public class EtlWorkflow {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    @Column(length = 512)
    private String description;

    /** Cron of the whole DAG; null means manual runs only. */
    @Column(name = "cron_expression", length = 128)
    private String cronExpression;

    @Column(nullable = false)
    private Boolean enabled = false;

    @Column(name = "owner_username", length = 64)
    private String ownerUsername;

    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "updated_at")
    private Instant updatedAt;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        if (createdAt == null) {
            createdAt = now;
        }
        updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        updatedAt = Instant.now();
    }
}
