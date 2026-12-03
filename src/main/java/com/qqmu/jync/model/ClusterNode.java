package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * One Jync instance's row in the cluster registry.
 *
 * <p>The row is written only when {@code sync.cluster.enabled} is on. It carries no execution
 * authority — leases do that — so a stale or wrong row can never make two nodes run the same
 * project; it exists so an administrator can see which instances are alive and which leases
 * they hold. {@code state} is stored as text (ACTIVE / DRAINING / STOPPED) rather than an enum
 * column: the metadata store's enum handling differs across H2 / MySQL / PostgreSQL / Oracle
 * and a free string needs no check-constraint migration.
 */
@Entity
@Table(name = "jync_cluster_node")
@Getter
@Setter
@NoArgsConstructor
public class ClusterNode {

    /**
     * {@code host:HTTP port:instance} — the process key, so two cloned live hosts cannot
     * overwrite one row. Startup removes this host's stale rows; the HTTP port stays in the
     * key when the serving HTTPS port changes. Lease owners use the same process-style key.
     */
    @Id
    @Column(name = "node_id", nullable = false, length = 160)
    private String nodeId;

    @Column(name = "host", length = 160)
    private String host;

    @Column(name = "port")
    private Integer port;

    /** The Jync version this node runs, so a rolling upgrade is visible in the list. */
    @Column(name = "version", length = 64)
    private String version;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "heartbeat_at")
    private Instant heartbeatAt;

    /** ACTIVE / DRAINING / STOPPED. */
    @Column(name = "state", length = 16)
    private String state;

    /**
     * Legacy reserved column from an intermediate build. Kept mapped even though nothing
     * reads it: Hibernate ddl-auto=update never drops columns, and that store's
     * {@code scheduler_leader NOT NULL} would reject every new registry INSERT.
     */
    @Column(name = "scheduler_leader", nullable = false)
    private Boolean schedulerLeader = false;
}
