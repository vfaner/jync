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
import jakarta.persistence.UniqueConstraint;

import lombok.Getter;
import lombok.Setter;

/**
 * The last offset this project committed to Kafka for one topic partition. The consumer
 * group is the authoritative resume point; this row is the page's copy of it, written only
 * after the target transaction committed.
 */
@Entity
@Table(name = "kafka_source_offset", uniqueConstraints = {
        @UniqueConstraint(name = "uk_kafka_source_offset_partition",
                columnNames = {"project_id", "topic", "partition_no"})
})
@Getter
@Setter
public class KafkaSourceOffset {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "project_id", nullable = false)
    private Long projectId;

    @Column(nullable = false, length = 249)
    private String topic;

    @Column(name = "partition_no", nullable = false)
    private int partition;

    /** Kafka commit offset: the next record to read, not the last one applied. */
    @Column(name = "offset_value", nullable = false)
    private long offset;

    @Column(name = "updated_at")
    private Instant updatedAt;

    @PrePersist
    @PreUpdate
    void touch() {
        updatedAt = Instant.now();
    }
}
