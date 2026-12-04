package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.KafkaSourceOffset;

@Transactional(readOnly = true)
public interface KafkaSourceOffsetRepository extends JpaRepository<KafkaSourceOffset, Long> {

    List<KafkaSourceOffset> findByProjectIdOrderByTopicAscPartitionAsc(Long projectId);

    Optional<KafkaSourceOffset> findByProjectIdAndTopicAndPartition(Long projectId,
                                                                     String topic,
                                                                     int partition);

    @Transactional
    void deleteByProjectId(Long projectId);
}
