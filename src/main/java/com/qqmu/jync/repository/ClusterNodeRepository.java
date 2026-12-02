package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ClusterNode;

public interface ClusterNodeRepository extends JpaRepository<ClusterNode, String> {

    /** Oldest first: the node list reads like a join order, new arrivals at the bottom. */
    List<ClusterNode> findAllByOrderByStartedAtAsc();

    /**
     * Removes rows of nodes that stopped heartbeating long ago. A crashed node keeps its row
     * for the visibility window (the page shows it as offline); one that has been gone this
     * long is noise.
     */
    @Modifying
    @Transactional
    @Query("delete from ClusterNode n where n.heartbeatAt < :before")
    int deleteByHeartbeatAtBefore(@Param("before") Instant before);
}
