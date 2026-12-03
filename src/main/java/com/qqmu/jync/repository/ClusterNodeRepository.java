package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.ClusterNode;

@Transactional(readOnly = true)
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

    /**
     * Removes this host's stopped/expired predecessor rows at startup. A live cloned peer
     * has a fresh heartbeat and is left alone; the current process row is excluded by id.
     */
    @Modifying
    @Transactional
    @Query("delete from ClusterNode n where n.host = :host and n.nodeId <> :nodeId"
            + " and (n.state = 'STOPPED' or n.heartbeatAt is null or n.heartbeatAt < :before)")
    int deleteStaleRows(@Param("host") String host, @Param("nodeId") String nodeId,
                        @Param("before") Instant before);
}
