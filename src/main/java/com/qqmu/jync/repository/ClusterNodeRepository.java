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
     * Removes rows for this logical node written before the registry key became stable.
     * Those rows carry a per-process random suffix ({@code host:port:instance}) and
     * otherwise remain as STOPPED/offline entries for the pruning week. The row stores the
     * serving port (HTTPS when the app's connector is active), while the registry key uses
     * the stable HTTP port, so both must be matched. The stable row itself is excluded by
     * node id.
     */
    @Modifying
    @Transactional
    @Query("delete from ClusterNode n where n.host = :host"
            + " and n.port in (:servingPort, :registryPort) and n.nodeId <> :nodeId")
    int deleteStaleRows(@Param("host") String host, @Param("servingPort") Integer servingPort,
                        @Param("registryPort") Integer registryPort,
                        @Param("nodeId") String nodeId);
}
