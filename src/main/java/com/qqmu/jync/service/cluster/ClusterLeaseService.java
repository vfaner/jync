package com.qqmu.jync.service.cluster;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlRunLock;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.repository.EtlRunLockRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncTaskRepository;

/**
 * Read-only view of the two lease tables for the cluster page.
 *
 * <p>Leases are the actual execution authority in a multi-instance deployment; showing them
 * next to the node list is what answers "which instance is running this project right now".
 * The view never writes and never releases — releasing is the drain path's job.
 */
@Service
public class ClusterLeaseService {

    /** One held (or recently expired) lease row. */
    public record LeaseView(String kind, String label, String owner, Instant expiresAt,
                            boolean live) {
    }

    private final SyncTaskRepository syncTasks;
    private final EtlRunLockRepository etlLocks;
    private final ProjectRepository projects;

    public ClusterLeaseService(SyncTaskRepository syncTasks, EtlRunLockRepository etlLocks,
                               ProjectRepository projects) {
        this.syncTasks = syncTasks;
        this.etlLocks = etlLocks;
        this.projects = projects;
    }

    @Transactional(readOnly = true)
    public List<LeaseView> activeLeases() {
        Instant now = Instant.now();
        Map<Long, String> projectNames = new HashMap<>();
        for (ProjectRepository.IdAndName row : projects.findAllIdAndName()) {
            projectNames.put(row.getId(), row.getName());
        }
        List<LeaseView> leases = new ArrayList<>();
        for (SyncTask task : syncTasks.findByLockOwnerIsNotNull()) {
            String name = projectNames.getOrDefault(task.getProjectId(),
                    "#" + task.getProjectId());
            leases.add(new LeaseView("SYNC", name, task.getLockOwner(), task.getLockExpiresAt(),
                    task.getLockExpiresAt() != null && task.getLockExpiresAt().isAfter(now)));
        }
        for (EtlRunLock lock : etlLocks.findAll()) {
            leases.add(new LeaseView("ETL", lock.getLockKey(), lock.getOwnerId(),
                    lock.getExpiresAt(),
                    lock.getExpiresAt() != null && lock.getExpiresAt().isAfter(now)));
        }
        leases.sort(Comparator.comparing(LeaseView::kind)
                .thenComparing(LeaseView::label, Comparator.nullsLast(String::compareTo)));
        return leases;
    }
}
