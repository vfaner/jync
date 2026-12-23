package com.qqmu.jync.service.alert;

import java.time.Instant;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AlertRecovery;
import com.qqmu.jync.repository.AlertRecoveryRepository;

/** Alert recovery history queries and fixed-window retention. */
@Service
public class AlertRecoveryService {

    /** Recovery history is low-volume; keep the same 180-day window as other logs. */
    public static final int RETENTION_DAYS = 180;

    private final AlertRecoveryRepository repository;

    public AlertRecoveryService(AlertRecoveryRepository repository) {
        this.repository = repository;
    }

    @Transactional(readOnly = true)
    public Page<AlertRecovery> page(Pageable pageable) {
        return repository.findAllByOrderByRecoveredAtDescIdDesc(pageable);
    }

    @Transactional(readOnly = true)
    public long countBetween(Instant since, Instant until, Long projectId) {
        return repository.countBetweenScoped(since, until, projectId);
    }

    @Transactional
    public int pruneBefore(Instant cutoff) {
        return cutoff == null ? 0 : repository.deleteBefore(cutoff);
    }
}
