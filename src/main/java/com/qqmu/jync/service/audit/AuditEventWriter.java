package com.qqmu.jync.service.audit;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AuditEvent;
import com.qqmu.jync.repository.AuditEventRepository;

/**
 * Persists one audit row in its own transaction.
 *
 * <p>The hash chain is only as good as the visibility of its tip: {@link AdminAuditService}
 * serialises writers with a lock, but a row committed when the *caller's* transaction ends
 * (after the lock is released) is invisible to the next writer under READ COMMITTED — two
 * threads would both chain onto the same old tip and fork. REQUIRES_NEW commits the row
 * before the lock is released, so the next writer always sees the true tip. The trade is
 * deliberate: an audit row survives a caller rollback, which for an audit trail is the safer
 * direction.
 */
@Component
public class AuditEventWriter {

    private final AuditEventRepository repository;

    public AuditEventWriter(AuditEventRepository repository) {
        this.repository = repository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public AuditEvent save(AuditEvent event) {
        return repository.save(event);
    }
}
