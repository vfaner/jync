package com.qqmu.jync.service.auth;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.servlet.http.HttpSession;
import jakarta.servlet.http.HttpSessionEvent;
import jakarta.servlet.http.HttpSessionListener;

import org.springframework.stereotype.Component;

import com.qqmu.jync.service.settings.SecurityPolicyService;

/**
 * Enforces the per-user session cap from 系统配置 → 安全加固 (0 = unlimited).
 *
 * <p>A map of live sessions per user, populated at sign-in and pruned on logout/destruction.
 * When the cap is reached the oldest session is invalidated — the new sign-in wins, which is
 * the least surprising rule for an administrator who just authenticated. The cap is read at
 * sign-in time, so changing it applies to the next login rather than retroactively.
 */
@Component
public class SessionLimitService implements HttpSessionListener {

    private final Map<String, Deque<HttpSession>> sessions = new ConcurrentHashMap<>();
    private final SecurityPolicyService policy;
    /** Optional so hand-built tests keep the one-arg constructor. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.AdminAuditService audit;

    public SessionLimitService(SecurityPolicyService policy) {
        this.policy = policy;
    }

    /** Registers the session and expires the oldest ones when the cap is exceeded. */
    public void onLogin(HttpSession session, String username) {
        if (username == null || session == null) {
            return;
        }
        int max = policy.policy().maxSessionsPerUser();
        Deque<HttpSession> deque = sessions.computeIfAbsent(username, k -> new ArrayDeque<>());
        synchronized (deque) {
            deque.removeIf(s -> s.equals(session) || !isAlive(s));
            // Always register the session even when the cap is unlimited: forgetUser is
            // the password-reset / role-change eviction path and must still see live
            // sessions when maxSessionsPerUser is 0.
            while (max > 0 && deque.size() >= max) {
                HttpSession oldest = deque.pollFirst();
                if (oldest != null && !oldest.equals(session)) {
                    try {
                        oldest.invalidate();
                        // 等保叙事里「会话被顶」也是一次安全相关事件：谁的第几个会话
                        // 在什么时刻被新登录挤掉，要能从事后审计里读到。
                        if (audit != null) {
                            try {
                                audit.record(com.qqmu.jync.model.AuditAction.SESSION_PREEMPTED,
                                        com.qqmu.jync.service.audit.AuditDetail.of(
                                                "audit.detail.sessionPreempted", username));
                            } catch (RuntimeException auditDown) {
                                // Losing the preemption note must not fail the sign-in that
                                // caused it; the invalidated session is the security fact.
                                org.slf4j.LoggerFactory.getLogger(SessionLimitService.class)
                                        .debug("Session-preemption audit skipped: {}",
                                                auditDown.toString());
                            }
                        }
                    } catch (IllegalStateException alreadyGone) {
                        // Another thread invalidated it between the poll and the call.
                    }
                }
            }
            deque.addLast(session);
        }
    }

    /**
     * Invalidates every live session of a user — after an administrator resets a password a
     * suspected hijacker's session must not outlive the new credential. {@code keep} excludes
     * one session (the administrator's own, when resetting from inside a session).
     */
    public void forgetUser(String username, HttpSession keep) {
        Deque<HttpSession> deque = sessions.remove(username);
        if (deque == null) {
            return;
        }
        Deque<HttpSession> kept = new ArrayDeque<>();
        synchronized (deque) {
            for (HttpSession session : deque) {
                if (keep != null && session.equals(keep)) {
                    kept.addLast(session);
                    continue;
                }
                try {
                    session.invalidate();
                } catch (IllegalStateException alreadyGone) {
                    // Destroyed between the snapshot and the invalidation.
                }
            }
        }
        if (!kept.isEmpty()) {
            sessions.put(username, kept);
        }
    }

    /** Removes a destroyed session from every user's list. */
    public void forget(HttpSession session) {
        sessions.values().forEach(deque -> {
            synchronized (deque) {
                deque.remove(session);
            }
        });
    }

    @Override
    public void sessionDestroyed(HttpSessionEvent event) {
        forget(event.getSession());
    }

    private static boolean isAlive(HttpSession session) {
        try {
            session.getCreationTime();
            return true;
        } catch (IllegalStateException invalidated) {
            return false;
        }
    }
}
