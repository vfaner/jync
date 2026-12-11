package com.qqmu.jync.controller;

import java.util.List;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.repository.AppUserRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.MfaGateFilter;
import com.qqmu.jync.service.auth.TotpService;
import com.qqmu.jync.service.settings.SecurityPolicyService;
import com.qqmu.jync.util.AuditOrigin;

/**
 * TOTP enrolment (account page) and the second login step.
 *
 * <p>The password step already established the session; this controller only flips the
 * session marker that {@link MfaGateFilter} requires. Codes are verified against the secret
 * decrypted with {@code CryptoUtil}, recovery codes are single-use.
 */
@Controller
public class TotpController {

    private final AppUserRepository users;
    private final com.qqmu.jync.service.auth.AppUserService appUsers;
    private final TotpService totp;
    private final SecurityPolicyService policy;
    private final AdminAuditService audit;

    public TotpController(AppUserRepository users,
                          com.qqmu.jync.service.auth.AppUserService appUsers,
                          TotpService totp, SecurityPolicyService policy,
                          AdminAuditService audit) {
        this.users = users;
        this.appUsers = appUsers;
        this.totp = totp;
        this.policy = policy;
        this.audit = audit;
    }

    // ── second login step ───────────────────────────────────────────────

    @GetMapping("/login/otp")
    public String otpPage(Model model) {
        model.addAttribute("username", AccessGuard.current().username());
        return "login-otp";
    }

    @PostMapping("/login/otp")
    public String verify(@RequestParam(required = false) String code,
                         HttpSession session, RedirectAttributes flash) {
        String username = AccessGuard.current().username();
        if (username == null) {
            return "redirect:/login";
        }
        AppUser user = users.findByUsername(username).orElse(null);
        if (user == null || !user.isTotpEnabled()) {
            return "redirect:/logout";
        }
        // Per-user, cross-session lock: a session-scoped counter reset on every logout,
        // so an attacker could farm 6-digit codes five attempts per session at a time.
        if (totp.isOtpLocked(username)) {
            flash.addFlashAttribute("error", "account.error.mfaLocked");
            return "redirect:/login/otp";
        }
        String secret = totp.decryptSecret(user.getTotpSecret());
        boolean ok = totp.verify(secret, code, java.time.Instant.now());
        if (!ok && user.getRecoveryHashes() != null && code != null) {
            ok = consumeRecovery(username, code);
        }
        if (!ok) {
            totp.registerOtpFailure(username);
            flash.addFlashAttribute("error", "account.error.mfaInvalid");
            return "redirect:/login/otp";
        }
        totp.clearOtpFailures(username);
        session.setAttribute(MfaGateFilter.SESSION_FLAG, Boolean.TRUE);
        return "redirect:/";
    }

    /** Per-user lock stripes for recovery-code consumption; bounded by the local user table. */
    private final java.util.concurrent.ConcurrentHashMap<String, Object> recoveryLocks =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Consuming a recovery code is a read-modify-write on the stored hash list: two
     * concurrent second-factor posts carrying the same code would both match the same
     * snapshot and both save, letting one single-use code through two sessions. The
     * fresh read inside the per-user lock makes the loser see the shortened list and
     * fail. Single-instance scope, same as the OTP attempt lockout.
     */
    private boolean consumeRecovery(String username, String code) {
        Object lock = recoveryLocks.computeIfAbsent(username, key -> new Object());
        synchronized (lock) {
            AppUser fresh = users.findByUsername(username).orElse(null);
            if (fresh == null || fresh.getRecoveryHashes() == null) {
                return false;
            }
            String remaining = totp.consumeRecovery(fresh.getRecoveryHashes(), code);
            if (remaining == null) {
                return false;
            }
            fresh.setRecoveryHashes(remaining.isEmpty() ? null : remaining);
            users.save(fresh);
            return true;
        }
    }

    // ── enrolment ───────────────────────────────────────────────────────

    @GetMapping("/account/totp")
    public String page(Model model) {
        AppUser user = currentUser();
        model.addAttribute("totpEnabled", user != null && user.isTotpEnabled());
        model.addAttribute("mfaPolicy", policy.policy().mfa().name());
        return "account-totp";
    }

    @PostMapping("/account/totp/start")
    public String start(@RequestParam(required = false) String password,
                        RedirectAttributes flash) {
        if (!requirePassword(password, flash)) {
            return "redirect:/account/totp";
        }
        AppUser user = currentUser();
        if (user == null) {
            return "redirect:/logout";
        }
        String secret = totp.newSecret();
        user.setTotpSecret(totp.encryptSecret(secret));
        user.setTotpEnabled(false);
        users.save(user);
        // One-shot display: the secret and its otpauth URI travel as flash attributes.
        flash.addFlashAttribute("pendingSecret", secret);
        flash.addFlashAttribute("otpauthUri",
                totp.otpauthUri("Jync", user.getUsername(), secret));
        return "redirect:/account/totp";
    }

    @PostMapping("/account/totp/confirm")
    public String confirm(@RequestParam(required = false) String code,
                          RedirectAttributes flash) {
        AppUser user = currentUser();
        if (user == null || user.getTotpSecret() == null) {
            flash.addFlashAttribute("error", "account.error.mfaInvalid");
            return "redirect:/account/totp";
        }
        String secret = totp.decryptSecret(user.getTotpSecret());
        if (!totp.verify(secret, code, java.time.Instant.now())) {
            flash.addFlashAttribute("error", "account.error.mfaInvalid");
            return "redirect:/account/totp";
        }
        List<String> recovery = totp.newRecoveryCodes();
        user.setTotpEnabled(true);
        user.setRecoveryHashes(totp.storeRecovery(recovery));
        users.save(user);
        audit.record(AuditAction.TOTP_ENABLE,
                AuditDetail.of("audit.detail.totpEnable", user.getUsername()),
                user.getUsername());
        flash.addFlashAttribute("recoveryCodes", recovery);
        flash.addFlashAttribute("message", "msg.account.totpEnabled");
        return "redirect:/account/totp";
    }

    @PostMapping("/account/totp/disable")
    public String disable(@RequestParam(required = false) String password,
                          RedirectAttributes flash) {
        if (!requirePassword(password, flash)) {
            return "redirect:/account/totp";
        }
        AppUser user = currentUser();
        if (user == null) {
            return "redirect:/logout";
        }
        user.setTotpEnabled(false);
        user.setTotpSecret(null);
        user.setRecoveryHashes(null);
        users.save(user);
        audit.record(AuditAction.TOTP_DISABLE,
                AuditDetail.of("audit.detail.totpDisable", user.getUsername()),
                user.getUsername());
        flash.addFlashAttribute("message", "msg.account.totpDisabled");
        return "redirect:/account/totp";
    }

    private boolean requirePassword(String password, RedirectAttributes flash) {
        String username = AccessGuard.current().username();
        if (username == null || !appUsers.matchesPassword(username, password)) {
            flash.addFlashAttribute("error", "account.error.wrongCurrent");
            return false;
        }
        return true;
    }

    private AppUser currentUser() {
        String username = AccessGuard.current().username();
        return username == null ? null : users.findByUsername(username).orElse(null);
    }
}
