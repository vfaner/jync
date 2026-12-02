package com.qqmu.jync.controller;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.auth.UserAdminService;

/**
 * Administrator's user page: local accounts and their sign-in names.
 *
 * <p>Admin-only (see {@code SecurityConfig.ADMIN_ONLY_GET} / {@code ADMIN_ONLY_POST}). External
 * (OA/SSO/header) users are session-only and never appear here — their names come from the
 * portal.
 */
@Controller
@RequestMapping("/users")
public class UserAdminController {

    private final UserAdminService service;

    public UserAdminController(UserAdminService service) {
        this.service = service;
    }

    @GetMapping
    public String list(@AuthenticationPrincipal SyncUserDetails principal, Model model) {
        model.addAttribute("users", service.listSummaries());
        model.addAttribute("currentUserId", principal == null ? null : principal.getId());
        return "users";
    }

    /**
     * Renames one account and migrates everything it owns.
     *
     * <p>Renaming yourself ends the session: the principal carries the old name, so it would no
     * longer match the migrated owner rows (and the login form is the only way to take the new
     * one). Other users are told to sign in again; there is no session registry to evict them.
     */
    @PostMapping("/rename")
    public String rename(@AuthenticationPrincipal SyncUserDetails principal,
                         @RequestParam long id,
                         @RequestParam(required = false) String newUsername,
                         RedirectAttributes flash,
                         HttpServletRequest request) {
        boolean self = principal != null && principal.getId() != null
                && principal.getId() == id;
        try {
            service.rename(id, newUsername, actor(principal));
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/users";
        } catch (DataIntegrityViolationException e) {
            // A concurrent administrator took the name between the check and the flush.
            flash.addFlashAttribute("error", "error.user.username.exists");
            return "redirect:/users";
        }
        if (self) {
            endSession(request);
            return "redirect:/login/local?renamed";
        }
        flash.addFlashAttribute("message", "msg.user.renamed");
        return "redirect:/users";
    }

    /** Creates a local account with an administrator-chosen initial password. */
    @PostMapping("/create")
    public String create(@AuthenticationPrincipal SyncUserDetails principal,
                         @RequestParam(required = false) String username,
                         @RequestParam(required = false) String password,
                         @RequestParam(required = false) UserRole role,
                         RedirectAttributes flash) {
        try {
            service.createLocalUser(username, password, role, actor(principal));
            flash.addFlashAttribute("message", "msg.user.created");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        } catch (DataIntegrityViolationException e) {
            flash.addFlashAttribute("error", "error.user.username.exists");
        }
        return "redirect:/users";
    }

    /**
     * Hands every resource the account owns to another login name.
     *
     * <p>The target is typed rather than picked from a list: an external (SSO) user has no
     * {@code app_user} row, and a departing operator's work is often handed to such a person.
     * A name that matches a local account (ignoring case) is normalized to that account's
     * exact spelling by the service.
     */
    @PostMapping("/transfer")
    public String transfer(@AuthenticationPrincipal SyncUserDetails principal,
                           @RequestParam long id,
                           @RequestParam(required = false) String toUsername,
                           RedirectAttributes flash) {
        try {
            service.transferOwnership(id, toUsername, actor(principal));
            flash.addFlashAttribute("message", "msg.user.transferred");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/users";
    }

    /**
     * Changes one account's role. Demoting yourself ends the session: its granted authorities
     * are the ones from sign-in, and continuing with them would keep admin rights that the
     * account no longer has.
     */
    @PostMapping("/role")
    public String changeRole(@AuthenticationPrincipal SyncUserDetails principal,
                             @RequestParam long id,
                             @RequestParam(required = false) UserRole role,
                             RedirectAttributes flash,
                             HttpServletRequest request) {
        boolean self = isSelf(principal, id);
        try {
            UserAdminService.RoleOutcome outcome = service.changeRole(id, role, actor(principal));
            if (outcome.oldRole() == outcome.newRole()) {
                // Saving the unchanged role is a no-op; do not announce a change that did not
                // happen (the select posts its current value when the admin only wanted to look).
                return "redirect:/users";
            }
            if (self && outcome.newRole() != UserRole.ADMIN) {
                endSession(request);
                return "redirect:/login/local?roleChanged";
            }
            flash.addFlashAttribute("message", "msg.user.roleChanged");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/users";
    }

    /** Sets a new password for another account; your own goes through the account page. */
    @PostMapping("/password")
    public String resetPassword(@AuthenticationPrincipal SyncUserDetails principal,
                                @RequestParam long id,
                                @RequestParam(required = false) String newPassword,
                                RedirectAttributes flash,
                                HttpServletRequest request) {
        boolean self = isSelf(principal, id);
        try {
            service.resetPassword(id, newPassword, actor(principal));
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/users";
        }
        if (self) {
            endSession(request);
            return "redirect:/login/local?changed";
        }
        flash.addFlashAttribute("message", "msg.user.passwordReset");
        return "redirect:/users";
    }

    /** Deletes a local account; its resources stay and become administrator-only. */
    @PostMapping("/delete")
    public String delete(@AuthenticationPrincipal SyncUserDetails principal,
                         @RequestParam long id,
                         RedirectAttributes flash) {
        try {
            service.deleteUser(id, principal == null ? null : principal.getId(),
                    actor(principal));
            flash.addFlashAttribute("message", "msg.user.deleted");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/users";
    }

    private static boolean isSelf(SyncUserDetails principal, long id) {
        return principal != null && principal.getId() != null && principal.getId() == id;
    }

    private static String actor(SyncUserDetails principal) {
        return principal == null ? "system" : principal.getUsername();
    }

    private static void endSession(HttpServletRequest request) {
        HttpSession session = request.getSession(false);
        if (session != null) {
            session.invalidate();
        }
        SecurityContextHolder.clearContext();
    }
}
