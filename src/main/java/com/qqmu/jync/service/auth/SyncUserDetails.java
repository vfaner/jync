package com.qqmu.jync.service.auth;

import java.io.Serializable;
import java.util.List;

import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.userdetails.UserDetails;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;

import lombok.Getter;

/**
 * The signed-in user, as the rest of the application sees it.
 *
 * <p>Carries two things beyond what Spring Security needs: the {@link UserRole} so templates can
 * hide write controls without pulling in a Thymeleaf security dialect, and
 * {@link #isUsingDefaultPassword()} so the layout can warn about it.
 *
 * <p>The default-password check is resolved <em>once, at sign-in</em>, and carried here. BCrypt is
 * intentionally slow, so testing it on every request to render a banner would tax every page view
 * for a fact that cannot change mid-session — changing the password ends the session.
 */
@Getter
public class SyncUserDetails implements UserDetails, Serializable {

    /**
     * Sessions are stored in the metadata database when sync.cluster.shared-sessions=true,
     * so the principal must survive Java serialization. Bump the id only if a field change
     * would make an old session unsafe to read; an incompatible session is treated as
     * missing and the user signs in again.
     */
    private static final long serialVersionUID = 1L;

    private final Long id;
    private final String username;
    private final String password;
    private final UserRole role;
    private final boolean usingDefaultPassword;

    /** True when the rotation policy says the password is older than allowed. */
    private final boolean passwordExpired;

    /** The user enrolled TOTP; the gate requires a code before pages render. */
    private final boolean totpEnrolled;

    /** The hardening policy requires TOTP and this user has not enrolled yet. */
    private final boolean totpEnrollRequired;

    /**
     * True for a principal that came from the OA sign-in endpoint. External principals exist only
     * for the life of their session: they have no row in {@code app_user}, so they can neither
     * be edited nor change a password.
     */
    private final boolean external;

    public SyncUserDetails(AppUser user, boolean usingDefaultPassword) {
        this(user, usingDefaultPassword, false);
    }

    public SyncUserDetails(AppUser user, boolean usingDefaultPassword, boolean passwordExpired) {
        this(user, usingDefaultPassword, passwordExpired, false, false);
    }

    public SyncUserDetails(AppUser user, boolean usingDefaultPassword, boolean passwordExpired,
                           boolean totpEnrolled, boolean totpEnrollRequired) {
        this.id = user.getId();
        this.username = user.getUsername();
        this.password = user.getPasswordHash();
        this.role = user.getRole();
        this.usingDefaultPassword = usingDefaultPassword;
        this.passwordExpired = passwordExpired;
        this.totpEnrolled = totpEnrolled;
        this.totpEnrollRequired = totpEnrollRequired;
        this.external = false;
    }

    private SyncUserDetails(Long id, String username, String password, UserRole role,
                            boolean usingDefaultPassword, boolean external) {
        this.id = id;
        this.username = username;
        this.password = password;
        this.role = role;
        this.usingDefaultPassword = usingDefaultPassword;
        this.passwordExpired = false;
        this.totpEnrolled = false;
        this.totpEnrollRequired = false;
        this.external = external;
    }

    /** An OA-authenticated user for this session only. */
    public static SyncUserDetails forExternalUser(String username, UserRole role) {
        return new SyncUserDetails(null, username, "", role, false, true);
    }

    public boolean isPasswordExpired() {
        return passwordExpired;
    }

    public boolean isTotpEnrolled() {
        return totpEnrolled;
    }

    public boolean isTotpEnrollRequired() {
        return totpEnrollRequired;
    }

    public boolean isAdmin() {
        return role == UserRole.ADMIN;
    }

    public boolean isOps() {
        return role == UserRole.OPS;
    }

    @Override
    public List<GrantedAuthority> getAuthorities() {
        return List.of(new SimpleGrantedAuthority(role.authority()));
    }

    @Override
    public boolean isAccountNonExpired() {
        return true;
    }

    @Override
    public boolean isAccountNonLocked() {
        return true;
    }

    @Override
    public boolean isCredentialsNonExpired() {
        return true;
    }

    @Override
    public boolean isEnabled() {
        return true;
    }
}
