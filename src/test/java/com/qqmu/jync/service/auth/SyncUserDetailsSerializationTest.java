package com.qqmu.jync.service.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

import org.junit.jupiter.api.Test;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextImpl;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;

/**
 * Shared sessions serialize the SecurityContext into the metadata store; a principal that is
 * not serializable would turn every page into a 500 the moment shared sessions are enabled.
 */
class SyncUserDetailsSerializationTest {

    @Test
    void thePrincipalSurvivesJavaSerialization() throws Exception {
        AppUser user = new AppUser();
        user.setId(7L);
        user.setUsername("admin");
        user.setPasswordHash("hash");
        user.setRole(UserRole.ADMIN);
        SyncUserDetails details = new SyncUserDetails(user, true);
        SecurityContext context = new SecurityContextImpl(
                new UsernamePasswordAuthenticationToken(details, null, details.getAuthorities()));

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(context);
        }
        SecurityContext restored;
        try (ObjectInputStream in = new ObjectInputStream(
                new ByteArrayInputStream(bytes.toByteArray()))) {
            restored = (SecurityContext) in.readObject();
        }

        SyncUserDetails principal =
                (SyncUserDetails) restored.getAuthentication().getPrincipal();
        assertThat(principal.getId()).isEqualTo(7L);
        assertThat(principal.getUsername()).isEqualTo("admin");
        assertThat(principal.getRole()).isEqualTo(UserRole.ADMIN);
        assertThat(principal.isUsingDefaultPassword()).isTrue();
        assertThat(principal.isAdmin()).isTrue();
    }
}
