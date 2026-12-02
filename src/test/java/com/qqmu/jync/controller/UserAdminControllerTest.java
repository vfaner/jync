package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.flash;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.auth.UserAdminService;

/**
 * The admin user page: localized role labels, a rename that stays on the page for other users,
 * and a self-rename that ends the session (the principal still carries the old name).
 */
@WebMvcTest(UserAdminController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class UserAdminControllerTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private UserAdminService service;

    private static RequestPostProcessor asAdmin() {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername("admin");
        user.setPasswordHash("not-checked-here");
        user.setRole(UserRole.ADMIN);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    private static AppUser user(long id, String name, UserRole role) {
        AppUser user = new AppUser();
        user.setId(id);
        user.setUsername(name);
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        return user;
    }

    @Test
    void thePageListsAccountsWithLocalizedRolesAndMarksTheCurrentUser() throws Exception {
        when(service.listSummaries()).thenReturn(List.of(
                new UserAdminService.UserSummary(user(1L, "admin", UserRole.ADMIN), 3),
                new UserAdminService.UserSummary(user(2L, "ops", UserRole.OPS), 1),
                new UserAdminService.UserSummary(user(3L, "view", UserRole.VIEWER), 0)));

        String page = mvc.perform(get("/users").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("admin").contains("ops").contains("view");
        assertThat(page).contains("管理员").contains("运维").contains("访客");
        assertThat(page).contains("当前账号");
    }

    @Test
    void renamingAnotherAccountStaysOnThePageWithAConfirmation() throws Exception {
        mvc.perform(post("/users/rename").with(asAdmin()).with(csrf())
                        .param("id", "2")
                        .param("newUsername", "alice"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("message", "msg.user.renamed"));

        verify(service).rename(eq(2L), eq("alice"), eq("admin"));
    }

    @Test
    void renamingYourselfEndsTheSessionAndReturnsToTheLocalForm() throws Exception {
        mvc.perform(post("/users/rename").with(asAdmin()).with(csrf())
                        .param("id", "1")
                        .param("newUsername", "root-admin"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/login/local?renamed"));

        verify(service).rename(eq(1L), eq("root-admin"), eq("admin"));
    }

    @Test
    void aValidationFailureComesBackAsAFlashKey() throws Exception {
        when(service.rename(anyLong(), anyString(), anyString()))
                .thenThrow(new IllegalArgumentException("error.user.username.exists"));

        mvc.perform(post("/users/rename").with(asAdmin()).with(csrf())
                        .param("id", "2")
                        .param("newUsername", "taken"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("error", "error.user.username.exists"));
    }

    @Test
    void aConcurrentUniqueViolationIsReportedAsATakenName() throws Exception {
        when(service.rename(anyLong(), anyString(), anyString()))
                .thenThrow(new DataIntegrityViolationException("dup"));

        mvc.perform(post("/users/rename").with(asAdmin()).with(csrf())
                        .param("id", "2")
                        .param("newUsername", "taken"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("error", "error.user.username.exists"));
    }

    @Test
    void creatingAnAccountReportsSuccess() throws Exception {
        mvc.perform(post("/users/create").with(asAdmin()).with(csrf())
                        .param("username", "alice")
                        .param("password", "secret1")
                        .param("role", "OPS"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("message", "msg.user.created"));

        verify(service).createLocalUser(eq("alice"), eq("secret1"),
                eq(UserRole.OPS), eq("admin"));
    }

    @Test
    void changingAnotherAccountsRoleStaysOnThePage() throws Exception {
        when(service.changeRole(eq(2L), eq(UserRole.OPS), eq("admin")))
                .thenReturn(new UserAdminService.RoleOutcome("ops", UserRole.VIEWER,
                        UserRole.OPS));

        mvc.perform(post("/users/role").with(asAdmin()).with(csrf())
                        .param("id", "2")
                        .param("role", "OPS"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("message", "msg.user.roleChanged"));
    }

    @Test
    void demotingYourselfEndsTheSession() throws Exception {
        when(service.changeRole(eq(1L), eq(UserRole.OPS), eq("admin")))
                .thenReturn(new UserAdminService.RoleOutcome("admin", UserRole.ADMIN,
                        UserRole.OPS));

        mvc.perform(post("/users/role").with(asAdmin()).with(csrf())
                        .param("id", "1")
                        .param("role", "OPS"))
                .andExpect(redirectedUrl("/login/local?roleChanged"));
    }

    @Test
    void demotingTheOnlyAdministratorIsReported() throws Exception {
        when(service.changeRole(anyLong(), any(), anyString()))
                .thenThrow(new IllegalArgumentException("error.user.lastAdmin"));

        mvc.perform(post("/users/role").with(asAdmin()).with(csrf())
                        .param("id", "2")
                        .param("role", "OPS"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("error", "error.user.lastAdmin"));
    }

    @Test
    void resettingYourOwnPasswordEndsTheSession() throws Exception {
        mvc.perform(post("/users/password").with(asAdmin()).with(csrf())
                        .param("id", "1")
                        .param("newPassword", "secret1"))
                .andExpect(redirectedUrl("/login/local?changed"));

        verify(service).resetPassword(eq(1L), eq("secret1"), eq("admin"));
    }

    @Test
    void transferringOwnershipReportsSuccess() throws Exception {
        mvc.perform(post("/users/transfer").with(asAdmin()).with(csrf())
                        .param("id", "2")
                        .param("toUsername", "alice"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("message", "msg.user.transferred"));

        verify(service).transferOwnership(eq(2L), eq("alice"), eq("admin"));
    }

    @Test
    void aTransferWithoutATargetIsReported() throws Exception {
        when(service.transferOwnership(anyLong(), any(), anyString()))
                .thenThrow(new IllegalArgumentException("error.user.transfer.targetRequired"));

        mvc.perform(post("/users/transfer").with(asAdmin()).with(csrf())
                        .param("id", "2"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("error", "error.user.transfer.targetRequired"));
    }

    @Test
    void deletingAnAccountThatStillOwnsResourcesIsReported() throws Exception {
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.user.ownsResources"))
                .when(service).deleteUser(anyLong(), any(), anyString());

        mvc.perform(post("/users/delete").with(asAdmin()).with(csrf())
                        .param("id", "2"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("error", "error.user.ownsResources"));
    }

    @Test
    void deletingAnotherAccountReportsSuccess() throws Exception {
        mvc.perform(post("/users/delete").with(asAdmin()).with(csrf())
                        .param("id", "2"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("message", "msg.user.deleted"));

        verify(service).deleteUser(eq(2L), eq(1L), eq("admin"));
    }

    @Test
    void deletingYourselfIsRefusedByTheServiceAndShown() throws Exception {
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.user.delete.self"))
                .when(service).deleteUser(anyLong(), any(), anyString());

        mvc.perform(post("/users/delete").with(asAdmin()).with(csrf())
                        .param("id", "1"))
                .andExpect(redirectedUrl("/users"))
                .andExpect(flash().attribute("error", "error.user.delete.self"));
    }

    @Test
    void theListNeverCallsTheRenameService() throws Exception {
        when(service.listSummaries()).thenReturn(List.of());

        mvc.perform(get("/users").with(asAdmin())).andExpect(status().isOk());

        verify(service, never()).rename(anyLong(), anyString(), anyString());
    }
}
