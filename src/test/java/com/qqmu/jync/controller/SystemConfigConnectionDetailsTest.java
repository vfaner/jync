package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.flash;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.SystemSetting;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.SystemSettingRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.auth.SyncUserDetails;

/**
 * 安全加固的脱敏档位，端到端：值落到 {@code system_setting}，审计记录新旧级别，
 * 非法值与低权限角色都改不动。
 */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {
        "app.tls.enabled=false",
        "app.github-url=https://example.com/repo",
        "app.update-check.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:conn-details;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory",
        "logging.file.name=target/conn-details-logs/jync.log"
})
class SystemConfigConnectionDetailsTest {

    @Autowired
    private MockMvc mvc;
    @Autowired
    private SystemSettingRepository settings;
    @Autowired
    private AdminAuditService audits;

    @BeforeEach
    void clearSettings() {
        settings.deleteAll();
    }

    private static RequestPostProcessor as(String username, UserRole role) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername(username);
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    @Test
    void anAdminRaisesAndLowersTheLevel() throws Exception {
        mvc.perform(post("/system-config/connection-details").param("level", "masked")
                        .with(as("admin", UserRole.ADMIN)).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/system-config"))
                .andExpect(flash().attribute("message",
                        "msg.systemConfig.connectionDetails.saved"));

        assertThat(settings.findById("security.connection-details"))
                .get().extracting(SystemSetting::getValue).isEqualTo("masked");
        assertThat(audits.page(0, 20).getContent()).anySatisfy(event -> {
            assertThat(event.getAction()).isEqualTo(AuditAction.SYSTEM_SETTING_SAVE);
            assertThat(event.getDetail())
                    .contains("security.connection-details").contains("|MASKED");
        });

        mvc.perform(post("/system-config/connection-details").param("level", "full")
                        .with(as("admin", UserRole.ADMIN)).with(csrf()))
                .andExpect(status().is3xxRedirection());

        assertThat(settings.findById("security.connection-details"))
                .get().extracting(SystemSetting::getValue).isEqualTo("full");
    }

    @Test
    void anUnrecognisedLevelIsRejectedWithoutWriting() throws Exception {
        mvc.perform(post("/system-config/connection-details").param("level", "hidden")
                        .with(as("admin", UserRole.ADMIN)).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(flash().attribute("error", "error.systemConfig.setting.invalid"));

        assertThat(settings.findById("security.connection-details")).isEmpty();
    }

    @Test
    void anAdminSwitchesTheCryptoSuite() throws Exception {
        mvc.perform(post("/system-config/crypto-suite").param("suite", "gm")
                        .with(as("admin", UserRole.ADMIN)).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/system-config"))
                .andExpect(flash().attribute("message",
                        "msg.systemConfig.cryptoSuite.saved"));

        assertThat(settings.findById("security.crypto-suite"))
                .get().extracting(SystemSetting::getValue).isEqualTo("gm");

        mvc.perform(post("/system-config/crypto-suite").param("suite", "sm9")
                        .with(as("admin", UserRole.ADMIN)).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(flash().attribute("error", "error.systemConfig.setting.invalid"));
        assertThat(settings.findById("security.crypto-suite"))
                .get().extracting(SystemSetting::getValue).isEqualTo("gm");
    }

    @Test
    void anOperatorCannotSwitchTheCryptoSuite() throws Exception {
        mvc.perform(post("/system-config/crypto-suite").param("suite", "gm")
                        .with(as("bob", UserRole.OPS)).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/?denied"));

        assertThat(settings.findById("security.crypto-suite")).isEmpty();
    }

    @Test
    void anOperatorCannotChangeIt() throws Exception {
        mvc.perform(post("/system-config/connection-details").param("level", "strict")
                        .with(as("bob", UserRole.OPS)).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/?denied"));

        assertThat(settings.findById("security.connection-details")).isEmpty();
    }
}
