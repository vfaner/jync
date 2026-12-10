package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.bulk.BulkProjectCsvService;
import com.qqmu.jync.service.bulk.XlsxIO;

/** The template endpoint's two flavours keep their promises: zip magic or BOM + comment row. */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {
        "app.github-url=https://example.com/repo",
        "sync.ai.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:projcsvtpl;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory",
        "app.tls.enabled=false",
        "app.tls.directory=target/projcsvtpl-tls"
})
class ProjectCsvTemplateEndpointTest {

    @Autowired
    private MockMvc mvc;

    @Test
    void theDefaultTemplateIsAWorkbookOurOwnReaderRoundTrips() throws Exception {
        byte[] body = mvc.perform(get("/projects/import/template").with(asAdmin())
                        .locale(java.util.Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray();

        assertThat(body[0]).isEqualTo((byte) 'P');
        assertThat(body[1]).isEqualTo((byte) 'K');
        List<List<String>> records = XlsxIO.read(new ByteArrayInputStream(body));
        assertThat(records.get(0)).containsExactly("name", "description", "sourceKind",
                "sourceConnection", "mqSource", "sourceTopic", "sourceGroup",
                "sourceOffsetReset", "sourceTags", "targetKind", "targetConnection",
                "redisTarget", "mqTarget", "captureStrategy", "tables", "views",
                "cronExpression", "enabled");
        assertThat(records.get(1).get(0)).startsWith("# ");
    }

    @Test
    void theCsvFlavourKeepsTheLegacyBomAndCommentedExample() throws Exception {
        byte[] body = mvc.perform(get("/projects/import/template").with(asAdmin())
                        .locale(java.util.Locale.ENGLISH)
                        .param("format", "csv"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray();
        String text = new String(body, StandardCharsets.UTF_8);

        assertThat(text).startsWith("﻿")
                .contains(BulkProjectCsvService.HEADER)
                .contains("# " + BulkProjectCsvService.EXAMPLE_ROW);
    }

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
}
