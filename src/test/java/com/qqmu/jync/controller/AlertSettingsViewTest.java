package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.flash;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.dto.AlertConfigForm;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.model.SmtpSecurity;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertEmailNotifier;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.alert.SmtpSettings;
import com.qqmu.jync.service.auth.SyncUserDetails;

/**
 * The alerting settings page: every category is offered, the stored webhook secret never reaches
 * the page, and a rejected save comes back with an explanation instead of a 500.
 */
@WebMvcTest(AlertSettingsController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class AlertSettingsViewTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private AlertConfigService configService;
    @MockitoBean private AlertNotifier notifier;
    @MockitoBean private AlertEmailNotifier emailNotifier;
    @MockitoBean private com.qqmu.jync.service.AdminAuditService audit;

    private AlertConfigService.Snapshot snapshot;

    private AlertConfigService.Snapshot stubSnapshot(AlertConfig cfg) {
        AlertConfigService.Snapshot s =
                org.mockito.Mockito.mock(AlertConfigService.Snapshot.class);
        org.mockito.Mockito.lenient().when(configService.snapshot()).thenReturn(s);
        org.mockito.Mockito.lenient().when(s.config()).thenReturn(cfg);
        org.mockito.Mockito.lenient().when(s.webhookUrlOrNull()).thenReturn(null);
        org.mockito.Mockito.lenient().when(s.webhookSignSecretOrNull()).thenReturn(null);
        org.mockito.Mockito.lenient().when(s.smtpPasswordStored()).thenReturn(false);
        org.mockito.Mockito.lenient().when(s.emailSettingsOrNull()).thenReturn(null);
        this.snapshot = s;
        return s;
    }

    private AlertConfig config(boolean enabled, String storedUrl) {
        AlertConfig config = new AlertConfig();
        config.setId(1L);
        config.setEnabled(enabled);
        config.setWebhookUrl(storedUrl);
        config.setFormat(AlertWebhookFormat.GENERIC);
        config.setCooldownMinutes(30);
        config.setCategories("SYNC_FAILURE,POLL_STUCK");
        return config;
    }

    private String render() throws Exception {
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        return mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    /**
     * A channel that has been rejected for weeks looks exactly like a healthy one from this
     * page unless the most recent outcome is shown. Success is quiet; a failure carries the
     * platform's reason.
     */
    @Test
    void thePageShowsTheMostRecentDeliveryOutcome() throws Exception {
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        when(notifier.lastDelivery()).thenReturn(new AlertNotifier.Delivery(
                java.time.Instant.parse("2026-11-14T02:03:04Z"), false,
                "errcode 93000: invalid webhook url"));

        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("最近一次投递", "失败", "errcode 93000");
    }

    @Test
    void thePageOffersAllEightCategories() throws Exception {
        String page = render();

        assertThat(page).contains("同步失败", "轮询卡死", "项目未运行", "CDC 停摆",
                "数据漂移", "连接健康", "PG slot 积压", "CDC DDL 被跳过")
                .contains("CDC 日志保留风险", "CDC 事务缓冲压力", "工作流卡死")
                .contains("同步", "CDC", "ETL 与工作流", "专属迁移", "基础设施")
                .contains("源库日志保留不足或位点逼近清理边界");
        assertThat(page).contains("发送测试消息");
        // Scheduled alerts have no request locale; the operator picks their language here.
        assertThat(page).contains("name=\"language\"", "中文", "English");
    }

    /**
     * The failing field is on the tab the operator was editing; a POST carries no fragment,
     * so the tab must travel as a form field and the server must re-render that panel open.
     */
    @Test
    void aRejectedSaveReopensTheTabItCameFrom() throws Exception {
        stubSnapshot(config(true, null));
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.alert.email.port"))
                .when(configService).save(any(AlertConfigForm.class));

        String page = mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .header("Accept-Language", "zh-CN")
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "30")
                        .param("tab", "email")
                        .param("emailEnabled", "true")
                        .param("smtpHost", "smtp.example.com")
                        .param("smtpPort", "70000"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("id=\"alert-active-tab\" value=\"email\"");
        // The email panel is the open one; the other two are collapsed.
        assertThat(page).doesNotContain("data-alert-panel=\"email\" hidden");
        assertThat(page).contains("data-alert-panel=\"webhook\" hidden",
                "data-alert-panel=\"categories\" hidden");
    }

    @Test
    void aTestEmailReturnsToTheEmailTab() throws Exception {
        when(configService.emailSettingsForTest(any(AlertConfigForm.class))).thenReturn(EMAIL);
        when(emailNotifier.sendTest(eq(EMAIL), anyString(), anyString())).thenReturn(
                new com.qqmu.jync.service.alert.AlertEmailNotifier.Delivery(
                        java.time.Instant.now(), true, null));

        mvc.perform(post("/alert-settings/test-email").with(asAdmin()).with(csrf())
                        .param("tab", "email")
                        .param("smtpHost", "smtp.example.com")
                        .param("emailFrom", "jync@example.com")
                        .param("emailRecipients", "ops@example.com"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings?tab=email#tab-email"));
    }

    @Test
    void aTestWebhookReturnsToTheWebhookTab() throws Exception {
        stubSnapshot(config(true, null));
        when(notifier.sendTest(anyString(), any(), any(), anyString())).thenReturn(
                new com.qqmu.jync.service.alert.AlertNotifier.Delivery(
                        java.time.Instant.now(), true, null));

        mvc.perform(post("/alert-settings/test").with(asAdmin()).with(csrf())
                        .param("tab", "webhook")
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("format", "GENERIC"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings?tab=webhook#tab-webhook"));
    }

    @Test
    void aSuccessfulSaveReturnsToTheTabItCameFrom() throws Exception {
        mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "30")
                        .param("tab", "email"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings?tab=email#tab-email"));
    }

    /**
     * The page is one POST form split into three client-side tabs (categories / webhook /
     * email): hiding a panel must never drop its fields from the submit, so all three panels
     * and the action row stay inside the single form, and only the inactive panels carry
     * {@code hidden}. The tab bar is the project's seg control with its own data-role hook.
     */
    @Test
    void theThreeTabsLiveInsideOneForm() throws Exception {
        String page = render();

        int form = page.indexOf("id=\"alert-settings-form\"");
        int tabs = page.indexOf("data-role=\"alert-tabs\"");
        int categories = page.indexOf("data-alert-panel=\"categories\"");
        int webhook = page.indexOf("data-alert-panel=\"webhook\" hidden");
        int email = page.indexOf("data-alert-panel=\"email\" hidden");
        assertThat(form).isGreaterThanOrEqualTo(0);
        assertThat(tabs).isGreaterThan(form);
        assertThat(categories).isGreaterThan(tabs);
        assertThat(webhook).isGreaterThan(categories);
        assertThat(email).isGreaterThan(webhook);
        // Saving is one global action, so the button sits in the page head and submits the
        // form from outside it via the form attribute — not at the bottom of one tab.
        int save = page.indexOf("form=\"alert-settings-form\"");
        assertThat(save).isGreaterThanOrEqualTo(0).isLessThan(form);
        assertThat(page.substring(save)).contains(">保存</span>");
        assertThat(page).contains("data-alert-tab=\"categories\"",
                "data-alert-tab=\"webhook\"", "data-alert-tab=\"email\"",
                "告警分类", "Webhook 通知", "邮件通知");
        // The default-visible panel is the categories one; it lays the switches out in a grid.
        assertThat(page).contains("class=\"cat-grid\"");
    }

    @Test
    void onlyTheSavedCategoriesArePrefilled() throws Exception {
        String page = render();

        assertThat(page).contains(
                "name=\"categories\" value=\"SYNC_FAILURE\" checked=\"checked\"");
        assertThat(page).contains(
                "name=\"categories\" value=\"POLL_STUCK\" checked=\"checked\"");
        assertThat(page).doesNotContain(
                "name=\"categories\" value=\"CDC_STOPPED\" checked=\"checked\"");
    }

    @Test
    void theSavedWebhookUrlIsEchoedBackAsAStoredAddress() throws Exception {
        // 完整（不脱敏）级别下回显完整地址：「地址填没填上」必须一眼可答。
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        when(snapshot.webhookUrlOrNull())
                .thenReturn("https://oapi.dingtalk.com/robot/send?access_token=tk-123");
        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains(
                "value=\"https://oapi.dingtalk.com/robot/send?access_token=tk-123\"");
    }

    @Test
    void anUndecryptableStoredUrlRendersAsNotSet() throws Exception {
        // The key file was replaced or sync.crypto-* changed: the page must still open (it is
        // where the address gets re-entered) and the echo simply disappears.
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        when(snapshot.webhookUrlOrNull()).thenThrow(new IllegalStateException("bad key"));
        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("id=\"webhookUrl\"");
        assertThat(page).doesNotContain("value=\"enc:");
    }

    @Test
    void aStoredSigningSecretIsEchoedAsAMask() throws Exception {
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        when(snapshot.webhookSignSecretOrNull()).thenReturn("dingtalk-sign-secret");
        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("value=\"••••••••\"");
        assertThat(page).doesNotContain("dingtalk-sign-secret");
    }

    @Test
    void theStoredPayloadFormatIsSelectedOnThePage() throws Exception {
        // A saved 钉钉 selection must come back selected; the template's th:field selection
        // was only covered indirectly (the service is mocked in every other test).
        AlertConfig stored = config(true, "enc:super-secret-token-1234");
        stored.setFormat(AlertWebhookFormat.DING_TALK);
        stubSnapshot(stored);
        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).containsPattern("value=\"DING_TALK\"[^>]*selected");
    }

    @Test
    void savingPostsTheSettingsAndRedirects() throws Exception {
        mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("format", "GENERIC")
                        .param("language", "en")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "30"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings"))
                .andExpect(flash().attribute("message", "alert.saved"));

        org.mockito.ArgumentCaptor<AlertConfigForm> saved =
                org.mockito.ArgumentCaptor.forClass(AlertConfigForm.class);
        verify(configService).save(saved.capture());
        // Binding from the page's repeated checkbox parameter, not just "the service was called":
        // a mis-bound list would silently save zero categories and refuse the save.
        assertThat(saved.getValue().isEnabled()).isTrue();
        assertThat(saved.getValue().getCategories()).containsExactly("SYNC_FAILURE");
        assertThat(saved.getValue().getCooldownMinutes()).isEqualTo(30);
        assertThat(saved.getValue().getLanguage()).isEqualTo("en");
    }

    /**
     * The webhook URL is a bearer credential, so the audit row has to say what changed without
     * carrying the secret or any part of it into an append-only table.
     */
    @Test
    void savingRecordsAnAuditRowWithoutTheWebhookSecret() throws Exception {
        mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/secret-token")
                        .param("format", "WE_COM")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "15"))
                .andExpect(status().is3xxRedirection());

        org.mockito.ArgumentCaptor<String> detail =
                org.mockito.ArgumentCaptor.forClass(String.class);
        verify(audit).record(eq(com.qqmu.jync.model.AuditAction.ALERT_CONFIG_SAVE),
                detail.capture());
        assertThat(detail.getValue())
                .contains("@msg:alert.format.weCom", "|15|", "|1")
                .doesNotContain("secret-token", "hooks.example.com");
    }

    @Test
    void aRejectedSaveComesBackWithAnExplanation() throws Exception {
        stubSnapshot(config(true, null));
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.alert.url.required"))
                .when(configService).save(any(AlertConfigForm.class));

        String page = mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .header("Accept-Language", "zh-CN")
                        .param("enabled", "true")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "30"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("启用告警时必须配置 Webhook 地址或邮件通道");
    }

    /**
     * The URL is a bearer credential: the page masks the stored one and promises never to show
     * it in full. Re-rendering a rejected save with the just-typed value in the input broke that
     * promise on the one path — an error — where nobody thinks to look.
     */
    @Test
    void aRejectedSaveKeepsTheTypedUrlForCorrection() throws Exception {
        stubSnapshot(config(true, null));
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.alert.cooldown"))
                .when(configService).save(any(AlertConfigForm.class));

        String page = mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .header("Accept-Language", "zh-CN")
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/secret-token")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "-1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // The operator's own typed address stays on screen so fixing an unrelated field
        // does not force a retype; stored credentials (signing secret, SMTP password) are
        // still never rendered.
        assertThat(page).contains("https://hooks.example.com/secret-token");
        assertThat(page).contains("重复提醒间隔必须为 0（只发首次和恢复）或在 5 到 1440 分钟之间");
    }

    @Test
    void aRejectedSaveNeverEchoesTheTypedSigningSecret() throws Exception {
        stubSnapshot(config(true, null));
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.alert.cooldown"))
                .when(configService).save(any(AlertConfigForm.class));

        String page = mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .header("Accept-Language", "zh-CN")
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("webhookSignSecret", "typed-signing-secret")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "-1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("typed-signing-secret");
    }

    @Test
    void aFailedTestSendIsReported() throws Exception {
        stubSnapshot(config(true, null));
        when(notifier.sendTest(anyString(), any(), any(), anyString())).thenReturn(
                new com.qqmu.jync.service.alert.AlertNotifier.Delivery(
                        java.time.Instant.now(), false, "errcode 310000: keyword mismatch"));

        mvc.perform(post("/alert-settings/test").with(asAdmin()).with(csrf())
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("format", "GENERIC"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings"))
                .andExpect(flash().attribute("error", "alert.testFailed:errcode 310000: keyword mismatch"));

        verify(notifier).sendTest(eq("https://hooks.example.com/x"),
                eq(AlertWebhookFormat.GENERIC), any(), anyString());
    }

    @Test
    void aClearedSigningSecretAndBlankTemplateAreNotRevivedByTheTestButton() throws Exception {
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        when(snapshot.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(snapshot.webhookSignSecretOrNull()).thenReturn("stored-secret");
        when(notifier.sendTest(anyString(), any(), any(), anyString())).thenReturn(
                new com.qqmu.jync.service.alert.AlertNotifier.Delivery(
                        java.time.Instant.now(), true, null));

        mvc.perform(post("/alert-settings/test").with(asAdmin()).with(csrf())
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("format", "GENERIC")
                        .param("clearWebhookSignSecret", "true")
                        .param("webhookMessageTemplate", ""))
                .andExpect(status().is3xxRedirection());

        org.mockito.ArgumentCaptor<String> text =
                org.mockito.ArgumentCaptor.forClass(String.class);
        org.mockito.Mockito.verify(notifier).sendTest(
                eq("https://hooks.example.com/x"), eq(AlertWebhookFormat.GENERIC),
                org.mockito.ArgumentMatchers.isNull(), text.capture());
        org.assertj.core.api.Assertions.assertThat(text.getValue())
                .doesNotContain("OLD {facts}");
    }

    @Test
    void aClearedWebhookUrlIsNotRevivedByTheTestButton() throws Exception {
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        when(snapshot.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");

        mvc.perform(post("/alert-settings/test").with(asAdmin()).with(csrf())
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("format", "GENERIC")
                        .param("clearWebhookUrl", "true"))
                .andExpect(status().is3xxRedirection())
                .andExpect(flash().attribute("error", "error.alert.url.required"));

        org.mockito.Mockito.verify(notifier, org.mockito.Mockito.never())
                .sendTest(anyString(), any(), any(), anyString());
    }

    /** 完成通知页签：四类事件开关渲染，且保存过的勾选会回填。 */
    @Test
    void theCompletionTabRendersItsFourTogglesAndBackfillsSavedChoices() throws Exception {
        AlertConfig withCompletion = config(true, "enc:super-secret-token-1234");
        withCompletion.setCompletionEvents("ETL_RUN_FINISHED,WORKFLOW_RUN_FINISHED");
        stubSnapshot(withCompletion);

        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        org.assertj.core.api.Assertions.assertThat(page)
                .contains("完成通知")
                .contains("value=\"ETL_RUN_FINISHED\"")
                .contains("value=\"ETL_BATCH_RUN_FINISHED\"")
                .contains("value=\"PROJECT_RUN_FINISHED\"")
                .contains("同步任务周期结束（仅有数据变更时通知）");
    }

    /**
     * 已保存的自定义模板必须回显到表单：否则页面显示空框，改其它开关再保存会把模板
     * 静默清掉（"空白=恢复默认"的语义只应作用于用户真的清空时）。
     */
    @Test
    void theSavedMessageTemplateIsShownBackInTheForm() throws Exception {
        AlertConfig withTemplate = config(true, "enc:super-secret-token-1234");
        withTemplate.setWebhookMessageTemplate("【关键词】{kind}｜{object}");
        stubSnapshot(withTemplate);

        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        org.assertj.core.api.Assertions.assertThat(page).contains("【关键词】{kind}｜{object}");
    }

    /** 模板示例带装饰性格式（图标/分隔线），而不是光秃秃的变量列表。 */
    @Test
    void theMessageTemplateExampleIsDecoratedRatherThanAVariableList() throws Exception {
        String page = render();
        org.assertj.core.api.Assertions.assertThat(page)
                .contains("🛰️ Jync").contains("📌");
    }

    /** 技术性失败原因按界面语言出中文句子；平台 errcode 原文保持不动。 */
    @Test
    void aTechnicalFailureReasonIsLocalizedWithTheRawErrorForContext() throws Exception {
        stubSnapshot(config(true, "enc:super-secret-token-1234"));
        when(snapshot.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(notifier.sendTest(anyString(), any(), any(), anyString())).thenReturn(
                new com.qqmu.jync.service.alert.AlertNotifier.Delivery(
                        java.time.Instant.now(), false,
                        "ConnectException: Connection refused"));

        mvc.perform(post("/alert-settings/test").with(asAdmin()).with(csrf())
                        .header("Accept-Language", "zh-CN"))
                .andExpect(status().is3xxRedirection())
                .andExpect(flash().attribute("error",
                        org.hamcrest.Matchers.allOf(
                                org.hamcrest.Matchers.startsWith("alert.testFailed:无法连接接收端"),
                                org.hamcrest.Matchers.containsString("Connection refused"))));
    }

    /**
     * The test button fetches the typed URL from the server, exactly like a saved webhook
     * does. Without the address policy here, pressing Test reaches loopback and intranet
     * addresses that saving refuses.
     */
    @Test
    void aTestSendToAnInternalAddressIsRefusedBeforeAnyRequest() throws Exception {
        stubSnapshot(config(true, null));
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.alert.url.private"))
                .when(configService).validateWebhookUrl("http://10.1.2.3/hook");

        mvc.perform(post("/alert-settings/test").with(asAdmin()).with(csrf())
                        .param("webhookUrl", "http://10.1.2.3/hook")
                        .param("format", "GENERIC"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings"))
                .andExpect(flash().attribute("error", "error.alert.url.private"));

        verify(notifier, org.mockito.Mockito.never())
                .sendTest(anyString(), any(), any(), anyString());
    }

    // ---- email channel ----

    private static final SmtpSettings EMAIL = new SmtpSettings("smtp.example.com", 465,
            SmtpSecurity.SSL, "alert", "mail-pass-123", "jync@example.com",
            java.util.List.of("ops@example.com"));

    @Test
    void thePageOffersTheEmailChannel() throws Exception {
        String page = render();

        assertThat(page).contains("邮件通知", "同时发送邮件", "SMTP 服务器", "传输安全",
                "密码 / 授权码", "发送测试邮件");
        assertThat(page).contains("name=\"emailEnabled\"", "name=\"smtpHost\"",
                "name=\"emailRecipients\"");
    }

    @Test
    void theStoredSmtpPasswordIsNeverRendered() throws Exception {
        AlertConfig config = config(true, "enc:super-secret-token-1234");
        config.setEmailEnabled(true);
        config.setSmtpHost("smtp.example.com");
        config.setSmtpUsername("alert");
        config.setSmtpPassword("enc:mail-secret-9876");
        config.setEmailFrom("jync@example.com");
        config.setEmailRecipients("ops@example.com");
        stubSnapshot(config);
        when(snapshot.smtpPasswordStored()).thenReturn(true);

        String page = mvc.perform(get("/alert-settings").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("mail-secret-9876");
        assertThat(page).contains("已保存密码", "name=\"smtpUsername\" value=\"alert\"");
    }

    @Test
    void savingCarriesTheEmailFieldsIntoTheService() throws Exception {
        mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("format", "GENERIC")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "30")
                        .param("emailEnabled", "true")
                        .param("smtpHost", "smtp.example.com")
                        .param("smtpPort", "465")
                        .param("smtpSecurity", "SSL")
                        .param("smtpUsername", "alert")
                        .param("smtpPassword", "mail-pass-123")
                        .param("emailFrom", "jync@example.com")
                        .param("emailRecipients", "ops@example.com"))
                .andExpect(status().is3xxRedirection())
                .andExpect(flash().attribute("message", "alert.saved"));

        org.mockito.ArgumentCaptor<AlertConfigForm> saved =
                org.mockito.ArgumentCaptor.forClass(AlertConfigForm.class);
        verify(configService).save(saved.capture());
        assertThat(saved.getValue().isEmailEnabled()).isTrue();
        assertThat(saved.getValue().getSmtpHost()).isEqualTo("smtp.example.com");
        assertThat(saved.getValue().getSmtpPort()).isEqualTo(465);
        assertThat(saved.getValue().getSmtpSecurity()).isEqualTo(SmtpSecurity.SSL);
        assertThat(saved.getValue().getSmtpPassword()).isEqualTo("mail-pass-123");
        assertThat(saved.getValue().getEmailRecipients()).isEqualTo("ops@example.com");
    }

    @Test
    void aRejectedSaveDoesNotEchoTheTypedSmtpPassword() throws Exception {
        stubSnapshot(config(true, null));
        org.mockito.Mockito.doThrow(new IllegalArgumentException("error.alert.email.port"))
                .when(configService).save(any(AlertConfigForm.class));

        String page = mvc.perform(post("/alert-settings").with(asAdmin()).with(csrf())
                        .header("Accept-Language", "zh-CN")
                        .param("enabled", "true")
                        .param("webhookUrl", "https://hooks.example.com/x")
                        .param("categories", "SYNC_FAILURE")
                        .param("cooldownMinutes", "30")
                        .param("emailEnabled", "true")
                        .param("smtpHost", "smtp.example.com")
                        .param("smtpPort", "70000")
                        .param("smtpPassword", "mail-pass-123"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("mail-pass-123");
        assertThat(page).contains("SMTP 端口必须在 1 到 65535 之间");
    }

    @Test
    void theEmailTestButtonSendsThroughTheDraftedSettings() throws Exception {
        when(configService.emailSettingsForTest(any(AlertConfigForm.class))).thenReturn(EMAIL);
        when(emailNotifier.sendTest(eq(EMAIL), anyString(), anyString())).thenReturn(
                new com.qqmu.jync.service.alert.AlertEmailNotifier.Delivery(
                        java.time.Instant.now(), true, null));

        mvc.perform(post("/alert-settings/test-email").with(asAdmin()).with(csrf())
                        .header("Accept-Language", "en")
                        .param("smtpHost", "smtp.example.com")
                        .param("smtpSecurity", "SSL")
                        .param("emailFrom", "jync@example.com")
                        .param("emailRecipients", "ops@example.com"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings"))
                .andExpect(flash().attribute("message", "alert.testEmailSent"));

        // The slice resolves i18n for real, so match on the rendered texts, not the keys.
        verify(emailNotifier).sendTest(eq(EMAIL),
                org.mockito.ArgumentMatchers.contains("Jync"),
                org.mockito.ArgumentMatchers.contains("test email"));
    }

    @Test
    void anUnusableEmailDraftComesBackAsAFlashMessage() throws Exception {
        when(configService.emailSettingsForTest(any(AlertConfigForm.class)))
                .thenThrow(new IllegalArgumentException("error.alert.email.host.required"));

        mvc.perform(post("/alert-settings/test-email").with(asAdmin()).with(csrf())
                        .param("smtpSecurity", "SSL"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/alert-settings"))
                .andExpect(flash().attribute("error", "error.alert.email.host.required"));

        verify(emailNotifier, org.mockito.Mockito.never())
                .sendTest(any(), anyString(), anyString());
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





    @Test
    void theEmailChannelReusesTheWebhookTemplateAndCompletionTabExplainsItsPrerequisites() throws Exception {
        String page = render();

        assertThat(page).contains("id=\"webhookMessageTemplate\"")
                .doesNotContain("name=\"emailSubjectTemplate\"")
                .doesNotContain("name=\"emailBodyTemplate\"")
                .contains("data-alert-tab=\"completion\"")
                .contains("data-open-modal=\"alert-variable-help\"")
                .contains("id=\"alert-variable-help\"")
                .contains("categoryCode");
    }

}
