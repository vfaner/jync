package com.qqmu.jync.service.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetAddress;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.AlertConfigForm;
import com.qqmu.jync.model.AlertCategory;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.SmtpSecurity;
import com.qqmu.jync.repository.AlertConfigRepository;
import com.qqmu.jync.util.CryptoUtil;

/**
 * The alerting settings row: defaults, validation, and the webhook URL's stay-at-rest rules.
 *
 * <p>The URL is a bearer credential — anyone holding it can post into the chat room — so it is
 * encrypted like a database password. The settings page echoes it back only at the configured
 * connection-details level (完整 / 脱敏 / 严格), so the operator can see that it is stored.
 */
@ExtendWith(MockitoExtension.class)
class AlertConfigServiceTest {

    @Mock private AlertConfigRepository repository;

    private CryptoUtil crypto;
    private AlertConfigService service;

    @BeforeEach
    void setUp() {
        crypto = new CryptoUtil(new SyncProperties());
        service = new AlertConfigService(repository, crypto, false);
    }

    private static AlertConfigForm form(boolean enabled) {
        AlertConfigForm form = new AlertConfigForm();
        form.setEnabled(enabled);
        form.setFormat(AlertWebhookFormat.GENERIC);
        form.setCooldownMinutes(30);
        form.setCategories(List.of("SYNC_FAILURE", "POLL_STUCK"));
        return form;
    }

    @Test
    void aFreshInstallStartsDisabledWithEveryCategorySelected() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());

        AlertConfig config = service.load();

        assertThat(config.isEnabled()).isFalse();
        assertThat(config.getFormat()).isEqualTo(AlertWebhookFormat.GENERIC);
        assertThat(config.getCooldownMinutes()).isEqualTo(30);
        // A new installation that flips only the switch gets all seven checks, not a silent
        // "enabled but nothing selected".
        assertThat(config.enabledCategorySet()).containsExactlyInAnyOrder(AlertCategory.values());
        assertThat(service.webhookUrlOrNull()).isNull();
    }

    /**
     * Scheduled evaluation has no request locale, so the JVM default used to decide the
     * language of every alert. The setting makes that choice explicit and defaults to the
     * product's primary language.
     */
    @Test
    void aRowWithoutAnAlertLanguageDefaultsToChinese() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());

        AlertConfig config = service.load();

        assertThat(config.languageOrDefault()).isEqualTo(AlertConfig.LANGUAGE_ZH_CN);
        assertThat(config.alertLocale()).isEqualTo(Locale.SIMPLIFIED_CHINESE);
    }

    @Test
    void theAlertLanguageIsStoredAndALanguageTagIsNormalised() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(false);
        form.setLanguage("en-US");

        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getLanguage()).isEqualTo(AlertConfig.LANGUAGE_EN);
        assertThat(saved.getValue().alertLocale()).isEqualTo(Locale.ENGLISH);
    }

    @Test
    void anUnknownAlertLanguageIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(false);
        form.setLanguage("fr");

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.language");
    }

    @Test
    void savingAnEnabledConfigWithoutAUrlIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.save(form(true)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.required");
    }

    @Test
    void aSavedUrlIsEncryptedAndOnlyItsTailIsEverShown() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        form.setWebhookUrl("https://hooks.example.com/services/T000/B000/secret-token-1234");

        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getWebhookUrl()).startsWith(CryptoUtil.PREFIX);
        assertThat(saved.getValue().getWebhookUrl()).doesNotContain("secret-token");
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(saved.getValue()));

        assertThat(service.webhookUrlOrNull())
                .isEqualTo("https://hooks.example.com/services/T000/B000/secret-token-1234");
        // The page echo follows the connection-details level: the token only appears at FULL
        // (the shipped default); the masked form never contains it.
        com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level masked =
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.MASKED;
        // The token lives in the query string for the chat products; MASKED hides it there.
        String queryUrl = "https://hooks.example.com/services/T000/B000?access_token=secret-token-1234";
        assertThat(AlertConfigService.maskUrlForDisplay(queryUrl, masked))
                .doesNotContain("secret-token");
        assertThat(AlertConfigService.maskUrlForDisplay(service.webhookUrlOrNull(),
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.STRICT))
                .isEqualTo("https://…");
    }

    @Test
    void aBlankUrlOnResaveKeepsTheStoredSecret() {
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setEnabled(true);
        stored.setWebhookUrl(crypto.encrypt("https://hooks.example.com/keep-me-9999"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm form = form(true);
        form.setWebhookUrl("   ");
        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(crypto.decrypt(saved.getValue().getWebhookUrl()))
                .isEqualTo("https://hooks.example.com/keep-me-9999");
    }

    @Test
    void aMaskedEchoSubmittedUnchangedKeepsTheStoredSecret() {
        // The page echoes the saved address back into the field; at 脱敏/严格 that echo is
        // dots. Saving the form untouched must not replace the URL with the mask text.
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setEnabled(true);
        stored.setWebhookUrl(crypto.encrypt("https://hooks.example.com/real-4242"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm masked = form(true);
        masked.setWebhookUrl("https://hooks.example.com/real-4242?••••");
        service.save(masked);
        AlertConfigForm strict = form(true);
        strict.setWebhookUrl("https://…");
        service.save(strict);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository, org.mockito.Mockito.times(2)).save(saved.capture());
        for (AlertConfig config : saved.getAllValues()) {
            assertThat(crypto.decrypt(config.getWebhookUrl()))
                    .isEqualTo("https://hooks.example.com/real-4242");
        }
    }

    @Test
    void theEchoedFullUrlStillHonoursTheClearSwitch() {
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setWebhookUrl(crypto.encrypt("https://hooks.example.com/real-4242"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm form = form(false);
        form.setWebhookUrl("https://hooks.example.com/real-4242");   // the FULL-level echo
        form.setClearWebhookUrl(true);
        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getWebhookUrl()).isNull();
    }

    @Test
    void theEchoedFullUrlResavedUnchangedKeepsTheStoredValue() {
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setEnabled(true);
        stored.setWebhookUrl(crypto.encrypt("https://hooks.example.com/real-4242"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm form = form(true);
        form.setWebhookUrl("https://hooks.example.com/real-4242");
        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(crypto.decrypt(saved.getValue().getWebhookUrl()))
                .isEqualTo("https://hooks.example.com/real-4242");
    }

    @Test
    void aMaskedSecretEchoSubmittedUnchangedKeepsTheStoredSecret() {
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setEnabled(true);
        stored.setWebhookUrl(crypto.encrypt("https://hooks.example.com/real-4242"));
        stored.setWebhookSignSecret(crypto.encrypt("dingtalk-sign-secret"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm form = form(true);
        form.setWebhookSignSecret(AlertConfigService.SECRET_MASK);
        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(crypto.decrypt(saved.getValue().getWebhookSignSecret()))
                .isEqualTo("dingtalk-sign-secret");
    }

    @Test
    void clearingTheUrlRemovesIt() {
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setWebhookUrl(crypto.encrypt("https://hooks.example.com/gone-1111"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm form = form(false);
        form.setClearWebhookUrl(true);
        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getWebhookUrl()).isNull();
    }

    @Test
    void aTypedUrlWinsOverTheClearCheckbox() {
        // The "clear the stored URL" checkbox stays visible while a replacement is typed.
        // Letting the checkbox win silently discarded the new URL and left an enabled config
        // with no webhook, so notifications stopped without any error on the page.
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setEnabled(true);
        stored.setWebhookUrl(crypto.encrypt("https://hooks.example.com/old-0000"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm form = form(true);
        form.setWebhookUrl("https://hooks.example.com/new-2222");
        form.setClearWebhookUrl(true);
        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(crypto.decrypt(saved.getValue().getWebhookUrl()))
                .isEqualTo("https://hooks.example.com/new-2222");
    }

    @Test
    void anUndecryptableStoredUrlReadsAsNoneOnTheSettingsPage() {
        // The key file was replaced, or sync.crypto-* was changed after the URL was saved: the
        // ciphertext belongs to a key this instance no longer holds. The settings page must
        // still open — that is where the address is re-entered — so the masked tail reads as
        // "none stored". The send path stays strict: its callers decide what a failure means.
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setWebhookUrl(new CryptoUtil(cryptoProperties("another-password", "0011223344556677"))
                .encrypt("https://hooks.example.com/lost-7777"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        // The display layer (controller) catches the undecryptable key and shows "not set".
        assertThatThrownBy(service::webhookUrlOrNull).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void enablingWithOnlyAnUndecryptableStoredUrlIsRefused() {
        // "Unreadable" is the same as "none" on save too: flashing an enabled config whose URL
        // nothing can decrypt would silently stop every notification with no error on the page.
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setWebhookUrl(new CryptoUtil(cryptoProperties("another-password", "0011223344556677"))
                .encrypt("https://hooks.example.com/lost-8888"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm form = form(true);
        form.setWebhookUrl("   ");

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.required");
    }

    private static SyncProperties cryptoProperties(String password, String salt) {
        SyncProperties properties = new SyncProperties();
        properties.setCryptoPassword(password);
        properties.setCryptoSalt(salt);
        return properties;
    }

    @Test
    void anInvalidUrlSchemeIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        form.setWebhookUrl("ftp://hooks.example.com/x");

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.invalid");
    }

    /**
     * The URL is typed by an administrator but fetched by the server process, so an address
     * that only means something from inside this host turns "save a webhook" into a request
     * the operator never sees. Loopback, private ranges and the IPv6 unique-local range are
     * refused unless the deployment states that its webhooks live on the intranet.
     */
    @Test
    void aWebhookOnTheLoopbackInterfaceIsRefusedByDefault() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        form.setWebhookUrl("http://127.0.0.1:8080/hook");

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.private");
    }

    @Test
    void aWebhookOnAPrivateNetworkIsRefusedByDefault() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        form.setWebhookUrl("https://10.1.2.3/hook");

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.private");
    }

    @Test
    void anIPv6UniqueLocalWebhookIsRefusedByDefault() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        // fc00::/7 is the IPv6 counterpart of RFC 1918; Java's isSiteLocalAddress does not
        // recognise it, so it is the explicit prefix check that catches it.
        form.setWebhookUrl("http://[fd00::1]/hook");

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.private");
    }

    /** The cloud metadata endpoint answers from inside the host even on an otherwise public IP. */
    @Test
    void theCloudMetadataAddressIsRefusedEvenWhenPrivateTargetsAreAllowed() {
        AlertConfigService permissive = new AlertConfigService(repository, crypto, true);
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        form.setWebhookUrl("http://100.100.100.200/latest/meta-data");

        assertThatThrownBy(() -> permissive.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.invalid");
    }

    /**
     * A hostname can answer with several A records. Checking only the first lets a public
     * answer vouch for a private one the actual fetch may connect to instead — every
     * resolved address must pass the policy, not just the one lookup happened to return.
     */
    @Test
    void everyResolvedAddressMustPassThePolicyNotJustTheFirst() throws Exception {
        InetAddress[] mixed = {
                InetAddress.getByName("93.184.216.34"),
                InetAddress.getByName("127.0.0.1")};

        assertThatThrownBy(() -> service.checkResolvedAddresses(mixed))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.private");
    }

    @Test
    void aNeverPublicAddressCannotHideBehindAPublicOne() throws Exception {
        AlertConfigService permissive = new AlertConfigService(repository, crypto, true);
        InetAddress[] mixed = {
                InetAddress.getByName("93.184.216.34"),
                InetAddress.getByName("100.100.100.200")};

        assertThatThrownBy(() -> permissive.checkResolvedAddresses(mixed))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.invalid");
    }

    /** An intranet deployment sets the flag and keeps its existing private webhook. */
    @Test
    void aPrivateWebhookIsAcceptedWhenTheOperatorOptsIn() {
        AlertConfigService permissive = new AlertConfigService(repository, crypto, true);
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        form.setWebhookUrl("http://10.1.2.3/hook");

        permissive.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(crypto.decrypt(saved.getValue().getWebhookUrl()))
                .isEqualTo("http://10.1.2.3/hook");
    }

    @Test
    void anEnabledConfigNeedsAtLeastOneCategory() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(true);
        form.setWebhookUrl("https://hooks.example.com/x");
        form.setCategories(List.of());

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.categories.required");
    }

    @Test
    void anUnknownCategoryIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(false);
        form.setCategories(List.of("SYNC_FAILURE", "NOT_A_CATEGORY"));

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.categories.invalid");
    }

    @Test
    void theCooldownIsLimitedToItsAllowedRange() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm negative = form(false);
        negative.setCooldownMinutes(-1);

        assertThatThrownBy(() -> service.save(negative))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.cooldown");

        AlertConfigForm tooLong = form(false);
        tooLong.setCooldownMinutes(1441);
        assertThatThrownBy(() -> service.save(tooLong))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.cooldown");

        // 0 or >= 5: a 1–4 minute repeat is neither "off" nor the supported floor.
        AlertConfigForm tooShort = form(false);
        tooShort.setCooldownMinutes(4);
        assertThatThrownBy(() -> service.save(tooShort))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.cooldown");
    }

    @Test
    void aZeroCooldownMeansFirstAlertAndRecoveryOnly() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = form(false);
        form.setCooldownMinutes(0);

        assertThatCode(() -> service.save(form)).doesNotThrowAnyException();
    }

    @Test
    void categoriesRoundTripThroughTheStoredCsv() {
        AlertConfig config = new AlertConfig();
        config.setCategories("POLL_STUCK,DATA_DRIFT");

        assertThat(config.enabledCategorySet())
                .containsExactlyInAnyOrder(AlertCategory.POLL_STUCK, AlertCategory.DATA_DRIFT);
        assertThat(config.enabledCategorySet()).doesNotContain(AlertCategory.SYNC_FAILURE);
    }

    @Test
    void aLegacyRowWithoutCategoriesMeansEveryCategory() {
        AlertConfig config = new AlertConfig();
        config.setCategories(null);

        assertThat(config.enabledCategorySet()).containsExactlyInAnyOrder(AlertCategory.values());
        verify(repository, org.mockito.Mockito.never()).save(any());
    }

    // ---- email channel: the SMTP password follows the webhook URL's stay-at-rest rules ----

    private static AlertConfigForm emailForm() {
        AlertConfigForm form = form(true);
        form.setWebhookUrl("https://hooks.example.com/x");
        form.setEmailEnabled(true);
        form.setSmtpHost("smtp.example.com");
        form.setSmtpPort(465);
        form.setSmtpSecurity(SmtpSecurity.SSL);
        form.setSmtpUsername("alert");
        form.setSmtpPassword("mail-pass-123");
        form.setEmailFrom("jync@example.com");
        form.setEmailRecipients("ops@example.com, dba@example.com");
        return form;
    }

    @Test
    void enablingEmailWithoutAHostIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setSmtpHost(null);

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.host.required");
    }

    @Test
    void enablingEmailWithoutRecipientsIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setEmailRecipients("  ");

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.recipients.required");
    }

    @Test
    void aUsernameDemandsAPassword() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setSmtpPassword(null);

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.password.required");
    }

    @Test
    void anAnonymousIntranetRelayNeedsNoPassword() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setSmtpUsername(null);
        form.setSmtpPassword(null);

        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getSmtpUsername()).isNull();
        assertThat(saved.getValue().getSmtpPassword()).isNull();
    }

    @Test
    void theSmtpPasswordIsStoredEncryptedAndResolvedForDelivery() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());

        service.save(emailForm());

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getSmtpPassword()).startsWith(CryptoUtil.PREFIX);
        assertThat(saved.getValue().getSmtpPassword()).doesNotContain("mail-pass-123");
        assertThat(saved.getValue().getEmailRecipients())
                .isEqualTo("ops@example.com,dba@example.com");
        assertThat(service.smtpPasswordStored()).isFalse(); // not stored until findById returns it

        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(saved.getValue()));
        SmtpSettings settings = service.emailSettingsOrNull();
        assertThat(settings).isNotNull();
        assertThat(settings.host()).isEqualTo("smtp.example.com");
        assertThat(settings.port()).isEqualTo(465);
        assertThat(settings.security()).isEqualTo(SmtpSecurity.SSL);
        assertThat(settings.password()).isEqualTo("mail-pass-123");
        assertThat(settings.recipients()).containsExactly("ops@example.com", "dba@example.com");
        assertThat(service.smtpPasswordStored()).isTrue();
    }

    @Test
    void aBlankPasswordFieldOnResaveKeepsTheStoredSecret() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        service.save(emailForm());
        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        AlertConfig stored = saved.getValue();
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm resave = emailForm();
        resave.setSmtpPassword(null);
        service.save(resave);

        assertThat(stored.getSmtpPassword()).startsWith(CryptoUtil.PREFIX);
        assertThat(crypto.decrypt(stored.getSmtpPassword())).isEqualTo("mail-pass-123");
    }

    @Test
    void theClearCheckboxDropsTheStoredPassword() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        service.save(emailForm());
        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        AlertConfig stored = saved.getValue();
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigForm resave = emailForm();
        resave.setSmtpUsername(null);
        resave.setSmtpPassword(null);
        resave.setClearSmtpPassword(true);
        service.save(resave);

        assertThat(stored.getSmtpPassword()).isNull();
        assertThat(service.emailSettingsOrNull().password()).isNull();
    }

    @Test
    void anInvalidRecipientOrFromAddressIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm badRecipient = emailForm();
        badRecipient.setEmailRecipients("ops@example.com, not-an-address");
        assertThatThrownBy(() -> service.save(badRecipient))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.recipients.invalid");

        AlertConfigForm badFrom = emailForm();
        badFrom.setEmailFrom("jync@");
        assertThatThrownBy(() -> service.save(badFrom))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.from.invalid");
    }

    /**
     * The CSV lands in a varchar(1024): a few long-but-valid addresses would otherwise pass
     * validation and die at persist with a 500, saving nothing.
     */
    @Test
    void aRecipientListLongerThanTheColumnIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        StringBuilder addresses = new StringBuilder();
        String domain = "@example.com";
        String local = "x".repeat(60);
        for (int i = 0; i < 15; i++) {
            if (i > 0) {
                addresses.append(',');
            }
            addresses.append(i).append(local + i).append(domain);
        }
        assertThat(addresses.length()).isGreaterThan(AlertConfigService.MAX_RECIPIENTS_LENGTH);
        form.setEmailRecipients(addresses.toString());

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.recipients.tooLong");
    }

    /**
     * Either channel alone may carry the alerts: a deployment that only has a mailbox (no
     * chat webhook) must be able to switch alerting on.
     */
    @Test
    void emailAloneMayCarryTheAlerts() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setWebhookUrl(null);

        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().isEnabled()).isTrue();
        assertThat(saved.getValue().getWebhookUrl()).isNull();
        assertThat(saved.getValue().emailEnabledOrFalse()).isTrue();
    }

    /** With no webhook, an incomplete email draft fails with its own precise key. */
    @Test
    void anIncompleteEmailDraftFailsWithItsOwnKey() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setWebhookUrl(null);
        form.setSmtpHost(null);

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.host.required");
    }

    /**
     * The test button must mirror the save rule: ticking "clear the stored password" means
     * the next save has none, so a test that silently used the stored one would report a
     * success the save then rejects.
     */
    @Test
    void theEmailTestIgnoresTheStoredPasswordWhenTheClearBoxIsTicked() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        service.save(emailForm());

        AlertConfigForm testForm = emailForm();
        testForm.setSmtpPassword(null);
        testForm.setSmtpUsername(null); // anonymous relay: no password is legitimate
        testForm.setClearSmtpPassword(true);

        // The clear box wins over the stored secret: the draft sends anonymously, and a
        // subsequent save would drop the credential too.
        assertThat(service.emailSettingsForTest(testForm).password()).isNull();
    }

    @Test
    void anOutOfRangePortIsRefused() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setSmtpPort(70000);

        assertThatThrownBy(() -> service.save(form))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.port");
    }

    @Test
    void aBlankPortFallsBackToTheSecurityModesConventionalPort() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm form = emailForm();
        form.setSmtpPort(null);

        service.save(form);

        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(saved.getValue()));
        assertThat(service.emailSettingsOrNull().port()).isEqualTo(465);
    }

    @Test
    void emailSettingsStayNullWhileTheChannelIsOffOrIncomplete() {
        when(repository.findById(AlertConfigService.SINGLETON_ID)).thenReturn(Optional.empty());
        AlertConfigForm off = emailForm();
        off.setEmailEnabled(false);
        service.save(off);
        ArgumentCaptor<AlertConfig> saved = ArgumentCaptor.forClass(AlertConfig.class);
        verify(repository).save(saved.capture());
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(saved.getValue()));
        assertThat(service.emailSettingsOrNull()).isNull();

        // A hand-edited row that lost its host must not produce a half-usable channel.
        saved.getValue().setEmailEnabled(true);
        saved.getValue().setSmtpHost(null);
        assertThat(service.emailSettingsOrNull()).isNull();
    }

    @Test
    void anImportedEmailRowIsNormalizedAndHeldToTheSameRules() {
        AlertConfig config = new AlertConfig();
        config.setEnabled(false);
        config.setEmailEnabled(true);
        config.setSmtpHost("smtp.example.com");
        config.setEmailFrom("jync@example.com");
        config.setEmailRecipients("ops@example.com");
        config.setSmtpUsername("alert");
        // username without a decryptable password: the page refuses this, so must the import.
        assertThatThrownBy(() -> service.validateImported(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.email.password.required");

        config.setSmtpUsername(null);
        service.validateImported(config);
        assertThat(config.getSmtpSecurity()).isEqualTo(SmtpSecurity.STARTTLS);
        assertThat(config.emailEnabledOrFalse()).isTrue();
    }

    @Test
    void theWebhookUrlEchoFollowsTheConnectionDetailsLevel() {
        String url = "https://oapi.dingtalk.com/robot/send?access_token=tk-123";
        assertThat(AlertConfigService.maskUrlForDisplay(url,
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.FULL))
                .isEqualTo(url);
        assertThat(AlertConfigService.maskUrlForDisplay(url,
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.MASKED))
                .isEqualTo("https://oapi.dingtalk.com/robot/…?••••");
        // Feishu/Slack keep the token in the last PATH segment — the query-only mask
        // printed it in full.
        assertThat(AlertConfigService.maskUrlForDisplay(
                "https://open.feishu.cn/open-apis/bot/v2/hook/6f3a-uuid",
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.MASKED))
                .isEqualTo("https://open.feishu.cn/open-apis/bot/v2/hook/…");
        assertThat(AlertConfigService.maskUrlForDisplay(url,
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.STRICT))
                .isEqualTo("https://…");
        // A URL without a query string has no access token to hide.
        assertThat(AlertConfigService.maskUrlForDisplay("https://hooks.example.com/x",
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.MASKED))
                .isEqualTo("https://hooks.example.com/…");
        // userinfo is a credential as well; it never survives the mask.
        assertThat(AlertConfigService.maskUrlForDisplay("https://user:pw@hooks.example.com/hook/x",
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.MASKED))
                .isEqualTo("https://hooks.example.com/hook/…");
        assertThat(AlertConfigService.maskUrlForDisplay(null,
                com.qqmu.jync.service.settings.ConnectionDetailsPolicy.Level.FULL))
                .isNull();
    }

    @Test
    void oneSnapshotReadsTheRowOnceAndDecryptsEachSecretOnce() {
        CryptoUtil spyCrypto = org.mockito.Mockito.spy(crypto);
        AlertConfigService snapshotService = new AlertConfigService(repository, spyCrypto, false);
        AlertConfig stored = new AlertConfig();
        stored.setId(AlertConfigService.SINGLETON_ID);
        stored.setEnabled(true);
        stored.setWebhookUrl(spyCrypto.encrypt("https://hooks.example.com/snap"));
        stored.setWebhookSignSecret(spyCrypto.encrypt("sign-secret"));
        stored.setEmailEnabled(true);
        stored.setSmtpHost("smtp.example.com");
        stored.setEmailFrom("jync@example.com");
        stored.setEmailRecipients("ops@example.com");
        stored.setSmtpUsername("alert");
        stored.setSmtpPassword(spyCrypto.encrypt("mail-pass"));
        when(repository.findById(AlertConfigService.SINGLETON_ID))
                .thenReturn(Optional.of(stored));

        AlertConfigService.Snapshot snapshot = snapshotService.snapshot();
        assertThat(snapshot.config().isEnabled()).isTrue();
        assertThat(snapshot.webhookUrlOrNull())
                .isEqualTo("https://hooks.example.com/snap");
        assertThat(snapshot.webhookUrlOrNull())
                .isEqualTo("https://hooks.example.com/snap");
        assertThat(snapshot.webhookSignSecretOrNull()).isEqualTo("sign-secret");
        assertThat(snapshot.webhookSignSecretOrNull()).isEqualTo("sign-secret");
        SmtpSettings settings = snapshot.emailSettingsOrNull();
        assertThat(settings).isNotNull();
        assertThat(settings.password()).isEqualTo("mail-pass");
        assertThat(snapshot.emailSettingsOrNull()).isSameAs(settings);
        assertThat(snapshot.smtpPasswordStored()).isTrue();

        verify(repository, org.mockito.Mockito.times(1))
                .findById(AlertConfigService.SINGLETON_ID);
        verify(spyCrypto, org.mockito.Mockito.times(3))
                .decrypt(org.mockito.ArgumentMatchers.anyString());
    }


    @Test
    void importedRecipientsAreNormalizedToCanonicalCsv() {
        AlertConfig config = new AlertConfig();
        config.setEnabled(false);
        config.setEmailEnabled(false);
        config.setSmtpHost("smtp.example.com");
        config.setEmailFrom("jync@example.com");
        config.setEmailRecipients(" a@example.com ;  b@example.com ");

        service.validateImported(config);

        assertThat(config.getEmailRecipients()).isEqualTo("a@example.com,b@example.com");
    }
}
