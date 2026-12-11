package com.qqmu.jync.service.alert;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.ServerSetupTest;

import jakarta.mail.internet.MimeMessage;

/**
 * 告警邮件的真实 SMTP 冒烟（JVM 内 GreenMail，无 Docker）：用明文 + AUTH 登录投递一封
 * 中文主题/正文的邮件并断言送达与编码；再用错误口令断言失败被如实记录、且详情不含口令。
 * 覆盖"配置层（host/port/用户名口令/发件人/收件人）到编码"的完整链路。
 */
class AlertEmailSmtpE2ETest {

    private GreenMail mail;

    @BeforeEach
    void start() {
        mail = new GreenMail(ServerSetupTest.SMTP);
        mail.setUser("user@example.com", "user@example.com", "secret");
        mail.start();
    }

    @AfterEach
    void stop() {
        mail.stop();
    }

    private SmtpSettings settings(String password) {
        return new SmtpSettings("127.0.0.1", mail.getSmtp().getPort(), com.qqmu.jync.model.SmtpSecurity.NONE,
                "user@example.com", password, "jync@example.com",
                List.of("user@example.com"));
    }

    @Test
    void aChineseAlertLandsOnTheWireWithTheConfiguredCredentials() throws Exception {
        AlertEmailNotifier notifier = new AlertEmailNotifier();

        assertThat(notifier.sendNow(settings("secret"), "【Jync 告警】测试", "同步失败：表 STUDENT"))
                .isTrue();

        MimeMessage[] received = mail.getReceivedMessages();
        assertThat(received).hasSize(1);
        assertThat(received[0].getSubject()).isEqualTo("【Jync 告警】测试");
        assertThat(received[0].getContent().toString()).isEqualTo("同步失败：表 STUDENT");
        assertThat(notifier.lastDelivery().ok()).isTrue();
    }

    @Test
    void aRejectedLoginReportsTheServerReasonWithoutThePassword() {
        AlertEmailNotifier notifier = new AlertEmailNotifier();

        assertThat(notifier.sendNow(settings("wrong-secret"), "s", "b")).isFalse();

        AlertEmailNotifier.Delivery delivery = notifier.lastDelivery();
        assertThat(delivery.ok()).isFalse();
        assertThat(delivery.detail()).isNotBlank().contains("Authentication");
        assertThat(delivery.detail()).doesNotContain("wrong-secret");
        assertThat(mail.getReceivedMessages()).isEmpty();
    }
}
