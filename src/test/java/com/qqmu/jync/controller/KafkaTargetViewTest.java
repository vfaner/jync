package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.dto.KafkaTargetForm;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.kafka.KafkaTargetService;

@WebMvcTest(KafkaTargetController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class KafkaTargetViewTest {

    private static final Pattern KAFKA_TAB_ACTIVE =
            Pattern.compile("data-tab=\"kafka\"[^>]*aria-current=\"page\"");

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private KafkaTargetService kafkaTargets;

    @MockitoBean
    private com.qqmu.jync.service.settings.ConnectionDetailsPolicy connectionDetails;

    @Test
    void theListShowsTheTargetButNeverTheStoredSecret() throws Exception {
        KafkaTarget target = target();
        target.setSaslPasswordEnc("enc:top-secret-cipher");
        when(kafkaTargets.findAll()).thenReturn(List.of(target));

        String page = html(mvc.perform(get("/kafka/targets").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page).contains("events").contains("kafka1:9092")
                .doesNotContain("top-secret-cipher").doesNotContain("enc:");
        assertThat(KAFKA_TAB_ACTIVE.matcher(page).find()).isTrue();
    }

    @Test
    void theBrokerAddressIsMaskedWhenTheSecurityPolicyAsksForIt() throws Exception {
        when(kafkaTargets.findAll()).thenReturn(List.of(target()));
        when(connectionDetails.maskedFor(any())).thenReturn(true);

        String page = html(mvc.perform(get("/kafka/targets").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page).contains("kafka1.***:****").doesNotContain("kafka1:9092");
    }

    @Test
    void aViewerGetsNoWriteControls() throws Exception {
        when(kafkaTargets.findAll()).thenReturn(List.of(target()));

        String page = html(mvc.perform(get("/kafka/targets").with(as(UserRole.VIEWER)))
                .andExpect(status().isOk()));

        assertThat(page).doesNotContain("href=\"/kafka/targets/new\"")
                .doesNotContain("/kafka/targets/3/delete")
                .doesNotContain("/kafka/targets/3/edit");
    }

    @Test
    void theEditFormNeverReceivesTheStoredSecret() throws Exception {
        when(kafkaTargets.formFor(3L)).thenReturn(KafkaTargetForm.from(target()));

        String page = html(mvc.perform(get("/kafka/targets/3/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page).contains("name=\"rawPassword\"")
                .contains("autocomplete=\"new-password\"")
                .doesNotContain("enc:");
    }

    @Test
    void theNewFormOffersTheKafkaFields() throws Exception {
        String page = html(mvc.perform(get("/kafka/targets/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page).contains("name=\"bootstrapServers\"")
                .contains("name=\"topicTemplate\"")
                .contains("name=\"securityProtocol\"")
                .contains("name=\"saslMechanism\"")
                .contains("name=\"skipFullLoad\"")
                .contains("name=\"includeBefore\"")
                .contains("id=\"includeBefore\"")
                .contains("class=\"field is-hidden\" id=\"before-max-field\"")
                .contains("class=\"code-block kafka-sample-code\""
                        + " id=\"mq-sample-value-default\"")
                .contains("class=\"code-block kafka-sample-code is-hidden\""
                        + " id=\"mq-sample-value-before\"")
                .contains("name=\"keyMode\"")
                .contains("name=\"tombstoneDeletes\"")
                .contains("name=\"sslStoreType\"")
                .contains("name=\"sslTruststoreLocation\"")
                .contains("name=\"sslTruststorePassword\"")
                .contains("kafka-form-layout")
                .contains("Message example")
                .contains("\"op\": \"UPSERT\"");
    }

    @Test
    void theExampleShowsBeforeWhenIncludeBeforeIsEnabled() throws Exception {
        KafkaTarget target = target();
        target.setIncludeBefore(true);
        when(kafkaTargets.formFor(3L)).thenReturn(KafkaTargetForm.from(target));

        String page = html(mvc.perform(get("/kafka/targets/3/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page).contains("name=\"includeBefore\"")
                .contains("id=\"includeBefore\"")
                .contains("\"before\": {\"ID\": 42, \"NAME\": \"old-widget\","
                        + " \"AMOUNT\": \"10.00\"}")
                .contains("id=\"mq-sample-value-before\"")
                .contains("id=\"mq-sample-value-default\"")
                .contains("class=\"code-block kafka-sample-code is-hidden\""
                        + " id=\"mq-sample-value-default\"")
                .contains("class=\"code-block kafka-sample-code\""
                        + " id=\"mq-sample-value-before\"")
                .contains("class=\"field\" id=\"before-max-field\"");
    }

    @Test
    void aRocketMqFormShowsTheRocketTransportDetailsInTheExample() throws Exception {
        KafkaTargetForm form = KafkaTargetForm.from(target());
        form.setMqType(com.qqmu.jync.model.MqType.ROCKETMQ);
        when(kafkaTargets.formFor(3L)).thenReturn(form);

        String page = html(mvc.perform(get("/kafka/targets/3/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page)
                .contains("class=\"small muted is-hidden\" id=\"mq-sample-hint-kafka\"")
                .contains("class=\"small muted\" id=\"mq-sample-hint-rocket\"")
                .contains("placeholder=\"namesrv1:9876,namesrv2:9876\"")
                .contains("data-ph-kafka=\"kafka1:9092,kafka2:9092\"");
    }

    @Test
    void theHealthEndpointCapsHowManyTargetsOneRequestMayProbe() throws Exception {
        when(kafkaTargets.health(any(), any(), eq(false))).thenReturn(List.of());
        String ids = IntStream.rangeClosed(1, 50)
                .mapToObj(String::valueOf).collect(Collectors.joining(","));

        mvc.perform(get("/kafka/targets/health").param("ids", ids).with(as(UserRole.ADMIN)))
                .andExpect(status().isOk());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<Long>> captor = ArgumentCaptor.forClass(List.class);
        verify(kafkaTargets).health(captor.capture(), any(), eq(false));
        assertThat(captor.getValue()).hasSize(40).startsWith(1L).endsWith(40L);
    }

    private String html(ResultActions action) throws Exception {
        return action.andReturn().getResponse().getContentAsString();
    }

    private static KafkaTarget target() {
        KafkaTarget target = new KafkaTarget();
        target.setId(3L);
        target.setName("events");
        target.setBootstrapServers("kafka1:9092");
        target.setTopicTemplate("jync-changes");
        return target;
    }

    private static RequestPostProcessor as(UserRole role) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername(role == UserRole.ADMIN ? "admin" : "view");
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }
}
