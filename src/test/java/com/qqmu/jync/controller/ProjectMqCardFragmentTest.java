package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.Locale;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.kafka.KafkaTargetService;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

/**
 * The message-queue target card has its own 5-second fragment endpoint: before it, the card's
 * sent counter froze at the last full page render while the CDC card next to it kept ticking.
 */
@WebMvcTest(ProjectController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ProjectMqCardFragmentTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ProjectService projectService;

    @MockitoBean
    private DatabaseConfigService databaseConfigService;

    @MockitoBean
    private CdcOperationsService cdcOperationsService;

    @MockitoBean
    private CdcConsumerManager cdcConsumerManager;

    @MockitoBean
    private CdcPositionStore cdcPositionStore;

    @MockitoBean
    private RedisTargetService redisTargetService;

    @MockitoBean
    private KafkaTargetService kafkaTargetService;

    @Test
    void theFragmentCarriesTheLiveSentCounterAndItsOwnRefreshUrl() throws Exception {
        Project project = new Project();
        project.setId(22L);
        project.setName("p");
        project.setTargetKind(SyncTargetKind.KAFKA);
        project.setTargetKafkaId(5L);
        when(projectService.findById(22L)).thenReturn(Optional.of(project));
        KafkaTarget target = new KafkaTarget();
        target.setId(5L);
        target.setName("events");
        when(kafkaTargetService.find(5L)).thenReturn(Optional.of(target));
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.addUpserts(7);
        stats.touchEvent(System.currentTimeMillis());
        when(cdcConsumerManager.statsFor(22L)).thenReturn(stats);

        String fragment = mvc.perform(get("/projects/22/mq-card").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("id=\"mq-target-card\"")
                .contains("data-refresh-url=\"/projects/22/mq-card\"")
                .contains("id=\"mq-target-sent\"")
                .contains("id=\"mq-target-consumer\"")
                .contains(">7<")
                .doesNotContain("<html");
    }

    /** The health row names the protocol actually connected, not Kafka for every MQ target. */
    @Test
    void aRocketMqTargetLabelsTheHealthRowAsRocketMq() throws Exception {
        Project project = new Project();
        project.setId(24L);
        project.setName("p");
        project.setTargetKind(SyncTargetKind.KAFKA);
        project.setTargetKafkaId(6L);
        when(projectService.findById(24L)).thenReturn(Optional.of(project));
        KafkaTarget target = new KafkaTarget();
        target.setId(6L);
        target.setName("events");
        target.setMqType(MqType.ROCKETMQ);
        when(kafkaTargetService.find(6L)).thenReturn(Optional.of(target));

        String fragment = mvc.perform(get("/projects/24/mq-card")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("RocketMQ 连接").doesNotContain("Kafka 连接");
    }

    @Test
    void aDatabaseTargetProjectGetsNoCardSoThePollerReloadsOnce() throws Exception {
        Project project = new Project();
        project.setId(23L);
        project.setName("p");
        project.setTargetKind(SyncTargetKind.JDBC);
        when(projectService.findById(23L)).thenReturn(Optional.of(project));

        String fragment = mvc.perform(get("/projects/23/mq-card").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).doesNotContain("mq-target-card");
        assertThat(fragment).doesNotContain("id=\"mq-target-sent\"");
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
