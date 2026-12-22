package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.cdc.CdcProbeResult;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;

/**
 * C1 策略卡片在控制器层的四件事:合法策略透传、非法策略拦下且不透传、非 MySQL 源库
 * 连卡片都不渲染、新建 MySQL 项目探测通过时 CDC 默认选中(探测抛异常绝不阻断渲染)。
 *
 * <p>搭法照抄 ProjectLockViewTest(@WebMvcTest + @Import(GlobalModelAdvice) +
 * github-url 属性);POST 用例带 csrf(),类级 @WithMockUser(roles="ADMIN") 满足
 * SecurityConfig 对 POST /** 的角色要求。断言全部落在结构性 HTML 片段上
 * (value=/picked/checked/data-original-strategy),不依赖渲染语言。
 */
@WebMvcTest(ProjectController.class)
@Import({GlobalModelAdvice.class, com.qqmu.jync.service.ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
@WithMockUser(roles = "ADMIN")
class ProjectControllerStrategyTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private ProjectService projectService;
    @MockitoBean private DatabaseConfigService databaseConfigService;
    @MockitoBean private CdcOperationsService cdcOperationsService;
    @MockitoBean private CdcConsumerManager cdcConsumerManager;
    @MockitoBean private CdcPositionStore cdcPositionStore;
    @MockitoBean private RedisTargetService redisTargetService;

    /** Stubs the detail route for a project whose source has the given type (null = no source). */
    private Project stubDetail(DatabaseType sourceType) {
        Project project = new Project();
        project.setId(1L);
        project.setName("proj");
        // saveConfig 测试需要 enabled=false:运行中的项目后端会拒绝改配置(兜底保护)。
        project.setEnabled(false);
        project.setSourceDbId(sourceType == null ? null : 5L);
        when(projectService.findById(1L)).thenReturn(Optional.of(project));
        when(projectService.loadConfig(project)).thenReturn(new SyncConfig());
        when(databaseConfigService.findAll()).thenReturn(List.of());
        when(projectService.findTask(1L)).thenReturn(Optional.empty());
        when(projectService.findProgress(1L)).thenReturn(List.of());
        when(projectService.isScheduled(1L)).thenReturn(false);
        when(projectService.listSourceObjects(1L)).thenReturn(new ProjectService.SourceObjects());
        if (sourceType != null) {
            DatabaseConfig source = new DatabaseConfig();
            source.setId(5L);
            source.setType(sourceType);
            when(databaseConfigService.findById(5L)).thenReturn(Optional.of(source));
        }
        return project;
    }

    /** Turns the stubbed detail project into a BINLOG_CDC project (enabled per parameter). */
    private Project stubCdcDetail(boolean enabled) {
        return stubCdcDetail(enabled, false);
    }

    private Project stubCdcDetail(boolean enabled, boolean truncate) {
        Project project = stubDetail(DatabaseType.MYSQL);
        project.setEnabled(enabled);
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.setTruncateBeforeInitialLoad(truncate);
        when(projectService.loadConfig(project)).thenReturn(config);
        return project;
    }

    /** Stubs a stopped PG logical CDC project with the given source type and plugin. */
    private Project stubPgLogicalDetail(DatabaseType sourceType, String pgPlugin) {
        Project project = stubDetail(sourceType);
        project.setEnabled(false);
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.PG_LOGICAL_CDC);
        config.setPgPlugin(pgPlugin);
        when(projectService.loadConfig(project)).thenReturn(config);
        return project;
    }

    /** The full @RequestParam list of ProjectController.saveConfig, strategy filled per case. */
    private org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder configPost(
            String captureStrategy) {
        return post("/projects/1/config").with(csrf())
                .param("tables", "orders", "orders_history")
                .param("views", "v_orders")
                .param("procedures", "p_nightly")
                .param("syncStructure", "true")
                .param("syncData", "true")
                .param("syncIndexes", "true")
                .param("syncViews", "true")
                .param("syncProcedures", "true")
                .param("allowDrop", "false")
                .param("syncDeletes", "true")
                .param("disableTargetConstraints", "true")
                .param("truncateBeforeInitialLoad", "false")
                .param("pollIntervalMs", "5000")
                .param("cronExpression", "0 0/30 * * * ?")
                .param("batchSize", "500")
                .param("captureStrategy", captureStrategy);
    }

    /** The strategy-card label block whose radio carries the given value. */
    private static String cardOf(String page, String value) {
        int at = page.indexOf("value=\"" + value + "\"");
        assertThat(at).as("card for " + value).isPositive();
        int labelStart = page.lastIndexOf("<label", at);
        return page.substring(labelStart, at + value.length() + 40);
    }

    @Test
    void saveConfigAcceptsValidStrategy() throws Exception {
        stubDetail(DatabaseType.MYSQL);

        MvcResult result = mvc.perform(configPost("FULL_COMPARE"))
                .andExpect(status().is3xxRedirection())
                .andReturn();

        // 无 error flash;切换成功给的是 strategy-switched 提示(before=POLLING → FULL_COMPARE)。
        assertThat(result.getFlashMap().get("error")).isNull();
        assertThat(result.getFlashMap().get("message")).isEqualTo("msg.project.strategy.switched");
        verify(projectService).saveConfig(eq(1L), any(), eq("FULL_COMPARE"), any());
    }

    @Test
    void saveConfigRejectsUnknownStrategy() throws Exception {
        stubDetail(DatabaseType.MYSQL);

        MvcResult result = mvc.perform(configPost("TIME_TRAVEL"))
                .andExpect(status().is3xxRedirection())
                .andReturn();

        assertThat(result.getFlashMap().get("error")).isEqualTo("error.project.strategy.invalid");
        verify(projectService).saveConfig(eq(1L), any(), isNull(), any());   // 非法值不透传
    }

    @Test
    void saveConfigPersistsCdcIdlePollMs() throws Exception {
        stubDetail(DatabaseType.ORACLE);

        mvc.perform(configPost("POLLING").param("cdcIdlePollMs", "250"))
                .andExpect(status().is3xxRedirection());

        ArgumentCaptor<SyncConfig> captor = ArgumentCaptor.forClass(SyncConfig.class);
        verify(projectService).saveConfig(eq(1L), captor.capture(), eq("POLLING"), any());
        assertThat(captor.getValue().getCdcIdlePollMs()).isEqualTo(250L);
    }

    @Test
    void saveConfigTreatsMissingIdlePollAsEngineDefault() throws Exception {
        stubDetail(DatabaseType.ORACLE);

        // 不带该参数(旧表单/直接 API):落库 null,由消费端回退各引擎默认值。
        mvc.perform(configPost("POLLING"))
                .andExpect(status().is3xxRedirection());

        ArgumentCaptor<SyncConfig> captor = ArgumentCaptor.forClass(SyncConfig.class);
        verify(projectService).saveConfig(eq(1L), captor.capture(), eq("POLLING"), any());
        assertThat(captor.getValue().getCdcIdlePollMs()).isNull();
    }

    @Test
    void saveConfigRejectsIdlePollBelowTheSafetyFloor() throws Exception {
        stubDetail(DatabaseType.ORACLE);

        MvcResult result = mvc.perform(configPost("POLLING").param("cdcIdlePollMs", "10"))
                .andExpect(status().is3xxRedirection())
                .andReturn();

        assertThat(result.getFlashMap().get("error"))
                .isEqualTo("error.project.cdc.idle.poll.too.small");
        // 拒绝时整份配置都不得落库,避免半写状态。
        verify(projectService, never()).saveConfig(anyLong(), any(), any());
    }


    @Test
    void kingbaseDetailShowsKingbaseCdcAndOnlyKingbasePlugins() throws Exception {
        stubStrategyDetail(DatabaseType.KINGBASE, CaptureStrategy.PG_LOGICAL_CDC);

        String page = mvc.perform(get("/projects/1").header("Accept-Language", "zh-CN"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("人大金仓逻辑 CDC")
                .contains("value=\"PG_LOGICAL_CDC\"")
                .contains("value=\"syslogical_output\"")
                .doesNotContain("value=\"pgoutput\"")
                .doesNotContain("id=\"pgStreaming\"")
                .doesNotContain("PostgreSQL 逻辑解码 CDC");
    }

    @Test
    void postgresDetailShowsPgOutputAndStreamingButNotSyslogicalOutput() throws Exception {
        stubStrategyDetail(DatabaseType.POSTGRESQL, CaptureStrategy.PG_LOGICAL_CDC);

        String page = mvc.perform(get("/projects/1").header("Accept-Language", "zh-CN"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("PostgreSQL 逻辑解码 CDC")
                .contains("value=\"pgoutput\"")
                .contains("id=\"pgStreaming\"")
                .doesNotContain("value=\"syslogical_output\"")
                .doesNotContain("人大金仓逻辑 CDC");
    }

    @Test
    void saveConfigRejectsPgOutputOnKingbaseAndAcceptsSyslogicalOutput() throws Exception {
        stubDetail(DatabaseType.KINGBASE);

        MvcResult rejected = mvc.perform(configPost("PG_LOGICAL_CDC")
                        .param("pgPlugin", "pgoutput"))
                .andExpect(status().is3xxRedirection())
                .andReturn();
        assertThat(rejected.getFlashMap().get("error"))
                .isEqualTo("error.project.cdc.pgPlugin.invalid");
        verify(projectService, never()).saveConfig(anyLong(), any(), any());

        mvc.perform(configPost("PG_LOGICAL_CDC")
                        .param("pgPlugin", "syslogical_output"))
                .andExpect(status().is3xxRedirection());
        ArgumentCaptor<SyncConfig> captor = ArgumentCaptor.forClass(SyncConfig.class);
        verify(projectService).saveConfig(eq(1L), captor.capture(),
                eq("PG_LOGICAL_CDC"), any());
        assertThat(captor.getValue().getPgPlugin()).isEqualTo("syslogical_output");
    }

    @Test
    void saveConfigRejectsSyslogicalOutputAndStreamingForWrongSources() throws Exception {
        stubDetail(DatabaseType.POSTGRESQL);
        MvcResult pgRejected = mvc.perform(configPost("PG_LOGICAL_CDC")
                        .param("pgPlugin", "syslogical_output"))
                .andExpect(status().is3xxRedirection())
                .andReturn();
        assertThat(pgRejected.getFlashMap().get("error"))
                .isEqualTo("error.project.cdc.pgPlugin.invalid");
        verify(projectService, never()).saveConfig(anyLong(), any(), any());

        stubDetail(DatabaseType.KINGBASE);
        MvcResult streamingRejected = mvc.perform(configPost("PG_LOGICAL_CDC")
                        .param("pgPlugin", "test_decoding")
                        .param("pgStreaming", "true"))
                .andExpect(status().is3xxRedirection())
                .andReturn();
        assertThat(streamingRejected.getFlashMap().get("error"))
                .isEqualTo("error.project.cdc.pgStreaming.requiresPgOutput");
    }

    @Test
    void saveConfigAcceptsStreamingWithInheritedAutoPluginOnNativePostgres() throws Exception {
        stubDetail(DatabaseType.POSTGRESQL);

        mvc.perform(configPost("PG_LOGICAL_CDC").param("pgStreaming", "true"))
                .andExpect(status().is3xxRedirection());

        ArgumentCaptor<SyncConfig> captor = ArgumentCaptor.forClass(SyncConfig.class);
        verify(projectService).saveConfig(eq(1L), captor.capture(),
                eq("PG_LOGICAL_CDC"), any());
        assertThat(captor.getValue().getPgPlugin()).isNull();
        assertThat(captor.getValue().getPgStreaming()).isTrue();
    }

    /** Stubs detail with a stored capture strategy (drives selectedStrategy first paint). */
    private Project stubStrategyDetail(DatabaseType sourceType, CaptureStrategy strategy) {
        Project project = stubDetail(sourceType);
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(strategy);
        if (strategy == CaptureStrategy.LOGMINER_CDC
                || strategy == CaptureStrategy.PG_LOGICAL_CDC
                || strategy == CaptureStrategy.SQLSERVER_CDC) {
            config.setCdcIdlePollMs(250L);
        }
        when(projectService.loadConfig(project)).thenReturn(config);
        return project;
    }

    /** The idle-poll card block, from its marker to the end of its number input. */
    private static String idlePollBlock(String page) {
        // 以输入框 id 为锚(上方 HTML 注释里也出现了 data-cdc-visibility 串,
        // 单独用属性串会落到注释上),再回退到所在卡片 <div>,截到 input 标签结束。
        int inputAt = page.indexOf("id=\"cdcIdlePollMs\"");
        assertThat(inputAt).as("idle-poll input").isPositive();
        // 属性的那次出现(注释里也有该串)是输入框前最近的一次;再回退到同一标签的 <div。
        int markerAt = page.lastIndexOf("data-cdc-visibility=\"polling-cdc\"", inputAt);
        int cardStart = page.lastIndexOf("<div", markerAt);
        int inputEnd = page.indexOf(">", inputAt);
        return page.substring(cardStart, inputEnd + 1);
    }

    @Test
    void detailShowsIdlePollOnlyForPollingLogCdcStrategies() throws Exception {
        // 轮询式三引擎:卡片可见、输入可用、项目覆盖值得回填
        stubStrategyDetail(DatabaseType.ORACLE, CaptureStrategy.LOGMINER_CDC);
        String oracle = mvc.perform(get("/projects/1")).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        String block = idlePollBlock(oracle);
        assertThat(block).doesNotContain("is-hidden");
        assertThat(block).contains("name=\"cdcIdlePollMs\"").contains("value=\"250\"");
        assertThat(block).doesNotContain("disabled");
        assertThat(oracle).doesNotContain("??option.cdcIdlePoll");

        // MySQL binlog（推送,不轮询）: 整个卡片不渲染, 不留隐藏字段或 MySQL 说明
        stubStrategyDetail(DatabaseType.MYSQL, CaptureStrategy.BINLOG_CDC);
        String mysql = mvc.perform(get("/projects/1")).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(mysql).doesNotContain("id=\"cdcIdlePollMs\"");
        assertThat(mysql).doesNotContain("option.cdcIdlePollHelp");

        // 普通增量轮询:同样隐藏
        stubDetail(DatabaseType.MYSQL);
        String polling = mvc.perform(get("/projects/1")).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(polling).doesNotContain("id=\"cdcIdlePollMs\"");
    }

    @Test
    void detailHidesCdcCardForPostgres() throws Exception {
        stubDetail(DatabaseType.POSTGRESQL);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(page).doesNotContain("value=\"BINLOG_CDC\"");
        assertThat(page).contains("value=\"POLLING\"", "value=\"FULL_COMPARE\"");

        stubDetail(DatabaseType.MYSQL);

        String mysqlPage = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(mysqlPage).contains("value=\"BINLOG_CDC\"");
    }

    /**
     * 八个只读 / 轮询源只做轮询源:项目详情页只能出现 POLLING 与 FULL_COMPARE 两张卡,
     * 任何一种 CDC 卡都不该渲染。
     */
    @Test
    void detailHidesEveryCdcStrategyForPollingOnlyEngines() throws Exception {
        for (DatabaseType type : List.of(DatabaseType.DORIS, DatabaseType.CLICKHOUSE,
                DatabaseType.HIVE, DatabaseType.IMPALA, DatabaseType.TDENGINE,
                DatabaseType.IOTDB,
                DatabaseType.ELASTICSEARCH, DatabaseType.MONGODB)) {
            stubDetail(type);

            String page = mvc.perform(get("/projects/1"))
                    .andExpect(status().isOk())
                    .andReturn().getResponse().getContentAsString();

            assertThat(page).as(type.name())
                    .contains("value=\"POLLING\"", "value=\"FULL_COMPARE\"")
                    .doesNotContain("value=\"BINLOG_CDC\"")
                    .doesNotContain("value=\"LOGMINER_CDC\"")
                    .doesNotContain("value=\"PG_LOGICAL_CDC\"")
                    .doesNotContain("value=\"SQLSERVER_CDC\"")
                    .doesNotContain("value=\"YSTREAM_CDC\"");
        }
    }

    /**
     * v1.9.0:PG 逻辑 CDC 的门禁已按方言家族放行,页面的策略卡片必须同步放行 ——
     * 卡片仍按字面 POSTGRESQL 渲染时,openGauss 用户在项目页根本选不到该策略,
     * 后端放行等于没放行。
     */
    @Test
    void detailShowsThePgCardForEveryPostgresFamilySource() throws Exception {
        stubDetail(DatabaseType.OPENGAUSS);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("value=\"PG_LOGICAL_CDC\"");
        assertThat(page).doesNotContain("value=\"BINLOG_CDC\"");
    }

    /**
     * v1.9.0: binlog 改为「MySQL 家族 + 连接时事件探测」后，MySQL 系兼容库也必须
     * 渲染 binlog 卡片，否则后端接受了策略而页面没有入口，只能停留在默认轮询。
     */
    @Test
    void detailShowsTheBinlogCardForAMySqlFamilySource() throws Exception {
        stubDetail(DatabaseType.MARIADB);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("value=\"BINLOG_CDC\"");
        assertThat(page).doesNotContain("value=\"PG_LOGICAL_CDC\"");
    }

    /**
     * 崖山与达梦都声明 ORACLE 家族,过得了 LogMiner 的家族门禁,但崖山实测没有
     * {@code DBMS_LOGMNR}(docs/dm-logminer-spike.md §7)。批量建任务页已按
     * {@link com.qqmu.jync.service.CaptureStrategyParser#supportedFor} 把崖山的
     * LogMiner 藏起来,详情页仍按家族渲染的话,崖山用户会看到一张点进去必然
     * 探测失败的卡片 —— 两页必须是同一条规则。
     */
    @Test
    void detailHidesTheLogMinerCardForYashanDbButKeepsItForDm() throws Exception {
        stubDetail(DatabaseType.YASHANDB);

        String yashan = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(yashan).doesNotContain("value=\"LOGMINER_CDC\"");
        // 轮询类选项照常渲染,只是没有日志 CDC 卡片。
        assertThat(yashan).contains("value=\"POLLING\"", "value=\"FULL_COMPARE\"");

        stubDetail(DatabaseType.DM);

        String dm = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(dm).contains("value=\"LOGMINER_CDC\"");
    }

    /**
     * v1.9.0:崖山有 YStream 而没有 DBMS_LOGMNR,所以它得到且只得到 YStream 卡;
     * 达梦反过来 —— 有 LogMiner 但没有 YStream 引擎。
     */
    @Test
    void detailShowsTheYStreamCardForYashanDbAndOnlyThat() throws Exception {
        stubDetail(DatabaseType.YASHANDB);

        String yashan = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(yashan).contains("value=\"YSTREAM_CDC\"");
        assertThat(yashan).doesNotContain("value=\"LOGMINER_CDC\"")
                .doesNotContain("value=\"BINLOG_CDC\"")
                .doesNotContain("value=\"PG_LOGICAL_CDC\"");

        stubDetail(DatabaseType.DM);

        String dm = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(dm).doesNotContain("value=\"YSTREAM_CDC\"");
    }

    /** 崖山的推荐卡是 YStream:它是这台机器上唯一存在的日志 CDC 引擎。 */
    @Test
    void newYashanProjectWithPassingProbePreselectsYStream() throws Exception {
        stubDetail(DatabaseType.YASHANDB);
        CdcProbeResult passing = CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.YSTREAM_SOURCE, true,
                        "YashanDB — V$YSTREAM_SERVER readable, 0 service(s)")));
        when(cdcOperationsService.probeProject(1L)).thenReturn(passing);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(cardOf(page, "YSTREAM_CDC")).contains("picked").contains("checked");
        assertThat(page).contains("badge-recommend");
    }

    /**
     * The card follows the same rule the backend and the rest of the stack use: a CUSTOM
     * connection that declares the PostgreSQL family gets the PG card, because that family
     * is what its dialect, type mapping and metadata reader already get.
     */
    @Test
    void detailShowsThePgCardForACustomConnectionThatDeclaresThePostgresFamily()
            throws Exception {
        stubDetail(DatabaseType.CUSTOM);
        when(databaseConfigService.findById(5L)).thenReturn(Optional.of(customSource(
                DatabaseType.DialectFamily.POSTGRES)));

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("value=\"PG_LOGICAL_CDC\"");
        assertThat(page).doesNotContain("value=\"BINLOG_CDC\"");
    }

    @Test
    void detailShowsTheBinlogCardForACustomConnectionThatDeclaresTheMysqlFamily()
            throws Exception {
        stubDetail(DatabaseType.CUSTOM);
        when(databaseConfigService.findById(5L)).thenReturn(Optional.of(customSource(
                DatabaseType.DialectFamily.MYSQL)));

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("value=\"BINLOG_CDC\"");
        assertThat(page).doesNotContain("value=\"PG_LOGICAL_CDC\"");
    }

    /** A CUSTOM connection that declares nothing stays generic: no CDC card at all. */
    @Test
    void detailShowsNoCdcCardForACustomConnectionWithoutADeclaredFamily() throws Exception {
        stubDetail(DatabaseType.CUSTOM);
        when(databaseConfigService.findById(5L)).thenReturn(Optional.of(customSource(null)));

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).doesNotContain("value=\"PG_LOGICAL_CDC\"")
                .doesNotContain("value=\"BINLOG_CDC\"")
                .doesNotContain("value=\"LOGMINER_CDC\"")
                .doesNotContain("value=\"SQLSERVER_CDC\"");
    }

    private static DatabaseConfig customSource(DatabaseType.DialectFamily family) {
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setType(DatabaseType.CUSTOM);
        source.setDialectFamily(family);
        return source;
    }

    /** v1.9.0:openGauss 新项目探测通过时,同样默认选中 PG 逻辑 CDC 卡片。 */
    @Test
    void newOpenGaussProjectWithPassingProbePreselectsPgCdc() throws Exception {
        stubDetail(DatabaseType.OPENGAUSS);
        CdcProbeResult passing = CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.PG_SOURCE, true,
                        "openGauss 5.0.0 (openGauss-compatible; capabilities are verified"
                                + " by the checks below, not by the product name)")));
        when(cdcOperationsService.probeProject(1L)).thenReturn(passing);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("data-original-strategy=\"POLLING\"");
        assertThat(cardOf(page, "PG_LOGICAL_CDC")).contains("picked").contains("checked");
        assertThat(page).contains("badge-recommend");
    }

    @Test
    void newMysqlProjectWithPassingProbePreselectsCdc() throws Exception {
        stubDetail(DatabaseType.MYSQL);
        CdcProbeResult passing = CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.VERSION, true, "MySQL 8.0.36"),
                CdcProbeResult.Check.of(CdcProbeResult.SERVER_ID, true, "server_id=7")));
        // 同一 stub 连续两段:先探测通过(默认选中 CDC),再探测抛异常(绝不阻断渲染)。
        when(cdcOperationsService.probeProject(1L))
                .thenReturn(passing)
                .thenThrow(new RuntimeException("probe blew up"));

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        // 推荐只改「界面上选哪张卡」，绝不等于已保存配置：data-original-strategy 必须是
        // 已保存的 POLLING。否则表单在首次打开时被误判为干净，点「开启自动同步」会不
        // 经确认按轮询启动，而界面还勾着 CDC；保存推荐 CDC 时也会跳过切换确认。
        assertThat(page).contains("data-original-strategy=\"POLLING\"");
        assertThat(cardOf(page, "BINLOG_CDC")).contains("picked").contains("checked");
        assertThat(cardOf(page, "POLLING")).doesNotContain("picked").doesNotContain("checked");
        assertThat(page).contains("badge-recommend");

        String degraded = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(degraded).contains("data-original-strategy=\"POLLING\"");
        assertThat(cardOf(degraded, "POLLING")).contains("picked").contains("checked");
        assertThat(cardOf(degraded, "BINLOG_CDC")).doesNotContain("picked").doesNotContain("checked");
        assertThat(degraded).doesNotContain("badge-recommend");
    }

    @Test
    void explicitlySavedPollingStaysPollingEvenWhenCdcProbePasses() throws Exception {
        // 回归:用户显式保存 POLLING(raw 字段已写值)后,即便 binlog 探测通过、
        // 且尚未跑过同步,也不得再把 CDC 推荐回选——否则轮询项目永远停不住轮询。
        stubStrategyDetail(DatabaseType.MYSQL, CaptureStrategy.POLLING);
        CdcProbeResult passing = CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.VERSION, true, "MySQL 8.0.36")));
        when(cdcOperationsService.probeProject(1L)).thenReturn(passing);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("data-original-strategy=\"POLLING\"");
        assertThat(cardOf(page, "POLLING")).contains("picked").contains("checked");
        assertThat(cardOf(page, "BINLOG_CDC")).doesNotContain("picked").doesNotContain("checked");
        assertThat(page).doesNotContain("badge-recommend");
        // 显式 POLLING 项目绝不该去碰 binlog 探测(性能 + 语义双重理由)。
        verify(cdcOperationsService, never()).probeProject(anyLong());
    }

    @Test
    void stoppedKingbaseCardShowsStreamingForSyslogicalOutput() throws Exception {
        stubPgLogicalDetail(DatabaseType.KINGBASE, "syslogical_output");

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("Streaming (START_REPLICATION)")
                .doesNotContain("Pull (peek_changes)");
    }

    @Test
    void stoppedKingbaseCardShowsAutoWhenPluginInherited() throws Exception {
        stubPgLogicalDetail(DatabaseType.KINGBASE, null);

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment)
                .contains("Auto (prefers syslogical_output streaming, otherwise pull)")
                .doesNotContain("Auto (prefers pgoutput streaming, otherwise pull)")
                .doesNotContain("Pull (peek_changes)");
    }

    @Test
    void stoppedPostgresCardNamesPgoutputAsTheAutoPreference() throws Exception {
        stubPgLogicalDetail(DatabaseType.POSTGRESQL, null);

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment)
                .contains("Auto (prefers pgoutput streaming, otherwise pull)")
                .doesNotContain("Auto (prefers syslogical_output streaming, otherwise pull)")
                .doesNotContain("Pull (peek_changes)");
    }

    @Test
    void stoppedKingbaseCardShowsPullForExplicitTestDecoding() throws Exception {
        stubPgLogicalDetail(DatabaseType.KINGBASE, "test_decoding");

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("Pull (peek_changes)")
                .doesNotContain("Streaming (START_REPLICATION)");
    }

    @Test
    void stoppedKingbaseCardShowsPlannedSlotWhenNoBaselinePositionExists() throws Exception {
        stubPgLogicalDetail(DatabaseType.KINGBASE, "syslogical_output");

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment)
                .contains("Planned slot name; created when the next baseline starts.");
    }

    @Test
    void stoppedKingbaseCardPrefersTheRecordedSlotNameOverTheConfiguredPrefix() throws Exception {
        stubPgLogicalDetail(DatabaseType.KINGBASE, "syslogical_output");
        CdcPosition position = new CdcPosition();
        position.setPgSlotName("jync_recorded_1");
        when(cdcPositionStore.find(1L)).thenReturn(Optional.of(position));

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("jync_recorded_1")
                .doesNotContain("jync_1")
                .doesNotContain("Planned slot name");
    }

    // —— CDC 面板轻量片段端点(5 秒刷新的新目标)+ 停用项目重建基线提示 ——

    @Test
    void cdcCardFragmentRendersTheCardWithoutTouchingTheSourceDatabase() throws Exception {
        stubCdcDetail(true);

        String fragment = mvc.perform(get("/projects/1/cdc-card"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // 片段就是卡片本身:带 id(bindCdcRefresh 靠它取卡)和自己的刷新 URL;
        // 不含整页布局,也不含整页模型才有的策略卡片。
        assertThat(fragment).contains("id=\"cdc-card\"");
        assertThat(fragment).contains("data-refresh-url=\"/projects/1/cdc-card\"");
        assertThat(fragment).doesNotContain("<html");
        assertThat(fragment).doesNotContain("value=\"BINLOG_CDC\"");
        // 端点存在的意义就是放过源库:对象列举与就绪探测绝不重跑。
        verify(projectService, never()).listSourceObjects(anyLong());
        verify(cdcOperationsService, never()).probeProject(anyLong());
    }

    /**
     * 用户看着「落后 566 秒」只会觉得这套同步很慢,哪怕源库根本空闲。卡片改为显示
     * 「上次事件」的时刻:处理过事件就是那一刻的墙钟时间。多列自适应容器让宽屏一行
     * 排几列、不再拖出一整行的空白。
     */
    @Test
    void cdcCardShowsTheLastEventTimeInsteadOfALagCounter() throws Exception {
        stubCdcDetail(true);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.touchEvent(System.currentTimeMillis());
        when(cdcConsumerManager.statsFor(1L)).thenReturn(stats);

        String fragment = mvc.perform(get("/projects/1/cdc-card"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        String expected = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
                .withZone(ZoneId.systemDefault())
                .format(stats.getLastEventAt());
        assertThat(fragment).contains("class=\"cdc-kpi-grid\"");
        assertThat(fragment).contains("id=\"cdc-last-event\"");
        assertThat(fragment).contains(expected);
    }

    /**
     * 批量耗时在卡片上按量级换单位:短批量是 {@code 120ms},长批量会是 {@code 33.143s}。
     * 标签来自 snapshot() 的 Map,不是 CdcRuntimeStats 对象——键漏一个就会渲染成 null,
     * 所以这里走真实片段渲染而不是只断言 getter。
     */
    @Test
    void cdcCardRendersAdaptiveBatchLatencyLabels() throws Exception {
        stubCdcDetail(true);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.recordApplyBatch(120_000_000L, 10);
        when(cdcConsumerManager.statsFor(1L)).thenReturn(stats);

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("Target batch");
        assertThat(fragment).contains(">Last<").contains(">Average<").contains(">Peak<");
        assertThat(fragment).contains(">120ms<");
        assertThat(fragment).doesNotContain("null");
    }

    @Test
    void cdcCardSplitsParallelApplyIntoReadableSubMetrics() throws Exception {
        stubCdcDetail(true);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.recordParallelApplyWorkers(2);
        stats.recordParallelApplyBatch();
        stats.recordParallelApplyFallback("deadlock on orders");
        when(cdcConsumerManager.statsFor(1L)).thenReturn(stats);

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("Target parallel apply")
                .contains(">Workers<")
                .contains(">Parallel batches<")
                .contains(">Sequential fallbacks<")
                .contains("fallback to sequential")
                .contains("Last fallback reason: deadlock on orders")
                .doesNotContain("null");
    }

    @Test
    void cdcCardRendersTheSourceArchiveFloorAndItsWarning() throws Exception {
        stubCdcDetail(true);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.recordArchiveFloor(1_000_100L, 1_000_000L, null, 5_000_000L);
        when(cdcConsumerManager.statsFor(1L)).thenReturn(stats);

        String fragment = mvc.perform(get("/projects/1/cdc-card").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("Source archive floor")
                .contains("SCN 1000100")
                .contains("Archive floor passed")
                .contains("RMAN may purge logs CDC still needs");
    }

    @Test
    void cdcCardFragmentIsEmptyForNonCdcProject() throws Exception {
        stubDetail(DatabaseType.MYSQL);   // 默认 POLLING

        String fragment = mvc.perform(get("/projects/1/cdc-card"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        // th:if 为假 → 空片段(与整页上卡片缺席镜像一致);前端取不到 #cdc-card
        // 会重载整页,由详情路由展示真实状态。
        assertThat(fragment).doesNotContain("cdc-card");
        verify(projectService, never()).listSourceObjects(anyLong());
    }

    @Test
    void rebaselineHintShowsOnlyForDisabledCdcProject() throws Exception {
        stubCdcDetail(false);
        String disabledPage = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(disabledPage).contains("id=\"cdc-rebaseline-disabled-hint\"");

        stubCdcDetail(true);
        String enabledPage = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(enabledPage).doesNotContain("id=\"cdc-rebaseline-disabled-hint\"");
    }

    private Project stubProgressStrategyDetail(CaptureStrategy strategy) {
        Project project = stubDetail(DatabaseType.MYSQL);
        project.setTargetDbId(6L);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(6L);
        target.setType(DatabaseType.MYSQL);
        when(databaseConfigService.findById(6L)).thenReturn(Optional.of(target));
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(strategy);
        when(projectService.loadConfig(project)).thenReturn(config);
        return project;
    }

    @Test
    void parallelThresholdControlIsOnlyRenderedForPollingIncrementalProjects() throws Exception {
        stubProgressStrategyDetail(CaptureStrategy.BINLOG_CDC);
        String cdcPage = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(cdcPage).doesNotContain("Effective: 0 row(s) (MYSQL)")
                .doesNotContain("/progress/parallel-threshold")
                .doesNotContain("data-open-modal=\"parallel-threshold-modal\"");

        stubProgressStrategyDetail(CaptureStrategy.FULL_COMPARE);
        String fullComparePage = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(fullComparePage).doesNotContain("Effective: 0 row(s) (MYSQL)")
                .doesNotContain("/progress/parallel-threshold")
                .doesNotContain("data-open-modal=\"parallel-threshold-modal\"");

        stubProgressStrategyDetail(CaptureStrategy.POLLING);
        String pollingPage = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(pollingPage).contains("Effective: 0 row(s) (MYSQL)")
                .contains("/progress/parallel-threshold")
                .contains("data-open-modal=\"parallel-threshold-modal\"")
                .contains("id=\"parallel-threshold-modal\"");
    }

    /**
     * 确认框必须按状态和「首次加载前清空目标表」开关分别给出准确文案：
     * 启用前不能宣称会立刻全量，也不能把未清空时的加载简化成只有主键 upsert。
     */
    @Test
    void rebaselineConfirmMatchesTaskStateAndTruncateOption() throws Exception {
        stubCdcDetail(false);
        String disabledPage = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(disabledPage).contains(
                "data-confirm=\"Rebuilding the baseline clears the current progress and error"
                        + " state and does not start sync. Once started, the full load will not"
                        + " clear target tables first (keyed tables write or merge by primary"
                        + " key; keyless tables with existing target rows are refused)."
                        + " Continue?\"");

        stubCdcDetail(false, true);
        String disabledTruncatePage = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(disabledTruncatePage).contains(
                "data-confirm=\"Rebuilding the baseline clears the current progress and error"
                        + " state and does not start sync. Once started, each target table will"
                        + " be emptied before the full load. Continue?\"");

        stubCdcDetail(true);
        String enabledPage = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(enabledPage).contains(
                "data-confirm=\"Rebuilding the baseline stops the consumer, clears the"
                        + " position and table progress, and reloads the target in full. Target"
                        + " tables are not cleared first: keyed tables write or merge by primary"
                        + " key, rows deleted at the source during the gap remain, and keyless"
                        + " tables with existing target rows are refused. Continue?\"");

        stubCdcDetail(true, true);
        String enabledTruncatePage = mvc.perform(get("/projects/1").locale(Locale.ENGLISH))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(enabledTruncatePage).contains(
                "data-confirm=\"Rebuilding the baseline stops the consumer, clears the"
                        + " position and table progress, empties each target table, and reloads"
                        + " it in full. Target data may briefly lag. Continue?\"");
    }

    /** The markup strictly inside the baseline group body (up to its own closing div). */
    private static String baselineBodyBlock(String page) {
        int at = page.indexOf("id=\"baseline-options-body\"");
        assertThat(at).as("baseline-options-body").isPositive();
        int open = page.indexOf('>', at);
        return page.substring(open + 1, page.indexOf("</div>", open));
    }

    /** The one tag carrying data-role="<role>", isolated from surrounding markup. */
    private static String tagWithRole(String page, String role) {
        String marker = "data-role=\"" + role + "\"";
        int at = page.indexOf(marker);
        assertThat(at).as("tag with " + marker).isPositive();
        int start = page.lastIndexOf('<', at);
        int end = page.indexOf('>', at);
        return page.substring(start, end + 1);
    }

    /**
     * 这四项只在 CDC 的基线全量加载里生效,流式回放不看它们。CDC 模式下它们收进一个
     * 默认收起的「基线全量加载」分组 —— 标题就是作用域,不再靠一段容易被忽略的说明;
     * 收起只影响界面,输入框照常提交,切回轮询恢复常显。
     */
    @Test
    void detailCollapsesBaselineOptionsUnderLogCdc() throws Exception {
        stubStrategyDetail(DatabaseType.ORACLE, CaptureStrategy.LOGMINER_CDC);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        String toggle = tagWithRole(page, "baseline-options-toggle");
        assertThat(toggle).doesNotContain("is-hidden");
        assertThat(toggle).contains("aria-expanded=\"false\"")
                .contains("type=\"button\"");
        assertThat(tagWithRole(page, "baseline-options-body")).contains("is-hidden");
        // 折叠不是禁用:四个值仍是表单的一部分,保存时原样带回。
        assertThat(page).contains("name=\"allowDrop\"", "name=\"syncDeletes\"",
                "name=\"disableTargetConstraints\"", "name=\"truncateBeforeInitialLoad\"");
        // 视图/存储过程在基线会按开关执行,且不在执行期强制开启之列:它们必须留在可编辑的
        // 分组里,不能跟结构/数据/索引一样被藏掉,否则 CDC 用户无法在本模式下关掉它们。
        assertThat(baselineBodyBlock(page))
                .contains("name=\"syncViews\"", "name=\"syncProcedures\"")
                .doesNotContain("name=\"syncStructure\"", "name=\"syncData\"", "name=\"syncIndexes\"");
        assertThat(page).doesNotContain("??project.syncOptions.baselineGroup");
    }

    @Test
    void detailShowsBaselineOptionsExpandedForPolling() throws Exception {
        stubDetail(DatabaseType.MYSQL);

        String page = mvc.perform(get("/projects/1"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(tagWithRole(page, "baseline-options-toggle")).contains("is-hidden");
        assertThat(tagWithRole(page, "baseline-options-body")).doesNotContain("is-hidden");
    }
}
