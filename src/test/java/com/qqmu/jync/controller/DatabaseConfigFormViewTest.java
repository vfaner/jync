package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;

import com.qqmu.jync.model.ConnectionRole;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.EnglishRenderingSupport;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.SyncUserDetails;

/**
 * Server-side first-paint state of the driver-jar card on the connection form.
 *
 * <p>The card is rendered for every type and its initial state must already be right in the
 * served HTML; waiting for the type-defaults AJAX call would flash it on every edit page.
 * The rule is classpath-driven through {@code DriverPresence}: CUSTOM and presets whose
 * driver is not bundled (GBase, Oscar, GaussDB, ...) get an open, required card; a bundled
 * preset (MySQL, DM, GoldenDB, ...) gets a locked card behind the vendor-driver switch,
 * unlocked again when the stored connection carries an override.
 */
@WebMvcTest(DatabaseConfigController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class DatabaseConfigFormViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private DatabaseConfigService service;

    /** Matches the jar-card element while it carries the hidden attribute. */
    private static final Pattern JAR_CARD_HIDDEN =
            Pattern.compile("id=\"jar-card\"[^>]*hidden", Pattern.DOTALL);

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

    private String html(org.springframework.test.web.servlet.ResultActions action) throws Exception {
        return action.andReturn().getResponse().getContentAsString();
    }

    @Test
    void newFormHidesTheDriverCardForAStandardType() throws Exception {
        // 驱动设置只为商业信创预设(及 CUSTOM)准备。MySQL 这类标准产品用内置驱动,
        // 卡片留在 DOM 里(切换类型时要能复用)但隐藏,控件同时禁用。
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(JAR_CARD_HIDDEN.matcher(page).find())
                .as("MySQL is a standard product; no driver card")
                .isTrue();
        assertThat(extractInput(page, "customUrl")).contains("disabled");
        assertThat(extractInput(page, "customJarPath")).contains("disabled");
        assertThat(extractInput(page, "customDriver")).contains("disabled");
    }

    @Test
    void editingAGoldenDbPresetWithVendorOverridesOpensTheDriverCard() throws Exception {
        // 厂商要求专属驱动时(GoldenDB 的 com.goldendb.jdbc.Driver + jdbc:goldendb://),
        // 已保存的覆盖值必须原样回显且控件可提交,而不是被内置驱动预设锁死。
        DatabaseConfig golden = new DatabaseConfig();
        golden.setId(21L);
        golden.setName("goldendb-prod");
        golden.setType(DatabaseType.GOLDENDB);
        golden.setCustomUrl("jdbc:goldendb://host:8880/appdb");
        golden.setCustomDriver("com.goldendb.jdbc.Driver");
        golden.setCustomJarPath("/opt/drivers/goldendb-jdbc.jar");
        when(service.findById(21L)).thenReturn(Optional.of(golden));

        String page = html(mvc.perform(get("/databases/21/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(JAR_CARD_HIDDEN.matcher(page).find()).isFalse();
        assertThat(extractInput(page, "vendor-driver-toggle")).contains("checked");
        assertThat(driverCardBodyTag(page)).doesNotContain("hidden");
        assertThat(extractInput(page, "customUrl")).doesNotContain("disabled");
        assertThat(extractInput(page, "customJarPath")).doesNotContain("disabled");
        assertThat(extractInput(page, "customDriver")).doesNotContain("disabled");
        assertThat(page).contains("jdbc:goldendb://host:8880/appdb");
        assertThat(page).contains("com.goldendb.jdbc.Driver");
    }

    @Test
    void theJdbcUrlOverrideLivesInTheDriverCardNotTheCustomSection() throws Exception {
        // URL 覆盖对所有类型都有意义,所以从 CUSTOM 区块搬进驱动卡片;同一表单只能
        // 有一个 customUrl 控件,否则提交顺序决定哪个值生效。
        DatabaseConfig custom = new DatabaseConfig();
        custom.setId(22L);
        custom.setName("custom-src");
        custom.setType(DatabaseType.CUSTOM);
        custom.setCustomUrl("jdbc:other://host:5236/db");
        custom.setCustomDriver("com.example.jdbc.Driver");
        when(service.findById(22L)).thenReturn(Optional.of(custom));

        String page = html(mvc.perform(get("/databases/22/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        int jarAt = page.indexOf("id=\"jar-card\"");
        int customAt = page.indexOf("id=\"custom-section\"");
        assertThat(jarAt).isPositive();
        assertThat(customAt).isGreaterThan(jarAt);
        assertThat(page.indexOf("id=\"customUrl\"")).isBetween(jarAt, customAt);
        assertThat(page.split("id=\"customUrl\"", -1)).hasSize(2);
    }

    @Test
    void theEnglishFormNamesEveryDatabaseTypeInEnglish() throws Exception {
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN))
                        .header("Accept-Language", "en-US"))
                .andExpect(status().isOk()));

        // Type names used to be hardcoded bilingual literals ("达梦 DM", "自定义 Custom"), which
        // read as Chinese to an English user and which the ??-guard cannot see.
        assertThat(page).contains("Custom").contains("MySQL").contains("DAMENG");
        assertThat(EnglishRenderingSupport.findChinese(page))
                .as("the English form must not contain any Chinese text")
                .isNull();
    }

    @Test
    void theChineseFormKeepsTheDomesticProductNames() throws Exception {
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN))
                        .header("Accept-Language", "zh-CN"))
                .andExpect(status().isOk()));

        assertThat(page).contains("达梦 DM").contains("自定义");
    }

    @Test
    void newFormOffersSourceAndTargetRoleAndDefaultsToSource() throws Exception {
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(page).contains("name=\"role\"");
        assertThat(page).contains("value=\"SOURCE\"");
        assertThat(page).contains("value=\"TARGET\"");
        assertThat(page).containsPattern("value=\"SOURCE\"[^>]*checked");
        assertThat(page).doesNotContain("??db.role");
    }

    @Test
    void newFormPreselectsRoleFromQueryParameter() throws Exception {
        String page = html(mvc.perform(get("/databases/new").param("role", "TARGET")
                        .with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(page).containsPattern("value=\"TARGET\"[^>]*checked");
        assertThat(page).doesNotContainPattern(
                Pattern.compile("value=\"SOURCE\"[^>]*checked"));
    }

    @Test
    void theConnectionFormShowsThePoolOverrideWithTheGlobalDefaultAsPlaceholder() throws Exception {
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page).contains("id=\"poolSize\"");
        // 留空 = 跟随全局 sync.max-pool-size；占位符把那个数摆出来，用户才知道基准。
        assertThat(page).contains("placeholder=\"5\"");
    }

    @Test
    void newFormMarksThePrefilledPortAsAutofilled() throws Exception {
        // Without the flag app.js treats the server-prefilled 3306 as a user value and never
        // replaces it when the type changes.
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(page).containsPattern(
                "id=\"port\"[^>]*value=\"3306\"[^>]*data-autofilled=\"true\"|"
                + "id=\"port\"[^>]*data-autofilled=\"true\"[^>]*value=\"3306\"");
    }

    @Test
    void editFormDoesNotMarkTheStoredPortAsAutofilled() throws Exception {
        DatabaseConfig dm = new DatabaseConfig();
        dm.setId(9L);
        dm.setName("dm-prod");
        dm.setType(DatabaseType.DM);
        dm.setPort(5236);
        when(service.findById(9L)).thenReturn(Optional.of(dm));

        String page = html(mvc.perform(get("/databases/9/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(page).contains("id=\"port\"");
        assertThat(page).doesNotContain("data-autofilled");
    }

    @Test
    void sqlServerEditFormShowsTheBlankPortHelp() throws Exception {
        DatabaseConfig sqlServer = new DatabaseConfig();
        sqlServer.setId(9L);
        sqlServer.setName("mssql-prod");
        sqlServer.setType(DatabaseType.SQLSERVER);
        sqlServer.setPort(null);
        when(service.findById(9L)).thenReturn(Optional.of(sqlServer));

        String page = html(mvc.perform(get("/databases/9/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(portHelpTag(page)).doesNotContain("hidden");
    }

    @Test
    void everyWriterGetsTheDriverDiscoveryButton() throws Exception {
        // The lookup reads the class names out of the jar the caller names, which is a path
        // that same caller may already put on its own connection. It therefore follows the
        // connection form's own permission level and is offered to an operator as well.
        String adminPage = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(adminPage).contains("data-role=\"find-drivers\"");

        String opsPage = html(mvc.perform(get("/databases/new").with(as(UserRole.OPS)))
                .andExpect(status().isOk()));
        assertThat(opsPage).contains("data-role=\"find-drivers\"");
    }

    @Test
    void otherTypesHideTheSqlServerPortHelp() throws Exception {
        DatabaseConfig dm = new DatabaseConfig();
        dm.setId(9L);
        dm.setName("dm-prod");
        dm.setType(DatabaseType.DM);
        dm.setPort(5236);
        when(service.findById(9L)).thenReturn(Optional.of(dm));

        String page = html(mvc.perform(get("/databases/9/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(portHelpTag(page)).contains("hidden");
    }

    /** Extracts the #sqlserver-port-help element's opening div tag. */
    private static String portHelpTag(String page) {
        int at = page.indexOf("id=\"sqlserver-port-help\"");
        assertThat(at).as("sqlserver port help is rendered").isPositive();
        int start = page.lastIndexOf("<div", at);
        int end = page.indexOf(">", at);
        return page.substring(start, end + 1);
    }

    /** Extracts the #miner-section element's opening div tag. */
    private static String minerSectionTag(String page) {
        int at = page.indexOf("id=\"miner-section\"");
        assertThat(at).as("miner section is rendered").isPositive();
        int start = page.lastIndexOf("<div", at);
        int end = page.indexOf(">", at);
        return page.substring(start, end + 1);
    }

    @Test
    void oracleSourceEditShowsTheMinerSection() throws Exception {
        DatabaseConfig oracle = new DatabaseConfig();
        oracle.setId(10L);
        oracle.setName("ora-src");
        oracle.setType(DatabaseType.ORACLE);
        oracle.setRole(ConnectionRole.SOURCE);
        when(service.findById(10L)).thenReturn(Optional.of(oracle));

        String page = html(mvc.perform(get("/databases/10/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(minerSectionTag(page)).doesNotContain("hidden");
        // 输入框不带 disabled 才会随表单提交
        assertThat(extractInput(page, "minerUsername")).doesNotContain("disabled");
    }

    @Test
    void oracleTargetEditHidesTheMinerSection() throws Exception {
        // 挖掘账号只服务于源端 LogMiner;Oracle 目标库显示这两个输入框是纯误导。
        DatabaseConfig oracle = new DatabaseConfig();
        oracle.setId(11L);
        oracle.setName("ora-tgt");
        oracle.setType(DatabaseType.ORACLE);
        oracle.setRole(ConnectionRole.TARGET);
        when(service.findById(11L)).thenReturn(Optional.of(oracle));

        String page = html(mvc.perform(get("/databases/11/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(minerSectionTag(page)).contains("hidden");
        // 隐藏必须连控件一起禁用,否则残留的挖掘账号会随目标库表单提交
        assertThat(extractInput(page, "minerUsername")).contains("disabled");
        assertThat(extractInput(page, "rawMinerPassword")).contains("disabled");
    }

    /** The opening tag of any element carrying the given id. */
    private static String elementTag(String page, String id) {
        int at = page.indexOf("id=\"" + id + "\"");
        assertThat(at).as("element %s rendered", id).isPositive();
        int start = page.lastIndexOf('<', at);
        return page.substring(start, page.indexOf('>', at) + 1);
    }

    @Test
    void editingANativeMongoConnectionShowsOnlyTheUriField() throws Exception {
        // 原生 MongoDB 不需要 JDBC 驱动:卡片只留 URI 一个输入框,jar/驱动类隐藏并禁用,
        // 厂商驱动开关也不该出现——打开它只会让用户去填一个永远不用的 jar。
        DatabaseConfig mongo = new DatabaseConfig();
        mongo.setId(24L);
        mongo.setName("mongo-src");
        mongo.setType(DatabaseType.MONGODB_NATIVE);
        mongo.setRole(ConnectionRole.SOURCE);
        mongo.setCustomUrl("mongodb://127.0.0.1:27017/shop");
        when(service.findById(24L)).thenReturn(Optional.of(mongo));

        String page = html(mvc.perform(get("/databases/24/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(JAR_CARD_HIDDEN.matcher(page).find()).isFalse();
        assertThat(extractInput(page, "customUrl"))
                .doesNotContain("disabled")
                .contains("mongodb://127.0.0.1:27017/shop");
        int labelAt = page.indexOf("for=\"customUrl\"");
        assertThat(page.substring(labelAt, page.indexOf("</label>", labelAt)))
                .contains("MongoDB URI");
        assertThat(elementTag(page, "jar-path-field")).contains("hidden");
        assertThat(elementTag(page, "driver-class-field")).contains("hidden");
        assertThat(extractInput(page, "customJarPath")).contains("disabled");
        assertThat(extractInput(page, "customDriver")).contains("disabled");
        assertThat(elementTag(page, "vendor-driver-switch")).contains("hidden");
    }

    private static String extractInput(String page, String inputId) {
        int at = page.indexOf("id=\"" + inputId + "\"");
        assertThat(at).as("input %s rendered", inputId).isPositive();
        int start = page.lastIndexOf("<input", at);
        int end = page.indexOf(">", at);
        return page.substring(start, end + 1);
    }

    /** Extracts the #driver-card-body opening tag. */
    private static String driverCardBodyTag(String page) {
        int at = page.indexOf("id=\"driver-card-body\"");
        assertThat(at).as("driver card body rendered").isPositive();
        int start = page.lastIndexOf("<div", at);
        int end = page.indexOf(">", at);
        return page.substring(start, end + 1);
    }

    /** Extracts the #dialectFamily &lt;select&gt; opening tag. */
    private static String extractSelect(String page, String selectId) {
        int at = page.indexOf("id=\"" + selectId + "\"");
        assertThat(at).as("select %s rendered", selectId).isPositive();
        int start = page.lastIndexOf("<select", at);
        int end = page.indexOf(">", at);
        return page.substring(start, end + 1);
    }

    /** Extracts the #dialectFamily &lt;select&gt; element together with its options. */
    private static String selectBlock(String page, String selectId) {
        int at = page.indexOf("id=\"" + selectId + "\"");
        assertThat(at).as("select %s rendered", selectId).isPositive();
        int start = page.lastIndexOf("<select", at);
        int end = page.indexOf("</select>", at);
        return page.substring(start, end + "</select>".length());
    }

    @Test
    void customConnectionOffersTheDialectFamilyAndKeepsTheStoredOne() throws Exception {
        // A custom JDBC URL says nothing about the grammar the product speaks, so the user
        // declares the family; generic ANSI SQL is wrong for most real products.
        DatabaseConfig custom = new DatabaseConfig();
        custom.setId(13L);
        custom.setName("kingbase-prod");
        custom.setType(DatabaseType.CUSTOM);
        custom.setDialectFamily(DatabaseType.DialectFamily.POSTGRES);
        custom.setCustomUrl("jdbc:kingbase8://host:54321/db");
        custom.setCustomDriver("com.kingbase8.Driver");
        when(service.findById(13L)).thenReturn(Optional.of(custom));

        String page = html(mvc.perform(get("/databases/13/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(extractSelect(page, "dialectFamily")).doesNotContain("disabled");
        // Scoped to the family select: the page also carries a type select, whose HANA option
        // would make a page-wide assertion pass without the family entry existing.
        assertThat(selectBlock(page, "dialectFamily")).contains("value=\"HANA\"");
        assertThat(page).contains("value=\"ORACLE\"", "value=\"POSTGRES\"",
                "value=\"SQLSERVER\"", "value=\"GENERIC\"");
        // th:field marks the stored enum value as selected
        assertThat(page).containsPattern(
                "<option[^>]*value=\"POSTGRES\"[^>]*selected|"
                + "value=\"POSTGRES\"[^>]*selected[^>]*>");
        assertThat(page).doesNotContain("??db.dialectFamily", "??db.family");
    }

    @Test
    void aPresetConnectionDisablesTheDialectFamilySelect() throws Exception {
        // The family only means something for CUSTOM; a disabled control also keeps a stale
        // value from riding along when the user switches a connection back to a preset.
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(extractSelect(page, "dialectFamily")).contains("disabled");
    }

    @Test
    void jsMessageBundleCarriesAllCdcCheckKeys() throws Exception {
        // 连接测试结果由 app.js 用 window.JyncMessages 翻译;Oracle/PG/SQLServer 的
        // check key 没进这本字典,页面就显示 cdc.check.ORACLE_SOURCE 这种 raw key。
        assertThat(messagesTemplate()).contains(
                "'cdc.probe.title.oracle'", "'cdc.probe.title.postgres'",
                "'cdc.probe.title.sqlserver'", "'cdc.probe.title.target'",
                "'cdc.check.ORACLE_SOURCE'", "'cdc.check.CDB_MINING_MODE'",
                "'cdc.check.ARCHIVELOG'", "'cdc.check.MINING_PRIVILEGES'",
                "'cdc.check.TARGET_DDL_PRIVILEGES'",
                "'cdc.check.PG_SOURCE'", "'cdc.check.PG_WAL_LEVEL'",
                "'cdc.check.MSSQL_SOURCE'", "'cdc.check.MSSQL_CDC_DB_ENABLED'");
        // 值由 /js/messages.js 在请求时从资源包解析；缺 key 的防护在
        // JsMessageMapCoverageTest（两份 bundle 与字典模板逐键比对）。
    }

    @Test
    void editingAGbaseConnectionShowsTheJarCard() throws Exception {
        DatabaseConfig gbase = new DatabaseConfig();
        gbase.setId(7L);
        gbase.setName("gbase-prod");
        gbase.setType(DatabaseType.GBASE);
        when(service.findById(7L)).thenReturn(Optional.of(gbase));

        String page = html(mvc.perform(get("/databases/7/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(JAR_CARD_HIDDEN.matcher(page).find())
                .as("GBase has no bundled driver, jar card must be visible on first paint")
                .isFalse();
        assertThat(page).contains("id=\"jar-card\"");
        // The path must actually submit for an external-driver type.
        assertThat(page).doesNotContainPattern(
                java.util.regex.Pattern.compile("id=\"customJarPath\"[^>]*disabled"));
    }

    @Test
    void editingATdengineConnectionNamesTheDistJar() throws Exception {
        // 占位符原来写死成 gbase-jdbc.jar:换到 TDengine 后这条提示仍然指着 GBase 的
        // 包名,而 TDengine 必须用 -dist 包(含 Netty),拿错包只会得到 NoClassDefFoundError。
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(25L);
        tdengine.setName("td-prod");
        tdengine.setType(DatabaseType.TDENGINE);
        when(service.findById(25L)).thenReturn(Optional.of(tdengine));

        String page = html(mvc.perform(get("/databases/25/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(extractInput(page, "customJarPath"))
                .contains("/opt/drivers/taos-jdbcdriver-3.10.0-dist.jar");
        assertThat(elementTag(page, "jar-hint-row")).doesNotContain("hidden");
        assertThat(page).contains("id=\"jar-hint\"");
        assertThat(page).doesNotContain("??db.jarHint");
    }

    @Test
    void aBundledPresetHidesTheJarRecommendation() throws Exception {
        DatabaseConfig dm = new DatabaseConfig();
        dm.setId(26L);
        dm.setName("dm-prod");
        dm.setType(DatabaseType.DM);
        when(service.findById(26L)).thenReturn(Optional.of(dm));

        String page = html(mvc.perform(get("/databases/26/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(elementTag(page, "jar-hint-row")).contains("hidden");
        // 没有预设 jar 时占位符保持中性,不再摆一个看似某产品的包名
        assertThat(extractInput(page, "customJarPath"))
                .contains("/opt/drivers/driver.jar")
                .doesNotContain("gbase-jdbc.jar");
    }

    @Test
    void theDriverClassPlaceholderShowsThePresetClass() throws Exception {
        // com.example.jdbc.Driver 是一个不存在的类:预设连接里看到它只会诱导用户
        // 去填一个错误的类名。留空本来就用预设类,占位符理应直接显示那个类。
        DatabaseConfig impala = new DatabaseConfig();
        impala.setId(27L);
        impala.setName("impala-prod");
        impala.setType(DatabaseType.IMPALA);
        when(service.findById(27L)).thenReturn(Optional.of(impala));

        String page = html(mvc.perform(get("/databases/27/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(extractInput(page, "customDriver"))
                .contains("placeholder=\"com.cloudera.impala.jdbc.Driver\"")
                .doesNotContain("com.example.jdbc.Driver");
    }

    @Test
    void customConnectionsKeepTheExampleDriverClassPlaceholder() throws Exception {
        // CUSTOM 没有预设驱动类,示例值才是正确的提示。
        DatabaseConfig custom = new DatabaseConfig();
        custom.setId(28L);
        custom.setName("custom-prod");
        custom.setType(DatabaseType.CUSTOM);
        when(service.findById(28L)).thenReturn(Optional.of(custom));

        String page = html(mvc.perform(get("/databases/28/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(extractInput(page, "customDriver"))
                .contains("placeholder=\"com.example.jdbc.Driver\"");
    }

    @Test
    void editingAnExternalDriverPresetAllowsADriverClassOverride() throws Exception {
        // 厂商 jar 里的驱动类名常与预设不同（GaussDB 的 gsjdbc200.jar 就是
        // com.huawei.gauss200.jdbc.Driver），外部驱动类型的表单必须能改驱动类。
        DatabaseConfig gauss = new DatabaseConfig();
        gauss.setId(12L);
        gauss.setName("gauss-prod");
        gauss.setType(DatabaseType.GAUSSDB);
        when(service.findById(12L)).thenReturn(Optional.of(gauss));

        String page = html(mvc.perform(get("/databases/12/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(JAR_CARD_HIDDEN.matcher(page).find()).isFalse();
        assertThat(extractInput(page, "customDriver")).doesNotContain("disabled");

        // 驱动类属于 jar 卡片。若同时留在 CUSTOM 卡片里会出现两个同名控件，
        // 提交顺序决定谁生效——这正是必须搬出来的原因。
        int jarAt = page.indexOf("id=\"jar-card\"");
        int customAt = page.indexOf("id=\"custom-section\"");
        assertThat(jarAt).isPositive();
        assertThat(customAt).isGreaterThan(jarAt);
        assertThat(page.substring(jarAt, customAt)).contains("id=\"customDriver\"");
        assertThat(page.substring(customAt)).doesNotContain("id=\"customDriver\"");
        // 预设驱动类作为提示展示，用户留空就回退到它
        assertThat(page.substring(jarAt, customAt)).contains("com.huawei.gaussdb.jdbc.Driver");
    }

    @Test
    void bundledStandardTypesDoNotOfferADriverClassOverride() throws Exception {
        // 标准产品用内置驱动;卡片隐藏时控件必须一起禁用,残留值不随表单提交。
        String page = html(mvc.perform(get("/databases/new").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(extractInput(page, "customDriver")).contains("disabled");
    }

    private DatabaseConfig config(long id, String name, ConnectionRole role) {
        DatabaseConfig c = new DatabaseConfig();
        c.setId(id);
        c.setName(name);
        c.setType(DatabaseType.MYSQL);
        c.setRole(role);
        c.setHost("localhost");
        c.setPort(3306);
        return c;
    }

    @Test
    void listRendersSourceAndTargetTabs() throws Exception {
        when(service.findPageByRole(eq(ConnectionRole.SOURCE), any(), anyInt(),
                anyInt())).thenReturn(new PageImpl<>(
                List.of(config(1L, "src-one", ConnectionRole.SOURCE)), PageRequest.of(0, 10), 1));
        when(service.findPageByRole(eq(ConnectionRole.TARGET), any(), anyInt(),
                anyInt())).thenReturn(new PageImpl<>(
                List.of(config(2L, "tgt-one", ConnectionRole.TARGET)), PageRequest.of(0, 10), 1));
        when(service.countByRole(any(ConnectionRole.class))).thenReturn(1L);

        String source = html(mvc.perform(get("/databases").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        String target = html(mvc.perform(get("/databases").param("view", "TARGET")
                .with(as(UserRole.ADMIN))).andExpect(status().isOk()));

        assertThat(source).contains("src-one").doesNotContain("tgt-one");
        assertThat(target).contains("tgt-one").doesNotContain("src-one");
        assertThat(source).contains("/databases/new?role=SOURCE");
        assertThat(target).contains("/databases/new?role=TARGET");
        assertThat(source).doesNotContain("??db.section", "??db.noSources", "??db.noTargets");
    }

    @Test
    void listPagerKeepsBothPageParameters() throws Exception {
        List<DatabaseConfig> eleven = new ArrayList<>();
        IntStream.rangeClosed(1, 11).forEach(i ->
                eleven.add(config(i, "src-" + i, ConnectionRole.SOURCE)));
        when(service.findPageByRole(eq(ConnectionRole.SOURCE), any(), anyInt(),
                anyInt())).thenReturn(new PageImpl<>(eleven.subList(0, 10),
                PageRequest.of(0, 10), 11));
        when(service.countByRole(any(ConnectionRole.class))).thenReturn(11L);

        String page = html(mvc.perform(get("/databases").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));

        assertThat(page).contains("sourcePage=1");
        assertThat(page).contains("targetPage=0");
    }

    @Test
    void listSearchKeepsTheQueryInTheBoxAndTheTabLinks() throws Exception {
        when(service.findPageByRole(eq(ConnectionRole.SOURCE), eq("ord"), anyInt(),
                anyInt())).thenReturn(new PageImpl<>(
                List.of(config(1L, "orders-db", ConnectionRole.SOURCE)),
                PageRequest.of(0, 10), 1));
        when(service.countByRole(any(ConnectionRole.class))).thenReturn(1L);

        String page = html(mvc.perform(get("/databases").param("q", "ord")
                .with(as(UserRole.ADMIN))).andExpect(status().isOk()));

        assertThat(page).contains("orders-db");
        assertThat(page).contains("value=\"ord\"");
        assertThat(page).contains("q=ord");
    }

    @Test
    void listHidesActionsFromViewer() throws Exception {
        when(service.findPageByRole(eq(ConnectionRole.SOURCE), any(), anyInt(),
                anyInt())).thenReturn(new PageImpl<>(
                List.of(config(1L, "src-one", ConnectionRole.SOURCE)), PageRequest.of(0, 10), 1));
        when(service.countByRole(any(ConnectionRole.class))).thenReturn(1L);

        String page = html(mvc.perform(get("/databases").with(as(UserRole.VIEWER)))
                .andExpect(status().isOk()));

        assertThat(page).contains("src-one");
        assertThat(page).doesNotContain("/delete", "/databases/new?role=", "data-role=\"api-btn\"");
    }

    @Test
    void editingADamengConnectionHidesTheDriverCard() throws Exception {
        // 达梦的驱动随发行包内置:没有可填的厂商驱动,整张卡片不应出现(控件仍禁用,
        // 切换类型复用 DOM 时残留值不提交)。
        DatabaseConfig dm = new DatabaseConfig();
        dm.setId(8L);
        dm.setName("dm-prod");
        dm.setType(DatabaseType.DM);
        when(service.findById(8L)).thenReturn(Optional.of(dm));

        String page = html(mvc.perform(get("/databases/8/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(JAR_CARD_HIDDEN.matcher(page).find())
                .as("DM ships its driver; no vendor-driver card")
                .isTrue();
        assertThat(extractInput(page, "customUrl")).contains("disabled");
        assertThat(extractInput(page, "customJarPath")).contains("disabled");
        assertThat(extractInput(page, "customDriver")).contains("disabled");
    }

    @Test
    void editingAGoldenDbPresetWithoutOverridesKeepsTheCardCollapsed() throws Exception {
        // GoldenDB 的专属驱动没有随发行包内置,但默认链路用内置 Connector/J 也能工作,
        // 所以卡片出现、开关在头部且默认关闭,字段收起并禁用。
        DatabaseConfig golden = new DatabaseConfig();
        golden.setId(23L);
        golden.setName("goldendb-plain");
        golden.setType(DatabaseType.GOLDENDB);
        when(service.findById(23L)).thenReturn(Optional.of(golden));

        String page = html(mvc.perform(get("/databases/23/edit").with(as(UserRole.ADMIN)))
                .andExpect(status().isOk()));
        assertThat(JAR_CARD_HIDDEN.matcher(page).find()).isFalse();
        assertThat(extractInput(page, "vendor-driver-toggle")).doesNotContain("checked");
        int toggleAt = page.indexOf("id=\"vendor-driver-toggle\"");
        assertThat(toggleAt).isBetween(page.indexOf("id=\"jar-card\""),
                page.indexOf("id=\"driver-card-body\""));
        assertThat(driverCardBodyTag(page)).contains("hidden");
        assertThat(extractInput(page, "customUrl")).contains("disabled");
        assertThat(extractInput(page, "customJarPath")).contains("disabled");
        assertThat(extractInput(page, "customDriver")).contains("disabled");
    }

    /** The browser dictionary's source template (served as /js/messages.js). */
    private static String messagesTemplate() throws Exception {
        return java.nio.file.Files.readString(
                java.nio.file.Path.of("src/main/resources/templates/js/messages.html"),
                java.nio.charset.StandardCharsets.UTF_8);
    }
}
