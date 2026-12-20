package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * P1-7(probe 侧):capture_instance 名来自 cdc.change_tables 系统表,但会被直拼进
 * {@code fn_cdc_get_all_changes_<ci>} 探测语句——与 consumer 的 changesSql 同一风险面。
 * consumer 侧已用 isSafeCaptureInstanceName 白名单拒绝;probe 必须同判:名字不合规
 * 的 CI 运行时永远不会被同步,probe 却放行会让「就绪」结论撒谎。
 */
class SqlServerCdcProbeTest {

    private final SqlServerCdcProbe probe = new SqlServerCdcProbe();
    private Connection conn;
    private Statement stmt;
    private PreparedStatement fnPs;

    @BeforeEach
    void setUp() throws SQLException {
        conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(md.getDatabaseProductName()).thenReturn("Microsoft SQL Server");
        when(conn.getMetaData()).thenReturn(md);

        stmt = mock(Statement.class);
        when(conn.createStatement()).thenReturn(stmt);
        // P1-9:probe 先读 EngineEdition(3=Developer/本地实例)→ 正常走 Agent 检查。
        ResultSet edRs = mock(ResultSet.class);
        when(edRs.next()).thenReturn(true, false);
        when(edRs.getInt(1)).thenReturn(3);
        when(stmt.executeQuery(contains("SERVERPROPERTY"))).thenReturn(edRs);
        ResultSet cdcRs = mock(ResultSet.class);
        when(cdcRs.next()).thenReturn(true, false);
        when(cdcRs.getBoolean(1)).thenReturn(true);
        when(stmt.executeQuery(contains("is_cdc_enabled"))).thenReturn(cdcRs);
        ResultSet agentRs = mock(ResultSet.class);
        when(agentRs.next()).thenReturn(true, false);
        when(agentRs.getString(1)).thenReturn("Running");
        when(stmt.executeQuery(contains("dm_server_services"))).thenReturn(agentRs);
        ResultSet roleRs = mock(ResultSet.class);
        when(roleRs.next()).thenReturn(true, false);
        when(roleRs.getInt(1)).thenReturn(1);
        when(stmt.executeQuery(contains("IS_MEMBER"))).thenReturn(roleRs);

        fnPs = mock(PreparedStatement.class);
        when(conn.prepareStatement(contains("fn_cdc_get_all_changes"))).thenReturn(fnPs);
        ResultSet fnRs = mock(ResultSet.class);
        when(fnRs.next()).thenReturn(false);
        when(fnPs.executeQuery()).thenReturn(fnRs);

        // 已捕获过变更的常态:min_lsn / max_lsn 都非 NULL,可调 fn 探测。
        // 匹配用 "AS min_lsn" 而不是 fn_cdc_get_min_lsn:后者也出现在
        // fn_cdc_get_all_changes 探测语句的参数里,两个桩会互相吞掉。
        PreparedStatement boundsPs = mock(PreparedStatement.class);
        when(conn.prepareStatement(contains("AS min_lsn"))).thenReturn(boundsPs);
        ResultSet boundsRs = mock(ResultSet.class);
        when(boundsRs.next()).thenReturn(true, false);
        when(boundsRs.getBytes(1)).thenReturn(new byte[10]);
        when(boundsRs.getBytes(2)).thenReturn(new byte[10]);
        when(boundsPs.executeQuery()).thenReturn(boundsRs);
    }

    /** change_tables 对 [dbo, orders] 返回给定的 capture_instance 名。 */
    private void captureInstanceNamed(String ciName) throws SQLException {
        PreparedStatement changeTablesPs = mock(PreparedStatement.class);
        when(conn.prepareStatement(contains("cdc.change_tables"))).thenReturn(changeTablesPs);
        ResultSet ciRs = mock(ResultSet.class);
        when(ciRs.next()).thenReturn(true, false);
        when(ciRs.getString(1)).thenReturn(ciName);
        when(changeTablesPs.executeQuery()).thenReturn(ciRs);
    }

    private CdcProbeResult.Check check(CdcProbeResult result) {
        return result.getChecks().stream()
                .filter(c -> c.getName().equals(CdcProbeResult.MSSQL_CAPTURE_INSTANCE))
                .findFirst().orElseThrow();
    }

    @Test
    void multipleCaptureInstancesProbeEveryOneTheConsumerWillStream()
            throws SQLException {
        // 一张表在 schema 变更后重建捕获实例时,cdc.change_tables 会同时留下新旧两行。
        // 消费者会扫描全部实例;探测必须逐个验证它们可调用,否则旧实例的 @role_name
        // 授权与真正读取的不同时,绿灯就成了假信号(运行时 229 才 AUTH_FAILURE park)。
        PreparedStatement changeTablesPs = mock(PreparedStatement.class);
        when(conn.prepareStatement(contains("cdc.change_tables"))).thenReturn(changeTablesPs);
        ResultSet ciRs = mock(ResultSet.class);
        when(ciRs.next()).thenReturn(true, true, false);
        when(ciRs.getString(1)).thenReturn("dbo_orders_old", "dbo_orders_new");
        when(changeTablesPs.executeQuery()).thenReturn(ciRs);
        // Each probed CI reads fresh min/max bounds; a single reused ResultSet would be
        // exhausted after the first instance and silently skip the second.
        when(conn.prepareStatement(contains("AS min_lsn"))).thenAnswer(invocation -> {
            PreparedStatement bounds = mock(PreparedStatement.class);
            ResultSet rs = mock(ResultSet.class);
            when(rs.next()).thenReturn(true, false);
            when(rs.getBytes(1)).thenReturn(new byte[10]);
            when(rs.getBytes(2)).thenReturn(new byte[10]);
            when(bounds.executeQuery()).thenReturn(rs);
            return bounds;
        });

        CdcProbeResult result = probe.probe(conn,
                Collections.singletonList(new String[]{"dbo", "orders"}));

        assertThat(check(result).isPassed()).isTrue();
        verify(conn).prepareStatement(contains("fn_cdc_get_all_changes_dbo_orders_new"));
        verify(conn).prepareStatement(contains("fn_cdc_get_all_changes_dbo_orders_old"));
        // 顺序必须由服务端给出(binary start_lsn 可比较),而不是靠结果集偶然顺序。
        verify(conn).prepareStatement(contains("ORDER BY start_lsn"));
    }

    @Test
    void safeCaptureInstanceNameProbesTheFnAndPasses() throws SQLException {
        captureInstanceNamed("dbo_orders_CT");

        CdcProbeResult result = probe.probe(conn,
                Collections.singletonList(new String[]{"dbo", "orders"}));

        assertThat(check(result).isPassed()).isTrue();
        verify(fnPs).executeQuery(); // 真实可调用探测仍然执行
    }

    @Test
    void injectableLookingCaptureInstanceNameIsQuotedAndProbed() throws SQLException {
        // 名字来自系统表,不是用户输入;定界后引号/分号只是名字的一部分。旧白名单
        // 直接判它不可同步,而消费者其实能用方括号安全地调用它 —— 探测与消费端
        // 必须一致,否则正常配置会得到「永远无法同步」的假失败。
        captureInstanceNamed("dbo_orders'; DROP TABLE x--");

        CdcProbeResult result = probe.probe(conn,
                Collections.singletonList(new String[]{"dbo", "orders"}));

        assertThat(check(result).isPassed()).isTrue();
        verify(conn).prepareStatement(contains(
                "[cdc].[fn_cdc_get_all_changes_dbo_orders'; DROP TABLE x--]"));
        verify(fnPs).executeQuery();
    }

    @Test
    void anEmptyCaptureInstanceNameFailsWithoutExecutingFnCall() throws SQLException {
        captureInstanceNamed("");

        CdcProbeResult result = probe.probe(conn,
                Collections.singletonList(new String[]{"dbo", "orders"}));

        CdcProbeResult.Check ci = check(result);
        assertThat(ci.isPassed()).isFalse();
        assertThat(ci.getDetail()).contains("empty");
        verify(conn, never()).prepareStatement(contains("fn_cdc_get_all_changes"));
    }

    /**
     * 实证(SQL Server 2022 容器):capture 实例刚建好、capture 作业还没处理过任何事务时,
     * {@code sys.fn_cdc_get_max_lsn()} 为 NULL,此时任何 {@code fn_cdc_get_all_changes}
     * 调用都报 Msg 313 —— 旧实现把它当成「实例存在但不可读,去查 @role_name」,在完全
     * 正常的首次配置上给出误导性结论。实例本身是就绪的,只是可读性暂时无从探测。
     */
    @Test
    void freshCaptureInstanceWithNoCapturedChangeIsNotMisreportedAsUnreadable()
            throws SQLException {
        captureInstanceNamed("dbo_t1");
        PreparedStatement boundsPs = mock(PreparedStatement.class);
        when(conn.prepareStatement(contains("AS min_lsn"))).thenReturn(boundsPs);
        ResultSet boundsRs = mock(ResultSet.class);
        when(boundsRs.next()).thenReturn(true, false);
        when(boundsRs.getBytes(1)).thenReturn(new byte[10]);   // CI 起始 LSN 已有
        when(boundsRs.getBytes(2)).thenReturn(null);           // 但没有任何已捕获变更
        when(boundsPs.executeQuery()).thenReturn(boundsRs);

        CdcProbeResult result = probe.probe(conn,
                Collections.singletonList(new String[]{"dbo", "t1"}));

        CdcProbeResult.Check ci = check(result);
        assertThat(ci.isPassed()).isTrue();
        assertThat(ci.getDetail()).contains("Agent")
                .doesNotContain("not readable")
                .doesNotContain("@role_name");
        // Msg 313 是必然结果,不该再去踩。
        verify(conn, never()).prepareStatement(contains("fn_cdc_get_all_changes"));
    }

    @Test
    void emptySchemaTablesSkipsCaptureInstanceCheck() {
        CdcProbeResult result = probe.probe(conn, List.of());
        assertThat(result.getChecks()).noneMatch(
                c -> c.getName().equals(CdcProbeResult.MSSQL_CAPTURE_INSTANCE));
    }

    // —— ④ 角色检查:db_owner 拥有完整的变更数据访问权 ——

    @Test
    void dbOwnerHasFullChangeDataAccessEvenWithoutTheCdcRoles() throws SQLException {
        // Microsoft 文档:成员属于 sysadmin 或 db_owner 的账号始终拥有变更数据的完整
        // 访问权,@role_name 为 NULL 时更是只有这两类账号能读。常见的部署账号就是
        // db_owner(非 sysadmin,也不在 cdc_Admin / cdc_reader)。旧探测漏掉 db_owner,
        // 在完全可用的配置上给出「未授权」的假失败,还指引用户去建一个对读取毫无帮助
        // 的角色。
        ResultSet roleRs = mock(ResultSet.class);
        when(roleRs.next()).thenReturn(true, false);
        when(roleRs.getInt(1)).thenReturn(0); // cdc_Admin
        when(roleRs.getInt(2)).thenReturn(0); // cdc_reader
        when(roleRs.getInt(3)).thenReturn(0); // sysadmin
        when(roleRs.getInt(4)).thenReturn(1); // db_owner
        when(stmt.executeQuery(contains("IS_MEMBER"))).thenReturn(roleRs);

        CdcProbeResult result = probe.probe(conn, List.of());

        CdcProbeResult.Check role = result.getChecks().stream()
                .filter(c -> c.getName().equals(CdcProbeResult.MSSQL_CDC_ROLE))
                .findFirst().orElseThrow();
        assertThat(role.isPassed()).isTrue();
        assertThat(role.getDetail()).contains("db_owner=true");
        verify(stmt).executeQuery(contains("IS_MEMBER('db_owner')"));
    }

    /**
     * @role_name 是每张捕获表自由指定的角色名,常见的部署会把它设成业务自定义角色
     * (如 jync_reader)而不是 cdc_Admin/cdc_reader。只认后两者会把一个确实能读
     * 变更数据的账号判成未授权,并指引用户去加一个根本不对的角色。
     */
    @Test
    void aMemberOfTheCaptureInstanceCustomRolePassesTheRoleCheck() throws SQLException {
        ResultSet roleRs = mock(ResultSet.class);
        when(roleRs.next()).thenReturn(true, false);
        when(roleRs.getInt(1)).thenReturn(0); // cdc_Admin
        when(roleRs.getInt(2)).thenReturn(0); // cdc_reader
        when(roleRs.getInt(3)).thenReturn(0); // sysadmin
        when(roleRs.getInt(4)).thenReturn(0); // db_owner
        when(stmt.executeQuery(contains("IS_MEMBER"))).thenReturn(roleRs);

        ResultSet rolesRs = mock(ResultSet.class);
        when(rolesRs.next()).thenReturn(true, false);
        when(rolesRs.getString(1)).thenReturn("jync_reader");
        when(stmt.executeQuery(contains("SELECT DISTINCT role_name"))).thenReturn(rolesRs);

        PreparedStatement memberPs = mock(PreparedStatement.class);
        when(conn.prepareStatement(contains("IS_MEMBER(?)"))).thenReturn(memberPs);
        ResultSet memberRs = mock(ResultSet.class);
        when(memberRs.next()).thenReturn(true, false);
        when(memberRs.getInt(1)).thenReturn(1);
        when(memberPs.executeQuery()).thenReturn(memberRs);

        CdcProbeResult result = probe.probe(conn, List.of());

        CdcProbeResult.Check role = result.getChecks().stream()
                .filter(c -> c.getName().equals(CdcProbeResult.MSSQL_CDC_ROLE))
                .findFirst().orElseThrow();
        assertThat(role.isPassed()).isTrue();
        assertThat(role.getDetail()).contains("jync_reader");
        verify(memberPs).setString(1, "jync_reader");
    }

    /**
     * 自定义角色的成员查询失败(无权读 cdc.change_tables 等)时退回原判定,
     * 不能因为「查不到角色」就更严格地判失败。
     */
    @Test
    void anUnreadableCaptureRoleCatalogKeepsTheOriginalVerdict() throws SQLException {
        ResultSet roleRs = mock(ResultSet.class);
        when(roleRs.next()).thenReturn(true, false);
        when(roleRs.getInt(1)).thenReturn(0);
        when(roleRs.getInt(2)).thenReturn(0);
        when(roleRs.getInt(3)).thenReturn(0);
        when(roleRs.getInt(4)).thenReturn(0);
        when(stmt.executeQuery(contains("IS_MEMBER"))).thenReturn(roleRs);
        when(stmt.executeQuery(contains("SELECT DISTINCT role_name")))
                .thenThrow(new SQLException("permission denied"));

        CdcProbeResult result = probe.probe(conn, List.of());

        CdcProbeResult.Check role = result.getChecks().stream()
                .filter(c -> c.getName().equals(CdcProbeResult.MSSQL_CDC_ROLE))
                .findFirst().orElseThrow();
        // 查不到角色目录 ≠ 未授权:退回原有四个角色的判定并正常给出失败原因。
        assertThat(role.isPassed()).isFalse();
        assertThat(role.getDetail()).contains("cdc_Admin=false")
                .doesNotContain("permission denied");
    }

    // —— P1-9:Azure SQL DB(EngineEdition=5)不支持 CDC,必须明确失败并跳过 Agent 检查 ——

    private CdcProbeResult.Check agentCheck(CdcProbeResult result) {
        return result.getChecks().stream()
                .filter(c -> c.getName().equals(CdcProbeResult.MSSQL_AGENT_RUNNING))
                .findFirst().orElseThrow();
    }

    @Test
    void azureSqlDbFailsAgentCheckAndSkipsDmServerServices() throws SQLException {
        // 旧行为:dm_server_services 在 Azure 上查不到 Agent → 报「install/start it」,
        // 但 Azure SQL DB 根本无法安装 Agent,整改指引把用户带进死胡同。
        ResultSet edRs = mock(ResultSet.class);
        when(edRs.next()).thenReturn(true, false);
        when(edRs.getInt(1)).thenReturn(5);
        when(stmt.executeQuery(contains("SERVERPROPERTY"))).thenReturn(edRs);

        CdcProbeResult result = probe.probe(conn, List.of());

        CdcProbeResult.Check agent = agentCheck(result);
        assertThat(agent.isPassed()).isFalse();
        assertThat(agent.getDetail()).contains("Azure SQL Database");
        // Agent 检查的 dm_server_services 查询根本不该发出。
        verify(stmt, never()).executeQuery(contains("dm_server_services"));
        assertThat(result.passed()).isFalse();
    }

    @Test
    void engineEditionQueryFailureFallsBackToNormalAgentCheck() throws SQLException {
        // 判不出 EngineEdition(旧驱动/权限)→ 保守走原 Agent 检查,不得误报 Azure。
        when(stmt.executeQuery(contains("SERVERPROPERTY")))
                .thenThrow(new SQLException("permission denied"));

        CdcProbeResult result = probe.probe(conn, List.of());

        verify(stmt).executeQuery(contains("dm_server_services"));
        assertThat(agentCheck(result).isPassed()).isTrue();
    }
}
