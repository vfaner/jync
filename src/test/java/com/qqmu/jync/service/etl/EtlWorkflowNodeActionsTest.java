package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Statement;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.AppUserRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.connection.DataSourceManager;

/** The workflow cancel path must reach a live SCRIPT statement without throwing. */
class EtlWorkflowNodeActionsTest {

    @Test
    void cancelScriptCancelsTheStatementOfThatNodeRun() throws Exception {
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                null, null, null, null, null, null, new SyncProperties());
        Statement statement = mock(Statement.class);
        running(actions).put(7L, statement);

        // true = delivered; the runner records the cancel only then.
        org.assertj.core.api.Assertions.assertThat(actions.cancelScript(7L)).isTrue();

        verify(statement).cancel();
    }

    @Test
    void aCancelFailureIsSwallowedAndAnUnknownNodeRunIsANoOp() throws Exception {
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                null, null, null, null, null, null, new SyncProperties());
        Statement statement = mock(Statement.class);
        doThrow(new java.sql.SQLException("driver refuses")).when(statement).cancel();
        running(actions).put(7L, statement);

        // A throwing driver cancel still counts as delivered (a second attempt would just
        // throw again); only "no statement registered yet" reports false so the coordinator
        // retries after the connection opens.
        org.assertj.core.api.Assertions.assertThat(actions.cancelScript(7L)).isTrue();
        org.assertj.core.api.Assertions.assertThat(actions.cancelScript(999L)).isFalse();
        org.assertj.core.api.Assertions.assertThat(actions.cancelScript(null)).isFalse();
    }

    /** A multi-statement script reports one count per statement; the monitor shows the sum. */
    @Test
    void multiStatementScriptsSumEveryUpdateCount() throws Exception {
        Statement statement = mock(Statement.class);
        when(statement.getUpdateCount()).thenReturn(1, 2, -1);
        when(statement.getMoreResults()).thenReturn(true, false, false);

        assertThat(EtlWorkflowNodeActions.sumUpdateCounts(statement)).isEqualTo(3);
    }

    /** DDL/SELECT results carry no count: keep the -1 sentinel the monitor relies on. */
    @Test
    void aScriptWithoutAnyUpdateCountKeepsTheNoCountSentinel() throws Exception {
        Statement statement = mock(Statement.class);
        when(statement.getUpdateCount()).thenReturn(-1, -1);
        when(statement.getMoreResults()).thenReturn(false);

        assertThat(EtlWorkflowNodeActions.sumUpdateCounts(statement)).isEqualTo(-1);
    }

    /** A driver that refuses to walk past the first result keeps that count, not an error. */
    @Test
    void aDriverThatCannotWalkResultsKeepsTheFirstCount() throws Exception {
        Statement statement = mock(Statement.class);
        when(statement.getUpdateCount()).thenReturn(4);
        when(statement.getMoreResults())
                .thenThrow(new java.sql.SQLException("single result only"));

        assertThat(EtlWorkflowNodeActions.sumUpdateCounts(statement)).isEqualTo(4);
    }

    @Test
    void httpNodeExpandsTemplatesAndAccepts2xx() throws Exception {
        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> seen = new AtomicReference<>();
        server.createContext("/callback", exchange -> {
            seen.set(new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8));
            byte[] response = "ok".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                    null, null, null, null, null, null, new SyncProperties());
            EtlWorkflowNode node = new EtlWorkflowNode();
            node.setHttpMethod("POST");
            node.setHttpUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/callback");
            node.setHttpBody("{\"workflow\":\"${workflow}\",\"run\":\"${run}\","
                    + "\"status\":\"${status}\"}");

            EtlWorkflowNodeActions.HttpResult result = actions.runHttp(
                    node, 1L, workflow(null), "wf", 9L, "SUCCESS");

            assertThat(result.statusCode()).isEqualTo(200);
            assertThat(seen.get()).contains("\"workflow\":\"wf\"")
                    .contains("\"run\":\"9\"").contains("\"status\":\"SUCCESS\"");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void templateExpansionDoesNotRescanValues() {
        assertThat(EtlWorkflowNodeActions.expandTemplate(
                "x/${workflow}/${run}/${status}", "wf-${run}", 9L, "SUCCESS"))
                .isEqualTo("x/wf-${run}/9/SUCCESS");
    }

    @Test
    void httpNodeHonorsTheGlobalSwitch() {
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                null, null, null, null, null, null, new SyncProperties());
        WorkflowFeatureSwitches disabled = mock(WorkflowFeatureSwitches.class);
        when(disabled.httpEnabled()).thenReturn(false);
        ReflectionTestUtils.setField(actions, "featureSwitches", disabled);
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setHttpMethod("POST");
        node.setHttpUrl("http://127.0.0.1:1/callback");

        assertThatThrownBy(() -> actions.runHttp(node, 1L, workflow(null), "wf", 1L, "SUCCESS"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.workflow.http.disabled");
    }

    @Test
    void aScriptRefusesAConnectionItsWorkflowOwnerMayNoLongerEdit() {
        DatabaseConfigService databaseConfigs = mock(DatabaseConfigService.class);
        AppUserRepository users = mock(AppUserRepository.class);
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                databaseConfigs, null, null, null, null, users, new SyncProperties());
        when(databaseConfigs.findById(5L)).thenReturn(Optional.of(connection("other")));
        AppUser owner = new AppUser();
        owner.setUsername("ops1");
        owner.setRole(UserRole.OPS);
        when(users.findByUsername("ops1")).thenReturn(Optional.of(owner));

        // Ownership drifted after the save-time check passed (e.g. a user transfer):
        // the run must refuse instead of executing SQL on a foreign connection.
        assertThatThrownBy(() -> actions.runScript(scriptNode(), 1L, workflow("ops1")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.workflow.script.connectionForbidden");
    }

    @Test
    void aScriptFailsClosedWhenTheOwnerUserIsGone() {
        DatabaseConfigService databaseConfigs = mock(DatabaseConfigService.class);
        AppUserRepository users = mock(AppUserRepository.class);
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                databaseConfigs, null, null, null, null, users, new SyncProperties());
        when(databaseConfigs.findById(5L)).thenReturn(Optional.of(connection("ops1")));
        when(users.findByUsername("ops1")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> actions.runScript(scriptNode(), 1L, workflow("ops1")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.workflow.script.connectionForbidden");
    }

    @Test
    void anAdminOwnedWorkflowPassesTheOwnershipCheck() {
        DatabaseConfigService databaseConfigs = mock(DatabaseConfigService.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                databaseConfigs, dataSourceManager, null, null, null, null,
                new SyncProperties());
        when(databaseConfigs.findById(5L)).thenReturn(Optional.of(connection("someone")));
        when(dataSourceManager.createTransientDataSource(any()))
                .thenThrow(new IllegalStateException("pool-factory-reached"));

        // A null owner is the administrator's workflow (pre-v2.4 data): any connection is
        // referenceable, so the failure comes from the stubbed pool factory, not the check.
        assertThatThrownBy(() -> actions.runScript(scriptNode(), 1L, workflow(null)))
                .hasMessage("pool-factory-reached");
    }

    @Test
    void aScriptWithoutItsWorkflowRowFailsClosed() {
        DatabaseConfigService databaseConfigs = mock(DatabaseConfigService.class);
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                databaseConfigs, null, null, null, null, null, new SyncProperties());
        when(databaseConfigs.findById(5L)).thenReturn(Optional.of(connection("ops1")));

        assertThatThrownBy(() -> actions.runScript(scriptNode(), 1L, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.workflow.not.found");
    }

    private static DatabaseConfig connection(String owner) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(5L);
        config.setName("conn");
        config.setOwnerUsername(owner);
        return config;
    }

    private static EtlWorkflowNode scriptNode() {
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setScriptConnectionId(5L);
        node.setScriptSql("UPDATE t SET flag = 1");
        return node;
    }

    private static EtlWorkflow workflow(String owner) {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("wf");
        workflow.setOwnerUsername(owner);
        return workflow;
    }

    @SuppressWarnings("unchecked")
    private static Map<Long, Statement> running(EtlWorkflowNodeActions actions) {
        return (Map<Long, Statement>) ReflectionTestUtils.getField(actions, "running");
    }

    @Test
    void httpNodeAssertsAndExtractsAResponseField() throws Exception {
        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/order", exchange -> {
            byte[] response = "{\"status\":\"ok\",\"data\":{\"orderId\":42}}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(201, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                    null, null, null, null, null, null, new SyncProperties());
            EtlWorkflowNode node = new EtlWorkflowNode();
            node.setHttpMethod("POST");
            node.setHttpUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/api/order");
            node.setHttpBody("{}");
            node.setHttpExpectStatus("201");
            node.setHttpAssertPath("status");
            node.setHttpAssertValue("ok");
            node.setHttpExtractName("orderId");
            node.setHttpExtractPath("data.orderId");

            EtlWorkflowNodeActions.HttpResult result = actions.runHttp(
                    node, null, workflow(null), "wf", 9L, "SUCCESS");

            assertThat(result.statusCode()).isEqualTo(201);
            assertThat(result.outputVars()).containsEntry("orderId", "42");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void httpNodeFailsWhenAnAssertionDoesNotMatch() throws Exception {
        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/bad", exchange -> {
            byte[] response = "{\"status\":\"failed\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                    null, null, null, null, null, null, new SyncProperties());
            EtlWorkflowNode node = new EtlWorkflowNode();
            node.setHttpMethod("POST");
            node.setHttpUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/bad");
            node.setHttpAssertPath("status");
            node.setHttpAssertValue("ok");

            assertThatThrownBy(() -> actions.runHttp(
                    node, null, workflow(null), "wf", 9L, "SUCCESS"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageStartingWith("error.etl.workflow.http.assertFailed:");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void httpTestRequestSubstitutesUpstreamVariablePlaceholders() throws Exception {
        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> body = new AtomicReference<>();
        server.createContext("/orders/", exchange -> {
            path.set(exchange.getRequestURI().getPath());
            body.set(new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8));
            byte[] response = "ok".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                    null, null, null, null, null, null, new SyncProperties());
            EtlWorkflowNode node = new EtlWorkflowNode();
            node.setHttpMethod("POST");
            node.setHttpUrl("http://127.0.0.1:" + server.getAddress().getPort()
                    + "/orders/${var.orderId}");
            node.setHttpBody("{\"orderId\":\"${var.orderId}\"}");

            EtlWorkflowNodeActions.HttpResult result = actions.runHttpTest(node, null);

            assertThat(result.statusCode()).isEqualTo(200);
            assertThat(path.get()).isEqualTo("/orders/value");
            assertThat(body.get()).isEqualTo("{\"orderId\":\"value\"}");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void httpNodeBodyReadIsBoundedByTheRequestTimeout() throws Exception {
        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0), 0);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        server.createContext("/slow", exchange -> {
            exchange.sendResponseHeaders(200, 100_000);
            try {
                exchange.getResponseBody().write('{');
                exchange.getResponseBody().flush();
                release.await(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            } finally {
                release.countDown();
                exchange.close();
            }
        });
        server.start();
        try {
            EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                    null, null, null, null, null, null, new SyncProperties());
            ReflectionTestUtils.setField(actions, "httpTimeoutSeconds", 1);
            EtlWorkflowNode node = new EtlWorkflowNode();
            node.setHttpMethod("GET");
            node.setHttpUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/slow");
            node.setHttpAssertPath("status");
            node.setHttpAssertValue("ok");
            long started = System.nanoTime();

            assertThatThrownBy(() -> actions.runHttp(
                    node, null, workflow(null), "wf", 9L, "SUCCESS"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("error.etl.workflow.http.timeout");
            long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
            assertThat(elapsedMs).isLessThan(4_000L);
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void queryNodesAcceptOnlyReadOnlySelectsAndNotifyFormatParses() {
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("SELECT 1")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("-- c\nwith x as (select 1) select * from x"))
                .isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("UPDATE t SET x = 1")).isFalse();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("selectx")).isFalse();
        assertThat(EtlWorkflowNodeActions.notifyFormat("ding_talk", true, null))
                .isEqualTo(com.qqmu.jync.model.AlertWebhookFormat.DING_TALK);
        assertThat(EtlWorkflowNodeActions.notifyFormat("AUTO", true,
                com.qqmu.jync.model.AlertWebhookFormat.FEISHU))
                .isEqualTo(com.qqmu.jync.model.AlertWebhookFormat.GENERIC);
        assertThat(EtlWorkflowNodeActions.notifyFormat(null, false,
                com.qqmu.jync.model.AlertWebhookFormat.FEISHU))
                .isEqualTo(com.qqmu.jync.model.AlertWebhookFormat.FEISHU);
    }


    @Test
    void queryResultsBecomeSafeUniqueColumnVariables() {
        assertThat(EtlWorkflowNodeActions.uniqueQueryVariableNames(
                java.util.List.of("status", "total", "status", "2nd value", "")))
                .containsExactly("status", "total", "status_2", "_2nd_value", "col_5");
        assertThat(EtlWorkflowNodeActions.uniqueQueryVariableNames(
                java.util.List.of("status", "STATUS", "status_2")))
                .containsExactly("status", "STATUS_2", "status_2_2");
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("SELECT 1; DELETE FROM t")).isFalse();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("SELECT 1;")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("SELECT 'a;b' FROM t")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery("SELECT 1 /* ; */ FROM t")).isTrue();
        // Write-shaped CTEs and SELECT INTO create/modify data even though they begin
        // with WITH / SELECT; the shape check must reject them before the driver runs.
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d")).isFalse();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "WITH u AS (UPDATE t SET a = 1 RETURNING *) SELECT * FROM u")).isFalse();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "WITH i AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM i")).isFalse();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT * INTO new_table FROM t")).isFalse();
        // Keywords inside literals, comments and quoted identifiers are harmless.
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "WITH x AS (SELECT 'DELETE INTO' AS op /* update */) SELECT * FROM x")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT \"delete\", `into` FROM [update]")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT $tag$ INSERT INTO t $tag$ AS body")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT $$a;b$$ FROM t")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT $tag$1;2$tag$ FROM t")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT [a;b] FROM t")).isTrue();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT `a;b` FROM t")).isTrue();
        // MySQL/MariaDB executable comments run their body as SQL; never accept them in a
        // read-only QUERY node, even when the visible statement starts with SELECT.
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT 1 /*!50000 INTO OUTFILE '/tmp/x' */")).isFalse();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT 1 /*M!100000 INTO OUTFILE '/tmp/x' */")).isFalse();
        // PostgreSQL treats backslash literally inside ordinary strings, so the quote
        // really closes there and the following INTO / second statement is real SQL.
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT 'a\\' INTO t", com.qqmu.jync.model.DatabaseType.POSTGRESQL))
                .isFalse();
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT 'a\\'; DELETE FROM t", com.qqmu.jync.model.DatabaseType.POSTGRESQL))
                .isFalse();
        // MySQL's default mode lets backslash escape the quote inside the string.
        assertThat(EtlWorkflowNodeActions.isReadOnlyQuery(
                "SELECT 'it\\'s' AS v", com.qqmu.jync.model.DatabaseType.MYSQL))
                .isTrue();
    }


    @Test
    void queryNodeStartsTransactionBeforeRequestingReadOnlyMode() throws Exception {
        DatabaseConfigService databaseConfigs = mock(DatabaseConfigService.class);
        DatabaseConfig config = connection(null);
        config.setType(com.qqmu.jync.model.DatabaseType.POSTGRESQL);
        when(databaseConfigs.findById(5L)).thenReturn(Optional.of(config));
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                databaseConfigs, null, null, null, null, null, new SyncProperties());
        java.sql.Connection connection = mock(java.sql.Connection.class);
        Statement statement = mock(Statement.class);
        java.sql.ResultSet resultSet = mock(java.sql.ResultSet.class);
        java.sql.ResultSetMetaData meta = mock(java.sql.ResultSetMetaData.class);
        when(connection.getAutoCommit()).thenReturn(true);
        when(connection.isReadOnly()).thenReturn(false);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery("SELECT 1 AS v")).thenReturn(resultSet);
        when(resultSet.getMetaData()).thenReturn(meta);
        when(meta.getColumnCount()).thenReturn(1);
        when(meta.getColumnLabel(1)).thenReturn("v");
        when(resultSet.next()).thenReturn(true);
        when(resultSet.getString(1)).thenReturn("READY");
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setScriptConnectionId(5L);
        node.setScriptSql("SELECT 1 AS v");

        EtlWorkflowNodeActions.QueryResult result = actions.runQuery(
                node, null, workflow(null), cfg -> connection);

        assertThat(result.value()).isEqualTo("READY");
        org.mockito.InOrder order = org.mockito.Mockito.inOrder(connection);
        order.verify(connection).setAutoCommit(false);
        order.verify(connection).setReadOnly(true);
        verify(connection).commit();
        verify(connection).setReadOnly(false);
        verify(connection).setAutoCommit(true);
    }

    @Test
    void cancelDuringConnectionSetupStopsScriptBeforeExecution() throws Exception {
        DatabaseConfigService databaseConfigs = mock(DatabaseConfigService.class);
        when(databaseConfigs.findById(5L)).thenReturn(Optional.of(connection(null)));
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                databaseConfigs, null, null, null, null, null, new SyncProperties());
        java.sql.Connection connection = mock(java.sql.Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.getAutoCommit()).thenReturn(true);
        when(connection.createStatement()).thenReturn(statement);
        java.util.concurrent.CountDownLatch opening = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch proceed = new java.util.concurrent.CountDownLatch(1);
        EtlConnectionProvider provider = cfg -> {
            opening.countDown();
            try {
                proceed.await(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return connection;
        };
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors
                .newSingleThreadExecutor();
        try {
            java.util.concurrent.Future<EtlWorkflowNodeActions.ScriptResult> future =
                    pool.submit(() -> actions.runScript(scriptNode(), 7L, workflow(null), provider));
            assertThat(opening.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

            // The statement is not registered yet: the coordinator retries, but the intent
            // must already be remembered so the script cannot run once setup completes.
            assertThat(actions.cancelScript(7L)).isFalse();
            assertThat(cancelRequested(actions)).contains(7L);

            proceed.countDown();
            Throwable failure = org.assertj.core.api.Assertions.catchThrowable(
                    () -> future.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertThat(failure).hasCauseInstanceOf(IllegalStateException.class);
            assertThat(failure.getCause()).hasMessage("error.etl.workflow.canceled");
            verify(statement, org.mockito.Mockito.never())
                    .execute(org.mockito.ArgumentMatchers.anyString());
            assertThat(cancelRequested(actions)).doesNotContain(7L);
        } finally {
            proceed.countDown();
            pool.shutdownNow();
        }
    }

    @SuppressWarnings("unchecked")
    private static java.util.Set<Long> cancelRequested(EtlWorkflowNodeActions actions) {
        return (java.util.Set<Long>) ReflectionTestUtils.getField(
                actions, "sqlCancelRequested");
    }

    @Test
    void emailNotifyUsesSmtpWithoutNeedingAWebhook() {
        com.qqmu.jync.service.alert.AlertConfigService alertConfig =
                mock(com.qqmu.jync.service.alert.AlertConfigService.class);
        com.qqmu.jync.service.alert.AlertEmailNotifier emailNotifier =
                mock(com.qqmu.jync.service.alert.AlertEmailNotifier.class);
        com.qqmu.jync.service.alert.SmtpSettings settings =
                new com.qqmu.jync.service.alert.SmtpSettings("smtp.example.com", 25,
                        com.qqmu.jync.model.SmtpSecurity.NONE, null, null,
                        "from@example.com", java.util.List.of("to@example.com"));
        com.qqmu.jync.service.alert.AlertConfigService.Snapshot snapshot =
                mock(com.qqmu.jync.service.alert.AlertConfigService.Snapshot.class);
        when(alertConfig.snapshot()).thenReturn(snapshot);
        when(snapshot.emailSettingsOrNull()).thenReturn(settings);
        when(emailNotifier.deliverQuiet(any(), any(), any()))
                .thenReturn(new com.qqmu.jync.service.alert.AlertEmailNotifier.Delivery(
                        java.time.Instant.now(), true, null));
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                null, null, alertConfig, null, null, null, new SyncProperties());
        ReflectionTestUtils.setField(actions, "emailNotifier", emailNotifier);
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setNotifyMessage("first line\nsecond line");
        node.setNotifyChannel("EMAIL");

        actions.runNotify(node, "wf", 3L, "SUCCESS");

        verify(emailNotifier).deliverQuiet(any(), org.mockito.ArgumentMatchers.eq("first line"),
                org.mockito.ArgumentMatchers.eq("first line\nsecond line"));
    }


    @Test
    void customNotifyWebhookIsRevalidatedAgainstCurrentPrivateAddressPolicy() {
        com.qqmu.jync.service.alert.AlertConfigService alertConfig =
                mock(com.qqmu.jync.service.alert.AlertConfigService.class);
        com.qqmu.jync.service.alert.AlertNotifier notifier =
                mock(com.qqmu.jync.service.alert.AlertNotifier.class);
        com.qqmu.jync.util.CryptoUtil crypto = mock(com.qqmu.jync.util.CryptoUtil.class);
        when(crypto.decrypt("enc")).thenReturn("http://127.0.0.1/hook");
        doThrow(new IllegalArgumentException("error.alert.url.invalid"))
                .when(alertConfig).validateWebhookUrl("http://127.0.0.1/hook");
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                null, null, alertConfig, notifier, crypto, null, new SyncProperties());
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setNotifyMessage("done");
        node.setNotifyWebhookUrlEnc("enc");

        assertThatThrownBy(() -> actions.runNotify(node, "wf", 1L, "FAILED"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.alert.url.invalid");
        verify(notifier, org.mockito.Mockito.never())
                .deliverQuiet(any(), any(), any(), any());
    }
}
