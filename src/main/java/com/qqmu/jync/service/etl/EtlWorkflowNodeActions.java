package com.qqmu.jync.service.etl;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.connection.DataSourceManager;

import lombok.extern.slf4j.Slf4j;

/**
 * Built-in workflow node actions: run one SQL statement, or post a notification.
 *
 * <p>Both use the deployment's existing trust model rather than inventing a new one. A SCRIPT
 * node executes arbitrary SQL on a connection the caller can already see and edit (the same
 * power as an ETL task's pre/post SQL). A NOTIFY node posts through the alerting settings'
 * webhook, so its URL was validated when an administrator saved the settings, and the
 * allow-private switch applies unchanged.
 *
 * <p>The statement timeout and the cancel hook exist because a script occupies one of the two
 * shared ETL workers: one SQL waiting on a lock would otherwise block every later node of the
 * DAG, and the coordinator's cancel path could not stop it.
 */
@Slf4j
@Service
public class EtlWorkflowNodeActions {

    private final DatabaseConfigService databaseConfigs;
    private final DataSourceManager dataSourceManager;
    private final AlertConfigService alertConfig;
    private final AlertNotifier alertNotifier;
    private final int scriptTimeoutSeconds;

    /** Node run id -> statement currently executing, for the workflow cancel path. */
    private final Map<Long, Statement> running = new ConcurrentHashMap<>();

    public EtlWorkflowNodeActions(DatabaseConfigService databaseConfigs,
                                  DataSourceManager dataSourceManager,
                                  AlertConfigService alertConfig,
                                  AlertNotifier alertNotifier,
                                  SyncProperties properties) {
        this.databaseConfigs = databaseConfigs;
        this.dataSourceManager = dataSourceManager;
        this.alertConfig = alertConfig;
        this.alertNotifier = alertNotifier;
        this.scriptTimeoutSeconds = properties.getEtl().getScriptTimeoutSeconds();
    }

    /**
     * Executes the node's SQL on its connection and commits. A short-lived pool (one node run)
     * keeps the statement out of the real-time engine's pools, exactly like an ETL run.
     *
     * @param nodeRunId used by {@link #cancelScript(long)} while the statement runs
     */
    public void runScript(EtlWorkflowNode node, Long nodeRunId) throws SQLException {
        DatabaseConfig config = scriptConnection(node);
        try (EtlConnections connections = new EtlConnections(dataSourceManager);
             Connection connection = connections.open(config);
             Statement statement = connection.createStatement()) {
            if (scriptTimeoutSeconds > 0) {
                statement.setQueryTimeout(scriptTimeoutSeconds);
            }
            if (nodeRunId != null) {
                running.put(nodeRunId, statement);
            }
            try {
                statement.execute(node.getScriptSql());
                // Some drivers default to auto-commit off after a DDL/DML mix; committing here
                // matches the ETL pre/post SQL contract and makes the node's effect durable.
                if (!connection.getAutoCommit()) {
                    connection.commit();
                }
            } finally {
                if (nodeRunId != null) {
                    running.remove(nodeRunId);
                }
            }
        }
    }

    /**
     * Asks a running SCRIPT statement to stop. The workflow coordinator owns the executor
     * thread running the script, so the cancel marker it reads every round lands here on the
     * same JVM even when the operator clicked cancel on another node.
     */
    public void cancelScript(Long nodeRunId) {
        Statement statement = nodeRunId == null ? null : running.get(nodeRunId);
        if (statement == null) {
            return;
        }
        try {
            statement.cancel();
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not cancel workflow script for node run {}: {}",
                    nodeRunId, e.toString());
        }
    }

    /** The connection a SCRIPT node targets; also used by save-time validation. */
    public DatabaseConfig scriptConnection(EtlWorkflowNode node) {
        if (node.getScriptConnectionId() == null) {
            throw new IllegalArgumentException("error.etl.workflow.script.connection");
        }
        return databaseConfigs.findById(node.getScriptConnectionId())
                .orElseThrow(() -> new IllegalArgumentException(
                        "error.etl.workflow.script.connectionMissing"));
    }

    /**
     * Posts the node's message to the configured alert webhook. A missing channel or a
     * rejected delivery fails the node, so an operator who added a notification to a critical
     * branch can hang a FAILURE edge off it.
     */
    public void runNotify(EtlWorkflowNode node, String workflowName, Long runId,
                          String runStatus) {
        String url = alertConfig.webhookUrlOrNull();
        if (url == null) {
            throw new IllegalStateException("error.etl.workflow.notify.channel");
        }
        AlertConfig config = alertConfig.load();
        String text = message(node.getNotifyMessage(), workflowName, runId, runStatus);
        if (!alertNotifier.sendNow(url, config.getFormat(), text)) {
            throw new IllegalStateException("error.etl.workflow.notify.failed");
        }
    }

    private static String message(String template, String workflowName, Long runId,
                                  String runStatus) {
        String text = template == null ? "" : template;
        return text.replace("${workflow}", workflowName == null ? "" : workflowName)
                .replace("${run}", runId == null ? "" : String.valueOf(runId))
                .replace("${status}", runStatus == null ? "" : runStatus);
    }
}
