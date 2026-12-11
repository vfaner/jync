package com.qqmu.jync.service.etl;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.util.CryptoUtil;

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
    private final CryptoUtil crypto;
    private final com.qqmu.jync.repository.AppUserRepository users;
    private final int scriptTimeoutSeconds;

    /** Node run id -> statement currently executing, for the workflow cancel path. */
    private final Map<Long, Statement> running = new ConcurrentHashMap<>();

    /** What one SCRIPT execution did, for the monitor's per-node detail. */
    public record ScriptResult(int updateCount, long elapsedMs) {
    }

    public EtlWorkflowNodeActions(DatabaseConfigService databaseConfigs,
                                  DataSourceManager dataSourceManager,
                                  AlertConfigService alertConfig,
                                  AlertNotifier alertNotifier,
                                  CryptoUtil crypto,
                                  com.qqmu.jync.repository.AppUserRepository users,
                                  SyncProperties properties) {
        this.databaseConfigs = databaseConfigs;
        this.dataSourceManager = dataSourceManager;
        this.alertConfig = alertConfig;
        this.alertNotifier = alertNotifier;
        this.crypto = crypto;
        this.users = users;
        this.scriptTimeoutSeconds = properties.getEtl().getScriptTimeoutSeconds();
    }

    /**
     * Executes the node's SQL on its connection and commits. A short-lived pool (one node run)
     * keeps the statement out of the real-time engine's pools, exactly like an ETL run.
     *
     * <p>The save-time rule (the workflow author may only reference connections they can
     * edit) is re-checked on every run: ownership can drift afterwards (a user transfer, a
     * role change), and a scheduled fire has no request-scoped guard of its own. A missing
     * workflow row fails closed.
     *
     * @param nodeRunId used by {@link #cancelScript(long)} while the statement runs
     */
    public ScriptResult runScript(EtlWorkflowNode node, Long nodeRunId,
                                  com.qqmu.jync.model.EtlWorkflow workflow) throws SQLException {
        DatabaseConfig config = scriptConnection(node);
        requireOwnerMayUse(config, workflow);
        long startedAt = System.nanoTime();
        try (EtlConnections connections = new EtlConnections(dataSourceManager);
             Connection connection = connections.open(config);
             Statement statement = connection.createStatement()) {
            if (scriptTimeoutSeconds > 0) {
                statement.setQueryTimeout(scriptTimeoutSeconds);
            }
            if (nodeRunId != null) {
                running.put(nodeRunId, statement);
            }
            // The pooled connection is auto-commit=true by default; a multi-statement script
            // would then commit each statement and a later failure (or a retry) leaves half
            // the side effects behind. Take an explicit transaction for the whole script.
            boolean autoCommit = connection.getAutoCommit();
            if (autoCommit) {
                connection.setAutoCommit(false);
            }
            try {
                statement.execute(node.getScriptSql());
                int updateCount = sumUpdateCounts(statement);
                connection.commit();
                return new ScriptResult(updateCount,
                        (System.nanoTime() - startedAt) / 1_000_000L);
            } catch (SQLException | RuntimeException e) {
                // Roll back the statements already executed by this script; without this a
                // failed/retried node would apply the prefix twice.
                try {
                    connection.rollback();
                } catch (SQLException rollback) {
                    e.addSuppressed(rollback);
                }
                throw e;
            } finally {
                if (autoCommit) {
                    try {
                        connection.setAutoCommit(true);
                    } catch (SQLException ignored) {
                        // The pool discards a connection whose session state cannot be reset.
                    }
                }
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
     *
     * @return whether a statement was registered and the cancel was attempted; {@code false}
     *         means the node is still opening its connection, and the coordinator must retry
     *         on the next round instead of recording the cancel as issued
     */
    public boolean cancelScript(Long nodeRunId) {
        Statement statement = nodeRunId == null ? null : running.get(nodeRunId);
        if (statement == null) {
            return false;
        }
        try {
            statement.cancel();
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not cancel workflow script for node run {}: {}",
                    nodeRunId, e.toString());
        }
        return true;
    }

    /**
     * Re-applies the save-time ownership rule as the workflow's owner: an admin-owned
     * workflow (null owner, pre-v2.4 data) may use any connection; otherwise the owner's
     * <em>current</em> role and the connection's <em>current</em> owner decide, exactly like
     * {@code AccessGuard.canEdit} did when the node was saved. A deleted owner user or a
     * missing workflow row fails closed — a scheduled fire has no request-scoped guard that
     * would otherwise catch the drift.
     */
    private void requireOwnerMayUse(DatabaseConfig config,
                                    com.qqmu.jync.model.EtlWorkflow workflow) {
        if (workflow == null) {
            throw new IllegalStateException("error.etl.workflow.not.found");
        }
        String owner = workflow.getOwnerUsername();
        if (owner == null) {
            return; // administrator's workflow: may reference any connection
        }
        com.qqmu.jync.model.UserRole role = users == null ? null
                : users.findByUsername(owner)
                        .map(com.qqmu.jync.model.AppUser::getRole).orElse(null);
        if (role == null) {
            // The owner user is gone (or the store is unavailable in a unit context):
            // fail closed rather than run SQL with nobody attributable behind it.
            throw new IllegalStateException("error.etl.workflow.script.connectionForbidden");
        }
        if (!com.qqmu.jync.service.auth.AccessGuard.of(owner, role)
                .canEdit(config.getOwnerUsername())) {
            throw new IllegalStateException("error.etl.workflow.script.connectionForbidden");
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
     * Sums the update counts of every statement result: drivers that accept a
     * multi-statement script report one count per statement behind {@code getMoreResults},
     * and showing only the first understates what the script did. Returns -1 when no
     * result carried a count at all (DDL, or a SELECT nobody asked for), so the monitor
     * keeps showing the elapsed time alone. A driver that refuses to walk past the first
     * result keeps that count instead of failing the node.
     */
    static int sumUpdateCounts(Statement statement) throws SQLException {
        int total = 0;
        boolean sawCount = false;
        int count = statement.getUpdateCount();
        if (count != -1) {
            total += count;
            sawCount = true;
        }
        try {
            while (true) {
                if (!statement.getMoreResults()) {
                    count = statement.getUpdateCount();
                    if (count == -1) {
                        break;
                    }
                    total += count;
                    sawCount = true;
                }
            }
        } catch (SQLException cannotWalk) {
            // The first count stands; losing the tail is better than failing the run.
        }
        return sawCount ? total : -1;
    }

    /**
     * Posts the node's message to its own webhook when one is stored, otherwise to the
     * alerting settings' channel. A missing channel or a rejected delivery fails the node,
     * so an operator who added a notification to a critical branch can hang a FAILURE edge
     * off it. A custom URL always uses the generic envelope: the chat-platform formats
     * belong to the shared alert channel the administrator picked.
     */
    public void runNotify(EtlWorkflowNode node, String workflowName, Long runId,
                          String runStatus) {
        String url;
        AlertWebhookFormat format;
        String own = node.getNotifyWebhookUrlEnc();
        if (own != null && !own.isBlank()) {
            try {
                url = crypto.decrypt(own);
            } catch (RuntimeException e) {
                // The crypto key changed after the node was saved; the URL is unreadable.
                throw new IllegalStateException("error.etl.workflow.notify.urlUndecryptable");
            }
            format = AlertWebhookFormat.GENERIC;
        } else {
            url = alertConfig.webhookUrlOrNull();
            if (url == null) {
                throw new IllegalStateException("error.etl.workflow.notify.channel");
            }
            AlertConfig config = alertConfig.load();
            format = config.getFormat();
        }
        String text = message(node.getNotifyMessage(), workflowName, runId, runStatus);
        if (!alertNotifier.sendNow(url, format, text)) {
            // Carry the platform's own reason into the node's error line — the operator
            // reading the run detail is exactly who can fix a keyword/sign/webhook problem.
            AlertNotifier.Delivery delivery = alertNotifier.lastDelivery();
            String detail = delivery == null ? null : delivery.detail();
            throw new IllegalStateException(detail == null || detail.isBlank()
                    ? "error.etl.workflow.notify.failed"
                    : "error.etl.workflow.notify.failed:" + detail);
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
