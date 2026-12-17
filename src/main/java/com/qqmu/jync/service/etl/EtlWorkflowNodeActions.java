package com.qqmu.jync.service.etl;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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
    private final int httpTimeoutSeconds;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private WorkflowFeatureSwitches featureSwitches;

    /** Node run id -> statement currently executing, for the workflow cancel path. */
    private final Map<Long, Statement> running = new ConcurrentHashMap<>();
    private final Map<Long, CompletableFuture<?>> runningHttp = new ConcurrentHashMap<>();

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

    /** What one SCRIPT execution did, for the monitor's per-node detail. */
    public record ScriptResult(int updateCount, long elapsedMs) {
    }

    /** What one HTTP execution did, for the monitor's per-node detail. */
    public record HttpResult(int statusCode, long elapsedMs) {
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
        this.httpTimeoutSeconds = properties.getEtl().getHttpTimeoutSeconds();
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
        return runScript(node, nodeRunId, workflow, null);
    }

    /** Uses {@code sharedConnections} when supplied by the workflow run; null opens its own. */
    public ScriptResult runScript(EtlWorkflowNode node, Long nodeRunId,
                                  com.qqmu.jync.model.EtlWorkflow workflow,
                                  EtlConnectionProvider sharedConnections) throws SQLException {
        if (featureSwitches != null && !featureSwitches.scriptEnabled()) {
            throw new IllegalStateException("error.etl.workflow.script.disabled");
        }
        DatabaseConfig config = scriptConnection(node);
        requireOwnerMayUse(config, workflow);
        long startedAt = System.nanoTime();
        EtlConnections owned = sharedConnections == null
                ? new EtlConnections(dataSourceManager) : null;
        EtlConnectionProvider provider = sharedConnections != null
                ? sharedConnections : owned;
        try (Connection connection = provider.open(config);
             Statement statement = connection.createStatement()) {
            if (scriptTimeoutSeconds > 0) {
                statement.setQueryTimeout(scriptTimeoutSeconds);
            }
            // The pooled connection is auto-commit=true by default; a multi-statement script
            // would then commit each statement and a later failure (or a retry) leaves half
            // the side effects behind. Take an explicit transaction for the whole script.
            boolean autoCommit = connection.getAutoCommit();
            if (autoCommit) {
                connection.setAutoCommit(false);
            }
            // Register only after connection setup succeeded: a throwing setAutoCommit/statement
            // setup would otherwise leave a stale statement in the cancel map forever.
            if (nodeRunId != null) {
                running.put(nodeRunId, statement);
            }
            try {
                statement.execute(node.getScriptSql());
                int updateCount = sumUpdateCounts(statement);
                connection.commit();
                ScriptResult result = new ScriptResult(updateCount,
                        (System.nanoTime() - startedAt) / 1_000_000L);
                // The SQL itself stays in the workflow node configuration; log the execution
                // facts so modifying a source database through a SCRIPT node is auditable.
                log.info("Workflow script committed: workflow={} nodeRun={} node={} "
                        + "connection={} updateCount={} elapsedMs={}",
                        workflow == null ? null : workflow.getId(), nodeRunId,
                        node.getNodeName(), config.getName(), result.updateCount(),
                        result.elapsedMs());
                return result;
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
        } finally {
            if (owned != null) {
                owned.close();
            }
        }
    }

    /**
     * Calls the configured HTTP/API endpoint and waits for a 2xx response. Redirects are
     * never followed and the URL goes through the same private-address policy as webhooks.
     */
    public HttpResult runHttp(EtlWorkflowNode node, Long nodeRunId,
                              com.qqmu.jync.model.EtlWorkflow workflow,
                              String workflowName, Long runId, String runStatus) {
        if (featureSwitches != null && !featureSwitches.httpEnabled()) {
            throw new IllegalStateException("error.etl.workflow.http.disabled");
        }
        String method = EtlWorkflowService.normalizeHttpMethod(node.getHttpMethod());
        if (!EtlWorkflowService.isAllowedHttpMethod(method)) {
            throw new IllegalStateException("error.etl.workflow.http.method");
        }
        String rawUrl = node.getHttpUrl() == null ? "" : node.getHttpUrl().trim();
        if (rawUrl.isEmpty()) {
            throw new IllegalStateException("error.etl.workflow.http.url");
        }
        String url = expand(rawUrl, workflowName, runId, runStatus);
        try {
            URI uri = URI.create(url);
            String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase();
            if (!("http".equals(scheme) || "https".equals(scheme)) || uri.getHost() == null) {
                throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("error.etl.workflow.http.url");
        }
        if (alertConfig != null) {
            alertConfig.validateWebhookUrl(url);
        }
        List<String[]> headers = parseHeaders(node, workflowName, runId, runStatus);
        String rawBody = node.getHttpBody() == null ? ""
                : expand(node.getHttpBody(), workflowName, runId, runStatus);
        long startedAt = System.nanoTime();
        HttpRequest request;
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url));
            for (String[] header : headers) {
                builder.header(header[0], header[1]);
            }
            if (httpTimeoutSeconds > 0) {
                builder.timeout(Duration.ofSeconds(httpTimeoutSeconds));
            }
            HttpRequest.BodyPublisher publisher =
                    rawBody.isEmpty() || "GET".equals(method)
                            ? HttpRequest.BodyPublishers.noBody()
                            : HttpRequest.BodyPublishers.ofString(rawBody);
            builder.method(method, publisher);
            request = builder.build();
        } catch (IllegalArgumentException e) {
            String detail = e.getMessage() == null ? "" : e.getMessage();
            log.debug("Could not build workflow HTTP request: {}", detail);
            String lower = detail.toLowerCase(java.util.Locale.ROOT);
            if (lower.contains("restricted header name")) {
                throw new IllegalStateException("error.etl.workflow.http.restrictedHeader");
            }
            throw new IllegalStateException(detail.isBlank()
                    ? "error.etl.workflow.http.requestInvalid"
                    : "error.etl.workflow.http.requestInvalid:"
                            + detail.replaceAll("[\\r\\n]+", " ").trim());
        }
        // The response body is never consumed, so discard it instead of buffering an
        // arbitrarily large reply in memory.
        CompletableFuture<HttpResponse<Void>> future =
                HTTP.sendAsync(request, HttpResponse.BodyHandlers.discarding());
        if (nodeRunId != null) {
            runningHttp.put(nodeRunId, future);
        }
        try {
            HttpResponse<Void> response = future.get(
                    httpTimeoutSeconds > 0 ? httpTimeoutSeconds + 5L : 60L,
                    TimeUnit.SECONDS);
            long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IllegalStateException("error.etl.workflow.http.failed:HTTP "
                        + response.statusCode());
            }
            log.info("Workflow HTTP call succeeded: workflow={} nodeRun={} node={} method={} "
                    + "status={} elapsedMs={}", workflow == null ? null : workflow.getId(),
                    nodeRunId, node.getNodeName(), method, response.statusCode(), elapsedMs);
            return new HttpResult(response.statusCode(), elapsedMs);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new IllegalStateException("error.etl.workflow.http.timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            throw new IllegalStateException("error.etl.workflow.http.failed:interrupted");
        } catch (java.util.concurrent.CancellationException e) {
            throw new IllegalStateException("error.etl.workflow.canceled");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof java.util.concurrent.CancellationException) {
                throw new IllegalStateException("error.etl.workflow.canceled");
            }
            String detail = cause.getMessage() == null
                    ? cause.getClass().getSimpleName() : cause.getMessage();
            if (detail.startsWith("error.")) {
                throw new IllegalStateException(detail.split(":", 2)[0]);
            }
            String lower = detail.toLowerCase(java.util.Locale.ROOT);
            log.debug("Workflow HTTP call failed: {}", cause.toString());
            if (cause instanceof java.net.http.HttpTimeoutException
                    || cause instanceof java.net.SocketTimeoutException) {
                throw new IllegalStateException("error.etl.workflow.http.timeout");
            }
            if (cause instanceof java.net.UnknownHostException) {
                throw new IllegalStateException("error.etl.workflow.http.dnsFailed");
            }
            if (cause instanceof javax.net.ssl.SSLException) {
                throw new IllegalStateException("error.etl.workflow.http.tlsFailed");
            }
            if (cause instanceof java.net.ConnectException) {
                throw new IllegalStateException("error.etl.workflow.http.connectFailed");
            }
            if (cause instanceof java.io.IOException
                    && (lower.contains("eof") || lower.contains("closed")
                        || lower.contains("unexpected end") || lower.contains("reset"))) {
                throw new IllegalStateException("error.etl.workflow.http.disconnected");
            }
            throw new IllegalStateException("error.etl.workflow.http.failed:"
                    + detail.replaceAll("[\\r\\n]+", " ").trim());
        } finally {
            if (nodeRunId != null) {
                runningHttp.remove(nodeRunId);
            }
        }
    }

    private List<String[]> parseHeaders(EtlWorkflowNode node, String workflowName,
                                        Long runId, String runStatus) {
        List<String[]> out = new ArrayList<>();
        String enc = node.getHttpHeadersEnc();
        if (enc == null || enc.isBlank()) {
            return out;
        }
        String plain;
        try {
            plain = crypto.decrypt(enc);
        } catch (RuntimeException e) {
            throw new IllegalStateException("error.etl.workflow.http.headersUndecryptable");
        }
        for (String raw : plain.split("\\R")) {
            String line = raw.trim();
            if (line.isEmpty()) {
                continue;
            }
            int colon = line.indexOf(':');
            if (colon <= 0 || colon == line.length() - 1) {
                throw new IllegalStateException("error.etl.workflow.http.headersInvalid");
            }
            // Expand each part separately and reject line breaks afterwards: a workflow
            // name containing a newline must not be able to inject extra header lines.
            String name = expand(line.substring(0, colon).trim(),
                    workflowName, runId, runStatus);
            String value = expand(line.substring(colon + 1).trim(),
                    workflowName, runId, runStatus);
            if (!name.matches("[A-Za-z0-9!#$%&'*+.^_`|~-]+")
                    || value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
                throw new IllegalStateException("error.etl.workflow.http.headersInvalid");
            }
            out.add(new String[] {name, value});
        }
        return out;
    }

    /** Cancels a running HTTP node future. */
    public boolean cancelHttp(Long nodeRunId) {
        CompletableFuture<?> future = nodeRunId == null ? null : runningHttp.get(nodeRunId);
        if (future == null) {
            return false;
        }
        future.cancel(true);
        return true;
    }

    private static String expand(String template, String workflowName, Long runId,
                                 String runStatus) {
        return expandTemplate(template, workflowName, runId, runStatus);
    }

    /**
     * Replaces the three workflow placeholders in one pass. Sequential {@code replace}
     * calls would re-scan a substituted workflow name, so a name containing literal
     * {@code ${run}} would silently turn into the run id in URLs/headers/messages.
     */
    static String expandTemplate(String template, String workflowName, Long runId,
                                 String runStatus) {
        String text = template == null ? "" : template;
        Matcher matcher = TEMPLATE_VARIABLE.matcher(text);
        StringBuilder out = new StringBuilder(text.length());
        while (matcher.find()) {
            String value = switch (matcher.group(1)) {
                case "workflow" -> workflowName == null ? "" : workflowName;
                case "run" -> runId == null ? "" : String.valueOf(runId);
                case "status" -> runStatus == null ? "" : runStatus;
                default -> matcher.group();
            };
            matcher.appendReplacement(out, Matcher.quoteReplacement(value));
        }
        matcher.appendTail(out);
        return out.toString();
    }

    private static final Pattern TEMPLATE_VARIABLE =
            Pattern.compile("\\$\\{(workflow|run|status)\\}");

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
        // Use the per-call verdict: lastDelivery() is a JVM-wide slot shared with ordinary
        // alerts and other concurrent workflow nodes, so a concurrent delivery could
        // attribute its result (or a missing reason) to this node.
        AlertNotifier.Delivery delivery = alertNotifier.deliverQuiet(url, format, null, text);
        if (delivery == null || !delivery.ok()) {
            // Carry the platform's own reason into the node's error line — the operator
            // reading the run detail is exactly who can fix a keyword/sign/webhook problem.
            String detail = delivery == null ? null : delivery.detail();
            throw new IllegalStateException(detail == null || detail.isBlank()
                    ? "error.etl.workflow.notify.failed"
                    : "error.etl.workflow.notify.failed:" + detail);
        }
    }

    private static String message(String template, String workflowName, Long runId,
                                  String runStatus) {
        return expandTemplate(template, workflowName, runId, runStatus);
    }
}
