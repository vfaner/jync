package com.qqmu.jync.service.etl;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertEmailNotifier;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.alert.SmtpSettings;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.util.CryptoUtil;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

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

    /** Optional email channel for NOTIFY nodes with notifyChannel=EMAIL. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private AlertEmailNotifier emailNotifier;

    /** Node run id -> statement currently executing, for the workflow cancel path. */
    private final Map<Long, Statement> running = new ConcurrentHashMap<>();
    /**
     * Node runs whose SQL was asked to cancel. Checked right before execute and again before
     * commit: some drivers accept {@code Statement.cancel()} before execution starts as a
     * no-op, so without this flag a script could still commit after the cancel was reported
     * as delivered.
     */
    private final java.util.Set<Long> sqlCancelRequested = ConcurrentHashMap.newKeySet();
    /** Node runs inside runScript/runQuery before their statement is registered. */
    private final java.util.Set<Long> activeSqlNodeRuns = ConcurrentHashMap.newKeySet();
    private final Map<Long, CompletableFuture<?>> runningHttp = new ConcurrentHashMap<>();
    /** Node run id -> response body stream being read, so cancel can close it too. */
    private final Map<Long, InputStream> runningBodies = new ConcurrentHashMap<>();
    /** Daemon workers for bounded response-body reads so a slow body can be timed out. */
    private static final ExecutorService BODY_READERS = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "jync-wf-http-body");
        thread.setDaemon(true);
        return thread;
    });

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

    /** What one SCRIPT execution did, for the monitor's per-node detail. */
    public record ScriptResult(int updateCount, long elapsedMs) {
    }

    /** What one HTTP execution did, for the monitor's per-node detail. */
    public record HttpResult(int statusCode, long elapsedMs, Map<String, String> outputVars) {
        public HttpResult(int statusCode, long elapsedMs) {
            this(statusCode, elapsedMs, Map.of());
        }
    }

    /**
     * First row of a QUERY node: the first column value, every result column mapped to a
     * safe variable name, and elapsed time.
     */
    public record QueryResult(String value, Map<String, String> outputVars, long elapsedMs) {
        public QueryResult(String value, long elapsedMs) {
            this(value, Map.of(), elapsedMs);
        }
    }

    private static final ObjectMapper JSON = JsonMapper.builderWithJackson2Defaults().build();
    private static final int HTTP_BODY_LIMIT = 64 * 1024;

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
        if (nodeRunId != null) {
            activeSqlNodeRuns.add(nodeRunId);
        }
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
                boolean cancelRequested = nodeRunId != null
                        && sqlCancelRequested.contains(nodeRunId);
                if (cancelRequested) {
                    throw new IllegalStateException("error.etl.workflow.canceled");
                }
                statement.execute(node.getScriptSql());
                if (nodeRunId != null && sqlCancelRequested.contains(nodeRunId)) {
                    throw new IllegalStateException("error.etl.workflow.canceled");
                }
                int updateCount = sumUpdateCounts(statement);
                if (nodeRunId != null && sqlCancelRequested.contains(nodeRunId)) {
                    throw new IllegalStateException("error.etl.workflow.canceled");
                }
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
                    sqlCancelRequested.remove(nodeRunId);
                }
            }
        } finally {
            if (nodeRunId != null) {
                activeSqlNodeRuns.remove(nodeRunId);
                sqlCancelRequested.remove(nodeRunId);
            }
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
        return runHttp(node, nodeRunId, workflow, baseContext(workflowName, runId, runStatus));
    }

    public HttpResult runHttp(EtlWorkflowNode node, Long nodeRunId,
                              com.qqmu.jync.model.EtlWorkflow workflow,
                              Map<String, String> context) {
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
        String url = expand(rawUrl, context);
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
        List<String[]> headers = parseHeaders(node, context);
        String rawBody = node.getHttpBody() == null ? ""
                : expand(node.getHttpBody(), context);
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
        // Only consume the response body when an assertion/extraction needs it. Most HTTP
        // notifications need no body at all, and discarding it avoids buffering 64 KiB or
        // blocking on a slow response stream when nothing reads it.
        boolean needBody = needsResponseBody(node);
        CompletableFuture<?> future = needBody
                ? HTTP.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream())
                : HTTP.sendAsync(request, HttpResponse.BodyHandlers.discarding());
        if (nodeRunId != null) {
            runningHttp.put(nodeRunId, future);
        }
        try {
            Object rawResponse = future.get(
                    httpTimeoutSeconds > 0 ? httpTimeoutSeconds + 5L : 60L,
                    TimeUnit.SECONDS);
            long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;
            int status;
            String responseBody = "";
            if (needBody) {
                @SuppressWarnings("unchecked")
                HttpResponse<InputStream> response =
                        (HttpResponse<InputStream>) rawResponse;
                status = response.statusCode();
                if (!expectedStatusMatches(status, node.getHttpExpectStatus())) {
                    // The body is not needed for a rejected status; close the stream instead
                    // of reading it (a slow response body must not delay the failure).
                    try (InputStream ignored = response.body()) {
                        // closing only
                    } catch (IOException ignored) {
                        // best effort
                    }
                    throw new IllegalStateException(
                            "error.etl.workflow.http.failed:HTTP " + status);
                }
                try (InputStream in = response.body()) {
                    responseBody = in == null ? ""
                            : readBodyWithTimeout(in, nodeRunId);
                } catch (IOException readFailure) {
                    throw new IllegalStateException("error.etl.workflow.http.disconnected");
                }
            } else {
                @SuppressWarnings("unchecked")
                HttpResponse<Void> response = (HttpResponse<Void>) rawResponse;
                status = response.statusCode();
            }
            if (!expectedStatusMatches(status, node.getHttpExpectStatus())) {
                throw new IllegalStateException("error.etl.workflow.http.failed:HTTP " + status);
            }
            Map<String, String> outputVars = verifyResponse(node, responseBody);
            log.info("Workflow HTTP call succeeded: workflow={} nodeRun={} node={} method={} "
                    + "status={} elapsedMs={}", workflow == null ? null : workflow.getId(),
                    nodeRunId, node.getNodeName(), method, status, elapsedMs);
            return new HttpResult(status, elapsedMs, outputVars);
        } catch (TimeoutException e) {
            future.cancel(true);
            log.warn("Workflow HTTP call timed out: workflow={} nodeRun={} node={} method={}",
                    workflow == null ? null : workflow.getId(), nodeRunId,
                    node.getNodeName(), method);
            throw new IllegalStateException("error.etl.workflow.http.timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            log.warn("Workflow HTTP call interrupted: workflow={} nodeRun={} node={} method={}",
                    workflow == null ? null : workflow.getId(), nodeRunId,
                    node.getNodeName(), method);
            throw new IllegalStateException("error.etl.workflow.http.failed:interrupted");
        } catch (java.util.concurrent.CancellationException e) {
            log.info("Workflow HTTP call canceled: workflow={} nodeRun={} node={} method={}",
                    workflow == null ? null : workflow.getId(), nodeRunId,
                    node.getNodeName(), method);
            throw new IllegalStateException("error.etl.workflow.canceled");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof java.util.concurrent.CancellationException) {
                log.info("Workflow HTTP call canceled: workflow={} nodeRun={} node={} method={}",
                        workflow == null ? null : workflow.getId(), nodeRunId,
                        node.getNodeName(), method);
                throw new IllegalStateException("error.etl.workflow.canceled");
            }
            log.warn("Workflow HTTP call failed: workflow={} nodeRun={} node={} method={} error={}",
                    workflow == null ? null : workflow.getId(), nodeRunId,
                    node.getNodeName(), method, cause.toString());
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
        } catch (RuntimeException e) {
            // Status mismatches, body read failures and response assertions land here.
            log.warn("Workflow HTTP call failed: workflow={} nodeRun={} node={} method={} error={}",
                    workflow == null ? null : workflow.getId(), nodeRunId,
                    node.getNodeName(), method, e.getMessage());
            throw e;
        } finally {
            if (nodeRunId != null) {
                runningHttp.remove(nodeRunId);
            }
        }
    }

    private List<String[]> parseHeaders(EtlWorkflowNode node, Map<String, String> context) {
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
            String name = expand(line.substring(0, colon).trim(), context);
            String value = expand(line.substring(colon + 1).trim(), context);
            if (!name.matches("[A-Za-z0-9!#$%&'*+.^_`|~-]+")
                    || value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
                throw new IllegalStateException("error.etl.workflow.http.headersInvalid");
            }
            out.add(new String[] {name, value});
        }
        return out;
    }

    /** Cancels a running HTTP node request and/or its response-body read. */
    public boolean cancelHttp(Long nodeRunId) {
        if (nodeRunId == null) {
            return false;
        }
        CompletableFuture<?> future = runningHttp.get(nodeRunId);
        InputStream body = runningBodies.get(nodeRunId);
        boolean delivered = false;
        if (future != null && !future.isDone()) {
            future.cancel(true);
            delivered = true;
        }
        if (body != null) {
            closeQuietly(body);
            delivered = true;
        }
        return delivered;
    }

    private static String expand(String template, Map<String, String> context) {
        return expandTemplate(template, context);
    }

    /** Legacy three-variable context, kept for callers/tests that predate the richer map. */
    static Map<String, String> baseContext(String workflowName, Long runId, String runStatus) {
        Map<String, String> context = new HashMap<>();
        context.put("workflow", workflowName == null ? "" : workflowName);
        context.put("run", runId == null ? "" : String.valueOf(runId));
        context.put("status", runStatus == null ? "" : runStatus);
        return context;
    }

    /**
     * Replaces workflow placeholders in one pass. Sequential {@code replace} calls would
     * re-scan a substituted workflow name, so a name containing literal {@code ${run}} would
     * silently turn into the run id in URLs/headers/messages. Unknown placeholders stay
     * verbatim. Supports workflow/run/status/predecessorStatus/node/error/elapsedMs/var.*.
     */
    static String expandTemplate(String template, String workflowName, Long runId,
                                 String runStatus) {
        return expandTemplate(template, baseContext(workflowName, runId, runStatus));
    }

    static String expandTemplate(String template, Map<String, String> context) {
        String text = template == null ? "" : template;
        Matcher matcher = TEMPLATE_VARIABLE.matcher(text);
        StringBuilder out = new StringBuilder(text.length());
        while (matcher.find()) {
            String key = matcher.group(1);
            String value = context == null ? null : context.get(key);
            matcher.appendReplacement(out,
                    Matcher.quoteReplacement(value == null ? matcher.group() : value));
        }
        matcher.appendTail(out);
        return out.toString();
    }

    private static final Pattern TEMPLATE_VARIABLE =
            Pattern.compile("\\$\\{([A-Za-z][A-Za-z0-9_.]*)\\}");

    /** Sends a test request from the editor using the current (unsaved) node fields. */
    public HttpResult runHttpTest(EtlWorkflowNode node, String plainHeaders) {
        String testUrl = node.getHttpUrl() == null ? "" : node.getHttpUrl().trim();
        if (testUrl.length() > 2048) {
            throw new IllegalArgumentException("error.etl.workflow.http.urlTooLong");
        }
        if (node.getHttpBody() != null && node.getHttpBody().length() > 100_000) {
            throw new IllegalArgumentException("error.etl.workflow.http.bodyTooLong");
        }
        if (plainHeaders != null && plainHeaders.length() > 10_000) {
            throw new IllegalArgumentException("error.etl.workflow.http.headersTooLong");
        }
        EtlWorkflowNode copy = new EtlWorkflowNode();
        copy.setHttpMethod(node.getHttpMethod());
        copy.setHttpUrl(node.getHttpUrl());
        copy.setHttpBody(node.getHttpBody());
        copy.setHttpExpectStatus(node.getHttpExpectStatus());
        copy.setHttpExtractName(node.getHttpExtractName());
        copy.setHttpExtractPath(node.getHttpExtractPath());
        copy.setHttpAssertPath(node.getHttpAssertPath());
        copy.setHttpAssertValue(node.getHttpAssertValue());
        if (plainHeaders != null && !plainHeaders.isBlank()) {
            EtlWorkflowService.validateHeaderLines(plainHeaders);
            if (crypto == null) {
                throw new IllegalStateException("error.etl.workflow.http.headersUnavailable");
            }
            copy.setHttpHeadersEnc(crypto.encrypt(plainHeaders.trim()));
        }
        Map<String, String> context = baseContext("workflow", 1L, "SUCCESS");
        context.put("predecessorStatus", "SUCCESS");
        context.put("node", "test");
        context.put("error", "");
        context.put("elapsedMs", "0");
        // The editor's test button has no upstream run; give every referenced var.* a
        // benign sample value (same idea as save-time URL validation) so URLs/bodies such
        // as /orders/${var.orderId} can still be tested before saving.
        addSampleTemplateVariables(context, testUrl);
        addSampleTemplateVariables(context, node.getHttpBody());
        addSampleTemplateVariables(context, plainHeaders);
        return runHttp(copy, null, null, context);
    }

    private static void addSampleTemplateVariables(Map<String, String> context, String template) {
        if (template == null || template.isEmpty()) {
            return;
        }
        Matcher matcher = TEMPLATE_VARIABLE.matcher(template);
        while (matcher.find()) {
            String key = matcher.group(1);
            if (key.startsWith("var.")) {
                context.putIfAbsent(key, "value");
            }
        }
    }

    /** Runs a read-only SELECT/WITH query and returns the first column of its first row. */
    public QueryResult runQuery(EtlWorkflowNode node, Long nodeRunId,
                                com.qqmu.jync.model.EtlWorkflow workflow,
                                EtlConnectionProvider sharedConnections) throws SQLException {
        return runQuery(node, nodeRunId, workflow, sharedConnections, 0);
    }

    /**
     * @param maxTimeoutSeconds optional upper bound from a WAIT_UNTIL node's own deadline;
     *                          0 keeps the global script timeout only
     */
    public QueryResult runQuery(EtlWorkflowNode node, Long nodeRunId,
                                com.qqmu.jync.model.EtlWorkflow workflow,
                                EtlConnectionProvider sharedConnections,
                                int maxTimeoutSeconds) throws SQLException {
        if (featureSwitches != null && !featureSwitches.scriptEnabled()) {
            throw new IllegalStateException("error.etl.workflow.script.disabled");
        }
        DatabaseConfig config = scriptConnection(node);
        requireOwnerMayUse(config, workflow);
        String sql = node.getScriptSql() == null ? "" : node.getScriptSql().trim();
        if (!isReadOnlyQuery(sql, config.effectiveType())) {
            throw new IllegalStateException("error.etl.workflow.query.sql");
        }
        long startedAt = System.nanoTime();
        EtlConnections owned = sharedConnections == null
                ? new EtlConnections(dataSourceManager) : null;
        EtlConnectionProvider provider = sharedConnections != null
                ? sharedConnections : owned;
        if (nodeRunId != null) {
            activeSqlNodeRuns.add(nodeRunId);
        }
        try (Connection connection = provider.open(config);
             Statement statement = connection.createStatement()) {
            int queryTimeout = scriptTimeoutSeconds;
            if (maxTimeoutSeconds > 0) {
                queryTimeout = queryTimeout > 0
                        ? Math.min(queryTimeout, maxTimeoutSeconds) : maxTimeoutSeconds;
            }
            if (queryTimeout > 0) {
                statement.setQueryTimeout(queryTimeout);
            }
            boolean autoCommit = connection.getAutoCommit();
            // Start the transaction before asking for read-only mode: several drivers
            // (PostgreSQL among them) only apply the read-only hint at transaction start
            // and reject or ignore a change made inside an already-started transaction.
            if (autoCommit) {
                connection.setAutoCommit(false);
            }
            boolean readOnlyChanged = false;
            try {
                if (!connection.isReadOnly()) {
                    connection.setReadOnly(true);
                    readOnlyChanged = true;
                }
            } catch (SQLException | RuntimeException ignored) {
                // Some drivers reject read-only mode; the SQL shape check still applies.
            }
            try {
                // Setup that can throw stays inside the try whose finally restores the
                // connection's read-only/auto-commit state and clears the cancel maps.
                statement.setMaxRows(1);
                if (nodeRunId != null) {
                    running.put(nodeRunId, statement);
                }
                if (nodeRunId != null && sqlCancelRequested.contains(nodeRunId)) {
                    throw new IllegalStateException("error.etl.workflow.canceled");
                }
                try (ResultSet rs = statement.executeQuery(sql)) {
                ResultSetMetaData md = rs.getMetaData();
                int columnCount = md.getColumnCount();
                List<String> rawLabels = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    String label = md.getColumnLabel(i);
                    if (label == null || label.isBlank()) {
                        label = md.getColumnName(i);
                    }
                    rawLabels.add(label);
                }
                List<String> names = uniqueQueryVariableNames(rawLabels);
                Map<String, String> vars = new LinkedHashMap<>();
                boolean hasRow = rs.next();
                String firstValue = "";
                for (int i = 1; i <= columnCount; i++) {
                    String text = hasRow ? rs.getString(i) : null;
                    if (text == null) {
                        text = "";
                    }
                    if (i == 1) {
                        firstValue = text;
                    }
                    if (i - 1 < names.size()) {
                        vars.put(names.get(i - 1), text);
                    }
                }
                connection.commit();
                QueryResult result = new QueryResult(firstValue, vars,
                        (System.nanoTime() - startedAt) / 1_000_000L);
                log.info("Workflow query executed: workflow={} nodeRun={} node={} "
                        + "connection={} columns={} elapsedMs={}",
                        workflow == null ? null : workflow.getId(), nodeRunId,
                        node.getNodeName(), config.getName(), vars.size(), result.elapsedMs());
                return result;
                }
            } catch (SQLException | RuntimeException e) {
                try {
                    connection.rollback();
                } catch (SQLException rollback) {
                    e.addSuppressed(rollback);
                }
                throw e;
            } finally {
                if (readOnlyChanged) {
                    try {
                        connection.setReadOnly(false);
                    } catch (SQLException | RuntimeException ignored) {
                        // The pool resets/evicts a connection whose state cannot be reset.
                    }
                }
                if (autoCommit) {
                    try {
                        connection.setAutoCommit(true);
                    } catch (SQLException ignored) {
                        // Pool discards a connection whose session state cannot be reset.
                    }
                }
                if (nodeRunId != null) {
                    running.remove(nodeRunId);
                    sqlCancelRequested.remove(nodeRunId);
                }
            }
        } finally {
            if (nodeRunId != null) {
                activeSqlNodeRuns.remove(nodeRunId);
                sqlCancelRequested.remove(nodeRunId);
            }
            if (owned != null) {
                owned.close();
            }
        }
    }

    /**
     * Converts SQL result labels into safe workflow variable names. Invalid characters
     * become underscores, a leading digit gets a prefix, blank labels become col_N, and
     * case-only duplicate labels receive _2/_3 suffixes so a query with "status, STATUS"
     * does not overwrite itself.
     */
    static List<String> uniqueQueryVariableNames(List<String> labels) {
        List<String> out = new ArrayList<>();
        java.util.Set<String> used = new java.util.HashSet<>();
        int index = 0;
        for (String raw : labels == null ? List.<String>of() : labels) {
            index++;
            String base = sanitizeQueryVariableName(raw, index);
            String candidate = base;
            int suffix = 2;
            while (!used.add(candidate.toLowerCase(Locale.ROOT))) {
                String tail = "_" + suffix++;
                String stem = base.length() + tail.length() > 64
                        ? base.substring(0, 64 - tail.length()) : base;
                candidate = stem + tail;
            }
            out.add(candidate);
        }
        return out;
    }

    static String sanitizeQueryVariableName(String raw, int index) {
        String text = raw == null ? "" : raw.trim();
        if (text.isEmpty()) {
            return "col_" + index;
        }
        StringBuilder name = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            name.append((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9') || c == '_' ? c : '_');
        }
        String result = name.toString();
        if (result.isEmpty()) {
            return "col_" + index;
        }
        if (Character.isDigit(result.charAt(0))) {
            result = "_" + result;
        }
        if (result.length() > 64) {
            result = result.substring(0, 64);
        }
        return result;
    }

    /** Index of a semicolon outside quotes, identifiers and comments, or -1. */
    static int statementSeparator(String sql) {
        return statementSeparator(sql, false);
    }

    static int statementSeparator(String sql, boolean backslashEscapes) {
        char quote = 0;
        boolean lineComment = false;
        boolean blockComment = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (lineComment) {
                if (c == '\n' || c == '\r') lineComment = false;
                continue;
            }
            if (blockComment) {
                if (c == '*' && i + 1 < sql.length() && sql.charAt(i + 1) == '/') {
                    blockComment = false;
                    i++;
                }
                continue;
            }
            if (quote != 0) {
                if (c == quote) {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                        i++;
                    } else {
                        quote = 0;
                    }
                } else if (backslashEscapes && c == '\\' && quote != '`'
                        && i + 1 < sql.length()) {
                    i++;
                }
                continue;
            }
            if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
                lineComment = true;
                i++;
                continue;
            }
            if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*') {
                blockComment = true;
                i++;
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                quote = c;
                continue;
            }
            if (c == '[') {
                i++;
                while (i < sql.length()) {
                    if (sql.charAt(i) == ']') {
                        if (i + 1 < sql.length() && sql.charAt(i + 1) == ']') {
                            i += 2;
                        } else {
                            break;
                        }
                    } else {
                        i++;
                    }
                }
                continue;
            }
            if (c == '$') {
                // PostgreSQL dollar quote: $$...$$ or $tag$...$tag$.
                int tagEnd = i + 1;
                while (tagEnd < sql.length() && (Character.isLetterOrDigit(sql.charAt(tagEnd))
                        || sql.charAt(tagEnd) == '_')) {
                    tagEnd++;
                }
                if (tagEnd < sql.length() && sql.charAt(tagEnd) == '$'
                        && (tagEnd == i + 1 || !Character.isDigit(sql.charAt(i + 1)))) {
                    String tag = sql.substring(i, tagEnd + 1);
                    int close = sql.indexOf(tag, tagEnd + 1);
                    if (close >= 0) {
                        i = close + tag.length() - 1;
                        continue;
                    }
                }
            }
            if (c == ';') {
                return i;
            }
        }
        return -1;
    }

    public static boolean isReadOnlyQuery(String sql) {
        return isReadOnlyQuery(sql, null);
    }

    /**
     * @param dialect target connection product; drives backslash-escape handling because
     *                PostgreSQL (standard_conforming_strings=on) and most non-MySQL
     *                products treat a backslash inside a string as an ordinary character,
     *                while MySQL-family products let it escape the closing quote
     */
    public static boolean isReadOnlyQuery(String sql, DatabaseType dialect) {
        boolean backslashEscapes = dialect != null
                && dialect.getFamily() == DatabaseType.DialectFamily.MYSQL;
        String normalized = sql == null ? "" : sql.trim();
        while (normalized.startsWith("--") || normalized.startsWith("/*")) {
            if (normalized.startsWith("--")) {
                int nl = normalized.indexOf('\n');
                normalized = nl < 0 ? "" : normalized.substring(nl + 1).trim();
            } else if (normalized.startsWith("/*!") || normalized.regionMatches(
                    true, 0, "/*M!", 0, 4)) {
                // MySQL/MariaDB executable comments run their body as SQL; do not discard
                // them as ordinary comments before the read-only shape check.
                break;
            } else {
                int end = normalized.indexOf("*/");
                normalized = end < 0 ? "" : normalized.substring(end + 2).trim();
            }
        }
        String body = normalized;
        int sep = statementSeparator(body, backslashEscapes);
        if (sep >= 0) {
            String tail = body.substring(sep + 1).trim();
            if (!tail.isEmpty()) {
                // One statement only: "SELECT 1; DELETE ..." must never pass as a query.
                return false;
            }
            body = body.substring(0, sep).trim();
        }
        String lower = body.toLowerCase(Locale.ROOT);
        boolean select = lower.startsWith("select")
                && (lower.length() == 6 || !Character.isLetterOrDigit(lower.charAt(6)));
        boolean with = lower.startsWith("with")
                && (lower.length() == 4 || !Character.isLetterOrDigit(lower.charAt(4)));
        if (!select && !with) {
            return false;
        }
        if (containsExecutableComment(body, backslashEscapes)) {
            // MySQL/MariaDB run /*!...*/ and /*M!...*/ contents as SQL; a "read-only" node
            // must not smuggle INTO OUTFILE, a second statement or a write through them.
            return false;
        }
        // SELECT ... INTO creates a table or writes a file on several databases; WITH can
        // wrap INSERT / UPDATE / DELETE / MERGE on PostgreSQL, SQL Server and MySQL. The
        // connection read-only hint is not enforced by every driver, so shape-check these
        // write forms before execution as well.
        if (containsKeywordOutsideLiterals(body, QUERY_FORBIDDEN_KEYWORDS, backslashEscapes)) {
            return false;
        }
        return !with || !containsKeywordOutsideLiterals(
                body, CTE_WRITE_KEYWORDS, backslashEscapes);
    }

    /** SELECT ... INTO creates a table or writes a file; reject it for query nodes. */
    private static final Set<String> QUERY_FORBIDDEN_KEYWORDS = Set.of("INTO");
    /** Data-modifying statements a WITH clause can wrap on PostgreSQL/SQL Server/MySQL. */
    private static final Set<String> CTE_WRITE_KEYWORDS =
            Set.of("INSERT", "UPDATE", "DELETE", "MERGE");

    /** Lexes quotes/comments and reports a MySQL/MariaDB executable comment outside literals. */
    static boolean containsExecutableComment(String sql) {
        return containsExecutableComment(sql, false);
    }

    static boolean containsExecutableComment(String sql, boolean backslashEscapes) {
        int n = sql.length();
        for (int i = 0; i < n; ) {
            char c = sql.charAt(i);
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                i += 2;
                while (i < n && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
                    i++;
                }
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                if (i + 2 < n && sql.charAt(i + 2) == '!'
                        || i + 4 <= n && sql.regionMatches(true, i + 2, "M!", 0, 2)) {
                    return true;
                }
                int end = sql.indexOf("*/", i + 2);
                i = end < 0 ? n : end + 2;
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                char quote = c;
                i++;
                while (i < n) {
                    if (sql.charAt(i) == quote) {
                        if (i + 1 < n && sql.charAt(i + 1) == quote) {
                            i += 2;
                        } else {
                            i++;
                            break;
                        }
                    } else if (backslashEscapes && sql.charAt(i) == '\\'
                            && quote != '`' && i + 1 < n) {
                        i += 2;
                    } else {
                        i++;
                    }
                }
                continue;
            }
            i++;
        }
        return false;
    }

    /**
     * Whether one of {@code keywords} appears as a whole SQL word outside string/identifier
     * quotes and comments. Used only to reject write-shaped read-only queries, so keywords
     * inside literals, quoted identifiers and comments do not false-positive.
     */
    static boolean containsKeywordOutsideLiterals(String sql, Set<String> keywords) {
        return containsKeywordOutsideLiterals(sql, keywords, false);
    }

    static boolean containsKeywordOutsideLiterals(String sql, Set<String> keywords,
                                                  boolean backslashEscapes) {
        return containsKeywordOutsideLiterals(sql, keywords, backslashEscapes, 0);
    }

    private static boolean containsKeywordOutsideLiterals(String sql, Set<String> keywords,
                                                          boolean backslashEscapes, int depth) {
        int n = sql.length();
        for (int i = 0; i < n; ) {
            char c = sql.charAt(i);
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                i += 2;
                while (i < n && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
                    i++;
                }
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int bodyStart = i + 2;
                boolean executable = bodyStart < n && sql.charAt(bodyStart) == '!'
                        || (bodyStart + 1 < n && sql.regionMatches(true, bodyStart, "M!", 0, 2));
                int end = sql.indexOf("*/", bodyStart);
                if (end < 0) {
                    i = n;
                    continue;
                }
                if (executable) {
                    if (depth >= 16) {
                        return true;
                    }
                    // MySQL/MariaDB executable comments run their content as SQL.
                    if (containsKeywordOutsideLiterals(sql.substring(bodyStart, end), keywords,
                            backslashEscapes, depth + 1)) {
                        return true;
                    }
                }
                i = end + 2;
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                char quote = c;
                i++;
                while (i < n) {
                    if (sql.charAt(i) == quote) {
                        if (i + 1 < n && sql.charAt(i + 1) == quote) {
                            i += 2;
                        } else {
                            i++;
                            break;
                        }
                    } else if (backslashEscapes && sql.charAt(i) == '\\'
                            && quote != '`' && i + 1 < n) {
                        i += 2;
                    } else {
                        i++;
                    }
                }
                continue;
            }
            if (c == '[') {
                // SQL Server delimited identifier: [name]]with]]brackets].
                i++;
                while (i < n) {
                    if (sql.charAt(i) == ']') {
                        if (i + 1 < n && sql.charAt(i + 1) == ']') {
                            i += 2;
                        } else {
                            i++;
                            break;
                        }
                    } else {
                        i++;
                    }
                }
                continue;
            }
            if (c == '$') {
                // PostgreSQL dollar-quoted string: $$...$$ or $tag$...$tag$.
                int tagEnd = i + 1;
                while (tagEnd < n && (Character.isLetterOrDigit(sql.charAt(tagEnd))
                        || sql.charAt(tagEnd) == '_')) {
                    tagEnd++;
                }
                if (tagEnd < n && sql.charAt(tagEnd) == '$'
                        && (tagEnd == i + 1 || !Character.isDigit(sql.charAt(i + 1)))) {
                    String tag = sql.substring(i, tagEnd + 1);
                    int close = sql.indexOf(tag, tagEnd + 1);
                    if (close >= 0) {
                        i = close + tag.length();
                        continue;
                    }
                }
            }
            if (Character.isLetter(c) || c == '_') {
                int start = i++;
                while (i < n && (Character.isLetterOrDigit(sql.charAt(i))
                        || sql.charAt(i) == '_' || sql.charAt(i) == '$')) {
                    i++;
                }
                if (keywords.contains(sql.substring(start, i)
                        .toUpperCase(Locale.ROOT))) {
                    return true;
                }
                continue;
            }
            i++;
        }
        return false;
    }

    private static boolean needsResponseBody(EtlWorkflowNode node) {
        String extractName = trimToNull(node.getHttpExtractName());
        String extractPath = trimToNull(node.getHttpExtractPath());
        return (extractName != null && extractPath != null)
                || trimToNull(node.getHttpAssertPath()) != null;
    }

    /** Extracts/asserts response fields; throws with an i18n key on a broken expectation. */
    private Map<String, String> verifyResponse(EtlWorkflowNode node, String body) {
        String extractName = trimToNull(node.getHttpExtractName());
        String extractPath = trimToNull(node.getHttpExtractPath());
        String assertPath = trimToNull(node.getHttpAssertPath());
        Map<String, String> vars = new HashMap<>();
        if ((extractName == null) != (extractPath == null)) {
            throw new IllegalStateException("error.etl.workflow.http.extractInvalid");
        }
        boolean needJson = (extractName != null && extractPath != null)
                || assertPath != null;
        if (!needJson) {
            return vars;
        }
        JsonNode root;
        try {
            root = JSON.readTree(body == null || body.isBlank() ? "null" : body);
        } catch (RuntimeException e) {
            throw new IllegalStateException("error.etl.workflow.http.responseNotJson");
        }
        if (extractName != null) {
            JsonNode value = jsonPath(root, extractPath);
            if (value == null) {
                throw new IllegalStateException("error.etl.workflow.http.extractMissing:"
                        + extractPath);
            }
            vars.put(extractName, nodeText(value));
        }
        if (assertPath != null) {
            JsonNode value = jsonPath(root, assertPath);
            if (value == null) {
                throw new IllegalStateException("error.etl.workflow.http.assertMissing:"
                        + assertPath);
            }
            String expected = node.getHttpAssertValue() == null ? "" : node.getHttpAssertValue();
            String actual = nodeText(value);
            if (!expected.isEmpty() && !expected.equals(actual)) {
                String shortActual = actual.length() > 80 ? actual.substring(0, 80) + "…" : actual;
                throw new IllegalStateException("error.etl.workflow.http.assertFailed:"
                        + expected + " / " + shortActual);
            }
        }
        return vars;
    }

    private static JsonNode jsonPath(JsonNode root, String path) {
        if (root == null || path == null || path.isBlank()) {
            return null;
        }
        String clean = path.trim();
        if (clean.startsWith("$.")) {
            clean = clean.substring(2);
        } else if (clean.startsWith("$")) {
            clean = clean.substring(1);
        }
        JsonNode current = root;
        for (String part : clean.split("\\.")) {
            if (part.isEmpty()) {
                continue;
            }
            if (current == null || current.isMissingNode() || current.isNull()) {
                return null;
            }
            if (current.isArray() && part.matches("\\d+")) {
                current = current.get(Integer.parseInt(part));
            } else {
                current = current.path(part);
            }
            if (current == null || current.isMissingNode()) {
                return null;
            }
        }
        return current;
    }

    private static String nodeText(JsonNode node) {
        if (node == null || node.isNull()) {
            return "";
        }
        if (node.isString()) {
            return node.asString("");
        }
        if (node.isValueNode()) {
            return node.asString(node.toString());
        }
        return node.toString();
    }

    private static boolean expectedStatusMatches(int status, String expected) {
        if (expected == null || expected.isBlank()) {
            return status >= 200 && status < 300;
        }
        for (String part : expected.split(",")) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            try {
                if (Integer.parseInt(trimmed) == status) {
                    return true;
                }
            } catch (NumberFormatException e) {
                throw new IllegalStateException("error.etl.workflow.http.statusInvalid");
            }
        }
        return false;
    }

    private static String readBounded(InputStream in, int limit) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[4096];
        int remaining = limit;
        while (remaining > 0) {
            int read = in.read(buffer, 0, Math.min(buffer.length, remaining));
            if (read < 0) {
                break;
            }
            out.write(buffer, 0, read);
            remaining -= read;
        }
        return out.toString(java.nio.charset.StandardCharsets.UTF_8);
    }

    /**
     * Reads the bounded body on a daemon worker so the request timeout also covers a server
     * that sends headers and then stalls the body. Cancel closes the stream to unblock it.
     */
    private String readBodyWithTimeout(InputStream in, Long nodeRunId) {
        if (nodeRunId != null) {
            runningBodies.put(nodeRunId, in);
        }
        long timeoutMs = httpTimeoutSeconds > 0 ? httpTimeoutSeconds * 1000L : 60_000L;
        CompletableFuture<String> bodyFuture = CompletableFuture.supplyAsync(() -> {
            try {
                return readBounded(in, HTTP_BODY_LIMIT);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }, BODY_READERS);
        try {
            return bodyFuture.get(Math.max(1L, timeoutMs), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            bodyFuture.cancel(true);
            closeQuietly(in);
            throw new IllegalStateException("error.etl.workflow.http.timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            bodyFuture.cancel(true);
            closeQuietly(in);
            throw new IllegalStateException("error.etl.workflow.http.failed:interrupted");
        } catch (java.util.concurrent.CancellationException e) {
            throw new IllegalStateException("error.etl.workflow.canceled");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof java.io.UncheckedIOException && cause.getCause() != null) {
                cause = cause.getCause();
            }
            if (cause instanceof RuntimeException
                    && !(cause instanceof java.io.UncheckedIOException)) {
                throw (RuntimeException) cause;
            }
            throw new IllegalStateException("error.etl.workflow.http.disconnected");
        } finally {
            if (nodeRunId != null) {
                runningBodies.remove(nodeRunId, in);
            }
        }
    }

    private static void closeQuietly(InputStream in) {
        try {
            in.close();
        } catch (IOException ignored) {
            // Closing is only used to cancel/unblock a reader.
        }
    }

    private static String trimToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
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
        if (nodeRunId == null) {
            return false;
        }
        // Remember the intent even while the node is still opening its connection or
        // registering its statement. The coordinator retries until it sees the node
        // finish; without this marker a cancel during setup could be lost and the script
        // would still execute and commit afterwards.
        if (activeSqlNodeRuns.contains(nodeRunId)) {
            sqlCancelRequested.add(nodeRunId);
        }
        Statement statement = running.get(nodeRunId);
        if (statement == null) {
            return false;
        }
        sqlCancelRequested.add(nodeRunId);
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
     * off it. A custom URL defaults to the generic envelope under AUTO; an explicit format
     * still selects a chat-platform payload.
     */
    public void runNotify(EtlWorkflowNode node, String workflowName, Long runId,
                          String runStatus) {
        runNotify(node, baseContext(workflowName, runId, runStatus));
    }

    public void runNotify(EtlWorkflowNode node, Map<String, String> context) {
        String text = message(node.getNotifyMessage(), context);
        if ("EMAIL".equalsIgnoreCase(node.getNotifyChannel())) {
            sendEmailNotify(node, context, text);
            return;
        }
        String url;
        AlertWebhookFormat format;
        String own = node.getNotifyWebhookUrlEnc();
        boolean custom = own != null && !own.isBlank();
        AlertWebhookFormat configured = null;
        String signSecret = null;
        if (custom) {
            if (crypto == null) {
                throw new IllegalStateException("error.etl.workflow.notify.webhookUnavailable");
            }
            try {
                url = crypto.decrypt(own);
            } catch (RuntimeException e) {
                // The crypto key changed after the node was saved; the URL is unreadable.
                throw new IllegalStateException("error.etl.workflow.notify.urlUndecryptable");
            }
            // Re-apply the current allow-private policy on every run, like HTTP nodes do:
            // a stored override must not keep posting to an internal address after an
            // administrator disabled private webhooks.
            if (alertConfig != null) {
                alertConfig.validateWebhookUrl(url);
            }
        } else {
            if (alertConfig == null) {
                throw new IllegalStateException("error.etl.workflow.notify.channel");
            }
            AlertConfigService.Snapshot snapshot = alertConfig.snapshot();
            url = snapshot.webhookUrlOrNull();
            if (url == null) {
                throw new IllegalStateException("error.etl.workflow.notify.channel");
            }
            configured = snapshot.config().getFormat();
            signSecret = snapshot.webhookSignSecretOrNull();
        }
        format = notifyFormat(node.getNotifyFormat(), custom, configured);
        // Use the per-call verdict: lastDelivery() is a JVM-wide slot shared with ordinary
        // alerts and other concurrent workflow nodes, so a concurrent delivery could
        // attribute its result (or a missing reason) to this node.
        AlertNotifier.Delivery delivery = alertNotifier.deliverQuiet(url, format,
                signSecret, text);
        if (delivery == null || !delivery.ok()) {
            // Carry the platform's own reason into the node's error line — the operator
            // reading the run detail is exactly who can fix a keyword/sign/webhook problem.
            String detail = delivery == null ? null : delivery.detail();
            throw new IllegalStateException(detail == null || detail.isBlank()
                    ? "error.etl.workflow.notify.failed"
                    : "error.etl.workflow.notify.failed:" + detail);
        }
    }

    private void sendEmailNotify(EtlWorkflowNode node, Map<String, String> context, String text) {
        if (alertConfig == null || emailNotifier == null) {
            throw new IllegalStateException("error.etl.workflow.notify.emailUnavailable");
        }
        SmtpSettings settings;
        try {
            settings = alertConfig.snapshot().emailSettingsOrNull();
        } catch (RuntimeException e) {
            throw new IllegalStateException("error.etl.workflow.notify.emailUnavailable");
        }
        if (settings == null) {
            throw new IllegalStateException("error.etl.workflow.notify.emailChannel");
        }
        String subject = emailSubject(text, context);
        AlertEmailNotifier.Delivery delivery;
        try {
            delivery = emailNotifier.deliverQuiet(settings, subject, text);
        } catch (RuntimeException e) {
            delivery = null;
        }
        if (delivery == null || !delivery.ok()) {
            String detail = delivery == null ? null : delivery.detail();
            throw new IllegalStateException(detail == null || detail.isBlank()
                    ? "error.etl.workflow.notify.emailFailed"
                    : "error.etl.workflow.notify.emailFailed:" + detail);
        }
    }

    private static String emailSubject(String text, Map<String, String> context) {
        String source = text == null ? "" : text.trim();
        int newline = source.indexOf('\n');
        String first = newline >= 0 ? source.substring(0, newline).trim() : source;
        // Header-safe subject line: strip CR/LF even when the template/error text carried them.
        first = first.replaceAll("[\\r\\n]+", " ");
        if (first.isEmpty()) {
            String wf = context == null ? null : context.get("workflow");
            first = wf == null || wf.isBlank() ? "Jync workflow notification"
                    : wf + " notification";
        }
        return first.length() > 120 ? first.substring(0, 120) : first;
    }

    private static String message(String template, Map<String, String> context) {
        return expandTemplate(template, context);
    }

    /** Resolves the node's notify format; AUTO means generic for a custom URL else alert config. */
    static AlertWebhookFormat notifyFormat(String raw, boolean custom,
                                           AlertWebhookFormat configured) {
        if (raw == null || raw.isBlank() || "AUTO".equalsIgnoreCase(raw.trim())) {
            return custom ? AlertWebhookFormat.GENERIC
                    : (configured == null ? AlertWebhookFormat.GENERIC : configured);
        }
        try {
            return AlertWebhookFormat.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("error.etl.workflow.notify.format");
        }
    }
}
