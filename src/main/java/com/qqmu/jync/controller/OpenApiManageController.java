package com.qqmu.jync.controller;

import java.security.SecureRandom;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.ApiWebhook;
import com.qqmu.jync.repository.ApiWebhookRepository;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.ApiTokenService;
import com.qqmu.jync.service.openapi.OpenApiCatalog;
import com.qqmu.jync.service.openapi.OpenApiWebhookDispatcher;
import com.qqmu.jync.util.CryptoUtil;

/**
 * The admin face of the Open API: bearer tokens, webhook subscriptions and the endpoint
 * documentation (page plus a downloadable OpenAPI document generated from the same catalog
 * the page renders, so the two can never drift).
 */
@Controller
@RequestMapping("/system/open-api")
public class OpenApiManageController {

    private final ApiTokenService tokens;
    private final ApiWebhookRepository webhooks;

    @org.springframework.beans.factory.annotation.Value("${alert.webhook.allow-private:false}")
    private boolean allowPrivateWebhook;
    private final CryptoUtil crypto;
    private final OpenApiWebhookDispatcher dispatcher;
    private final MessageSource messages;
    private final SecureRandom random = new SecureRandom();

    public OpenApiManageController(ApiTokenService tokens, ApiWebhookRepository webhooks,
                                   CryptoUtil crypto, OpenApiWebhookDispatcher dispatcher,
                                   MessageSource messages) {
        this.tokens = tokens;
        this.webhooks = webhooks;
        this.crypto = crypto;
        this.dispatcher = dispatcher;
        this.messages = messages;
    }

    @GetMapping("/tokens")
    public String tokenPage(Model model) {
        model.addAttribute("apiTokens", tokens.findAll());
        model.addAttribute("allScopes", ApiTokenService.ALL_SCOPES);
        return "open-api-tokens";
    }

    @PostMapping("/tokens/create")
    public String createToken(@RequestParam String name,
                              @RequestParam(required = false) List<String> scopes,
                              @RequestParam(required = false) Integer expiresDays,
                              @RequestParam(required = false) String description,
                              RedirectAttributes flash) {
        try {
            if (expiresDays != null && expiresDays > 36500) {
                throw new IllegalArgumentException("error.openapi.token.expiresTooLong");
            }
            Instant expires = expiresDays == null || expiresDays <= 0
                    ? null : Instant.now().plus(expiresDays, ChronoUnit.DAYS);
            ApiTokenService.Issued issued = tokens.create(name, scopes, expires,
                    description, AccessGuard.current());
            flash.addFlashAttribute("openApiSecret", issued.plaintext());
            flash.addFlashAttribute("message", "msg.openapi.token.created");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/system/open-api/tokens";
    }

    @PostMapping("/tokens/{id}/revoke")
    public String revokeToken(@PathVariable Long id, RedirectAttributes flash) {
        try {
            tokens.revoke(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.openapi.token.revoked");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/system/open-api/tokens";
    }

    @PostMapping("/tokens/{id}/delete")
    public String deleteToken(@PathVariable Long id, RedirectAttributes flash) {
        try {
            tokens.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.openapi.token.deleted");
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/system/open-api/tokens";
    }

    @GetMapping("/webhooks")
    public String webhookPage(Model model) {
        List<ApiWebhook> hooks = webhooks.findAllByOrderByIdDesc();
        model.addAttribute("webhooks", hooks);
        model.addAttribute("eventTypes", OpenApiCatalog.WEBHOOK_EVENTS);
        java.util.Map<Long, String> errors = new java.util.LinkedHashMap<>();
        java.util.Locale locale = LocaleContextHolder.getLocale();
        for (ApiWebhook hook : hooks) {
            String error = hook.getLastError();
            if (error == null) {
                continue;
            }
            if (error.startsWith("error.openapi.webhook.failed:")) {
                String detail = error.substring("error.openapi.webhook.failed:".length());
                String label = messages.getMessage("error.openapi.webhook.failed", null,
                        "error.openapi.webhook.failed", locale);
                errors.put(hook.getId(), label + ": " + detail);
            } else {
                String localized = messages.getMessage(error, null, error, locale);
                errors.put(hook.getId(), localized);
            }
        }
        model.addAttribute("webhookErrors", errors);
        return "open-api-webhooks";
    }

    @PostMapping("/webhooks/create")
    public String createWebhook(@RequestParam String url,
                                @RequestParam(required = false) List<String> events,
                                RedirectAttributes flash) {
        String cleanUrl = url == null ? "" : url.trim();
        if (!cleanUrl.startsWith("http://") && !cleanUrl.startsWith("https://")) {
            flash.addFlashAttribute("error", "error.openapi.webhook.url");
            return "redirect:/system/open-api/webhooks";
        }
        if (cleanUrl.length() > 512) {
            flash.addFlashAttribute("error", "error.openapi.webhook.urlTooLong");
            return "redirect:/system/open-api/webhooks";
        }
        // SSRF guard, same policy as alert webhooks: an admin-created endpoint must not be
        // able to point the server at loopback / link-local / private ranges.
        java.net.URI uri;
        try {
            uri = java.net.URI.create(cleanUrl);
        } catch (IllegalArgumentException invalid) {
            flash.addFlashAttribute("error", "error.openapi.webhook.url");
            return "redirect:/system/open-api/webhooks";
        }
        String host = uri.getHost();
        if (host == null) {
            flash.addFlashAttribute("error", "error.openapi.webhook.url");
            return "redirect:/system/open-api/webhooks";
        }
        try {
            com.qqmu.jync.service.alert.WebhookAddressPolicy.check(
                    java.net.InetAddress.getAllByName(host), allowPrivateWebhook);
        } catch (IllegalArgumentException refused) {
            flash.addFlashAttribute("error", "error.openapi.webhook.private");
            return "redirect:/system/open-api/webhooks";
        } catch (java.net.UnknownHostException unknown) {
            flash.addFlashAttribute("error", "error.openapi.webhook.invalid");
            return "redirect:/system/open-api/webhooks";
        }
        List<String> cleanEvents = new java.util.ArrayList<>();
        if (events == null || events.isEmpty()) {
            cleanEvents.add("*");
        } else {
            for (String event : events) {
                String value = event == null ? "" : event.trim();
                if (value.isEmpty()) {
                    continue;
                }
                if ("*".equals(value)) {
                    cleanEvents.clear();
                    cleanEvents.add("*");
                    break;
                }
                if (!OpenApiCatalog.WEBHOOK_EVENTS.contains(value)) {
                    flash.addFlashAttribute("error", "error.openapi.webhook.eventsInvalid");
                    return "redirect:/system/open-api/webhooks";
                }
                if (!cleanEvents.contains(value)) {
                    cleanEvents.add(value);
                }
            }
            if (cleanEvents.isEmpty()) {
                cleanEvents.add("*");
            }
        }
        if (String.join(",", cleanEvents).length() > 256) {
            flash.addFlashAttribute("error", "error.openapi.webhook.eventsTooLong");
            return "redirect:/system/open-api/webhooks";
        }
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        StringBuilder secret = new StringBuilder();
        for (byte b : bytes) {
            secret.append(Character.forDigit((b >> 4) & 0xF, 16));
            secret.append(Character.forDigit(b & 0xF, 16));
        }
        ApiWebhook webhook = new ApiWebhook();
        webhook.setUrl(cleanUrl);
        webhook.setEvents(String.join(",", cleanEvents));
        webhook.setSecretEnc(crypto.encrypt(secret.toString()));
        webhook.setEnabled(true);
        webhook.setOwnerUsername(AccessGuard.current().username());
        webhook.setCreatedAt(Instant.now());
        webhooks.save(webhook);
        flash.addFlashAttribute("openApiSecret", secret.toString());
        flash.addFlashAttribute("message", "msg.openapi.webhook.created");
        return "redirect:/system/open-api/webhooks";
    }

    @PostMapping("/webhooks/{id}/toggle")
    public String toggleWebhook(@PathVariable Long id, RedirectAttributes flash) {
        ApiWebhook webhook = webhooks.findById(id).orElse(null);
        if (webhook == null) {
            flash.addFlashAttribute("error", "error.openapi.webhook.missing");
            return "redirect:/system/open-api/webhooks";
        }
        AccessGuard.current().requireEditable(webhook.getOwnerUsername());
        webhook.setEnabled(!Boolean.TRUE.equals(webhook.getEnabled()));
        webhooks.save(webhook);
        return "redirect:/system/open-api/webhooks";
    }

    @PostMapping("/webhooks/{id}/test")
    public String testWebhook(@PathVariable Long id, RedirectAttributes flash) {
        ApiWebhook webhook = webhooks.findById(id).orElse(null);
        if (webhook == null) {
            flash.addFlashAttribute("error", "error.openapi.webhook.missing");
            return "redirect:/system/open-api/webhooks";
        }
        AccessGuard.current().requireEditable(webhook.getOwnerUsername());
        boolean queued = dispatcher.sendTestAsync(webhook);
        flash.addFlashAttribute(queued ? "message" : "error",
                queued ? "msg.openapi.webhook.tested"
                        : "error.openapi.webhook.queueFull");
        return "redirect:/system/open-api/webhooks";
    }

    @PostMapping("/webhooks/{id}/delete")
    public String deleteWebhook(@PathVariable Long id, RedirectAttributes flash) {
        ApiWebhook webhook = webhooks.findById(id).orElse(null);
        if (webhook == null) {
            flash.addFlashAttribute("error", "error.openapi.webhook.missing");
            return "redirect:/system/open-api/webhooks";
        }
        AccessGuard.current().requireEditable(webhook.getOwnerUsername());
        webhooks.delete(webhook);
        return "redirect:/system/open-api/webhooks";
    }

    /**
     * One page, two tabs: the endpoint catalogue and the swagger-style console (endpoint
     * list, editable request with parameters hinted from the same catalog the spec is
     * generated from, highlighted response). The token never leaves the browser.
     */
    @GetMapping("/docs")
    public String docsPage(Model model) {
        model.addAttribute("endpoints", endpointRows());
        model.addAttribute("webhookEvents", OpenApiCatalog.WEBHOOK_EVENTS);
        model.addAttribute("specJson", openApiJson());
        return "open-api-docs";
    }

    private List<Map<String, String>> endpointRows() {
        List<Map<String, String>> rows = new ArrayList<>();
        for (OpenApiCatalog.Endpoint endpoint : OpenApiCatalog.ENDPOINTS) {
            Map<String, String> row = new LinkedHashMap<>();
            row.put("method", endpoint.method());
            row.put("path", endpoint.path());
            row.put("scope", endpoint.scope());
            row.put("summary", messages.getMessage(endpoint.summaryKey(), null,
                    endpoint.summaryKey(), LocaleContextHolder.getLocale()));
            // The debug console shows the body contract in the page's language.
            row.put("bodyHint", endpoint.bodyHintKey() == null ? null
                    : messages.getMessage(endpoint.bodyHintKey(), null,
                            endpoint.bodyHintKey(), LocaleContextHolder.getLocale()));
            rows.add(row);
        }
        return rows;
    }

    /** OpenAPI 3.0 document generated from the same catalog the docs page renders. */
    @GetMapping(value = "/openapi.json", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public String openApiJson() {
        // One object per path: emitting a complete path object per endpoint produced duplicate
        // keys for paths that have both GET and POST, and JSON parsers kept only the last.
        java.util.Map<String, java.util.List<OpenApiCatalog.Endpoint>> byPath =
                new java.util.LinkedHashMap<>();
        for (OpenApiCatalog.Endpoint endpoint : OpenApiCatalog.ENDPOINTS) {
            byPath.computeIfAbsent(endpoint.path(), key -> new java.util.ArrayList<>())
                    .add(endpoint);
        }
        StringBuilder paths = new StringBuilder("{");
        boolean firstPath = true;
        for (java.util.Map.Entry<String, java.util.List<OpenApiCatalog.Endpoint>> entry
                : byPath.entrySet()) {
            if (!firstPath) {
                paths.append(',');
            }
            firstPath = false;
            paths.append('"').append(escape(entry.getKey())).append("\":{");
            boolean firstMethod = true;
            for (OpenApiCatalog.Endpoint endpoint : entry.getValue()) {
                String summary = messages.getMessage(endpoint.summaryKey(), null,
                        endpoint.summaryKey(), java.util.Locale.ENGLISH);
                if (!firstMethod) {
                    paths.append(',');
                }
                firstMethod = false;
                paths.append('"')
                        .append(endpoint.method().toLowerCase(java.util.Locale.ROOT))
                        .append("\":{")
                        .append("\"summary\":\"").append(escape(summary)).append("\",")
                        .append(parametersJson(endpoint))
                        .append(requestBodyJson(endpoint))
                        .append("\"security\":[{\"bearerAuth\":[]}],")
                        .append("\"responses\":{\"200\":{\"description\":\"OK\"},")
                        .append("\"401\":{\"description\":\"Missing or invalid token\"},")
                        .append("\"403\":{\"description\":\"Token scope or ownership refusal\"}}}");
            }
            paths.append('}');
        }
        paths.append('}');
        return "{\"openapi\":\"3.0.3\","
                + "\"info\":{\"title\":\"Jync Open API\",\"version\":\"v1\"},"
                + "\"components\":{\"securitySchemes\":{\"bearerAuth\":"
                + "{\"type\":\"http\",\"scheme\":\"bearer\"}}},"
                + "\"paths\":" + paths + "}";
    }

    /** Declared parameters, so generated clients and the docs page's debug modal can prompt. */
    private String parametersJson(OpenApiCatalog.Endpoint endpoint) {
        if (endpoint.parameters().isEmpty()) {
            return "";
        }
        StringBuilder out = new StringBuilder("\"parameters\":[");
        boolean first = true;
        for (OpenApiCatalog.Param param : endpoint.parameters()) {
            if (!first) {
                out.append(',');
            }
            first = false;
            out.append("{\"name\":\"").append(escape(param.name()))
                    .append("\",\"in\":\"").append(param.in())
                    .append("\",\"required\":").append(param.required())
                    .append(",\"schema\":{\"type\":\"").append(param.type()).append("\"}");
            if (param.defaultValue() != null) {
                out.append(",\"description\":\"default ")
                        .append(escape(param.defaultValue())).append('"');
            }
            out.append('}');
        }
        return out.append("],").toString();
    }

    /**
     * The creation endpoints take a JSON body; the schema lists its fields so generated
     * clients — and the docs page's debug console, which builds an editable skeleton from
     * it — know the contract instead of reading prose.
     */
    private String requestBodyJson(OpenApiCatalog.Endpoint endpoint) {
        if (endpoint.bodyHintKey() == null) {
            return "";
        }
        String hint = messages.getMessage(endpoint.bodyHintKey(), null,
                endpoint.bodyHintKey(), java.util.Locale.ENGLISH);
        StringBuilder schema = new StringBuilder(
                "\"requestBody\":{\"required\":true,\"description\":\"" + escape(hint)
                        + "\",\"content\":{\"application/json\":{\"schema\":{\"type\":\"object\"");
        if (!endpoint.bodyFields().isEmpty()) {
            schema.append(",\"properties\":{");
            boolean first = true;
            StringBuilder required = new StringBuilder();
            for (OpenApiCatalog.BodyField field : endpoint.bodyFields()) {
                if (!first) {
                    schema.append(',');
                }
                first = false;
                schema.append('"').append(escape(field.name()))
                        .append("\":{\"type\":\"").append(field.type()).append("\"}");
                if (field.required()) {
                    if (required.length() > 0) {
                        required.append(',');
                    }
                    required.append('"').append(escape(field.name())).append('"');
                }
            }
            schema.append('}');
            if (required.length() > 0) {
                schema.append(",\"required\":[").append(required).append(']');
            }
        }
        return schema.append("}}}},").toString();
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }
}
