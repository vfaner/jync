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
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.model.ApiToken;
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
        model.addAttribute("webhooks", webhooks.findAllByOrderByIdDesc());
        model.addAttribute("eventTypes", OpenApiCatalog.WEBHOOK_EVENTS);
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
        List<String> cleanEvents = events == null || events.isEmpty()
                ? List.of("*") : events;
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
    public String toggleWebhook(@PathVariable Long id) {
        webhooks.findById(id).ifPresent(webhook -> {
            AccessGuard.current().requireEditable(webhook.getOwnerUsername());
            webhook.setEnabled(!Boolean.TRUE.equals(webhook.getEnabled()));
            webhooks.save(webhook);
        });
        return "redirect:/system/open-api/webhooks";
    }

    @PostMapping("/webhooks/{id}/test")
    public String testWebhook(@PathVariable Long id, RedirectAttributes flash) {
        webhooks.findById(id).ifPresent(webhook -> {
            AccessGuard.current().requireEditable(webhook.getOwnerUsername());
            boolean queued = dispatcher.sendTestAsync(webhook);
            flash.addFlashAttribute(queued ? "message" : "error",
                    queued ? "msg.openapi.webhook.tested"
                            : "error.openapi.webhook.queueFull");
        });
        return "redirect:/system/open-api/webhooks";
    }

    @PostMapping("/webhooks/{id}/delete")
    public String deleteWebhook(@PathVariable Long id) {
        webhooks.findById(id).ifPresent(webhook -> {
            AccessGuard.current().requireEditable(webhook.getOwnerUsername());
            webhooks.delete(webhook);
        });
        return "redirect:/system/open-api/webhooks";
    }

    @GetMapping("/docs")
    public String docsPage(Model model) {
        List<Map<String, String>> rows = new ArrayList<>();
        for (OpenApiCatalog.Endpoint endpoint : OpenApiCatalog.ENDPOINTS) {
            Map<String, String> row = new LinkedHashMap<>();
            row.put("method", endpoint.method());
            row.put("path", endpoint.path());
            row.put("scope", endpoint.scope());
            row.put("summary", messages.getMessage(endpoint.summaryKey(), null,
                    endpoint.summaryKey(), LocaleContextHolder.getLocale()));
            rows.add(row);
        }
        model.addAttribute("endpoints", rows);
        model.addAttribute("webhookEvents", OpenApiCatalog.WEBHOOK_EVENTS);
        return "open-api-docs";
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

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
