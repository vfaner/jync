package com.qqmu.jync.controller;

import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.qqmu.jync.service.ai.AiDisabledException;
import com.qqmu.jync.service.cdc.DmRlogAppendLogicException;

import lombok.extern.slf4j.Slf4j;

/**
 * Turns service-layer exceptions into JSON responses for the REST endpoints.
 *
 * <p>Messages from the service layer are i18n keys (e.g. {@code error.project.not.found}); the
 * key is returned as-is so the browser can localize it, with the raw text as a fallback for
 * anything unkeyed.
 */
@RestControllerAdvice(basePackages = "com.qqmu.jync.controller.api")
@Slf4j
public class ApiExceptionHandler {

    /**
     * An ownership check in a service rejected the caller. The message is already the key
     * {@code error.accessDenied}; the browser localizes it.
     */
    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<Map<String, Object>> onForbidden(AccessDeniedException e) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(body(false, e.getMessage()));
    }

    /**
     * The AI feature is switched off. 403 rather than 409: the request was fine, the feature
     * is off, and the page's toast localizes the key.
     */
    @ExceptionHandler(AiDisabledException.class)
    public ResponseEntity<Map<String, Object>> onAiDisabled(AiDisabledException e) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(body(false, e.getMessage()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> onBadRequest(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(body(false, e.getMessage()));
    }

    @ExceptionHandler(DmRlogAppendLogicException.class)
    public ResponseEntity<Map<String, Object>> onDmRlogAppendLogic(
            DmRlogAppendLogicException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", false);
        body.put("message", e.getMessage());
        body.put("code", DmRlogAppendLogicException.CODE);
        body.put("current", e.currentValue());
        return ResponseEntity.status(HttpStatus.CONFLICT).body(body);
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<Map<String, Object>> onConflict(IllegalStateException e) {
        // A state problem is the user's to resolve (stop the project, fix the connection),
        // so 409 rather than 500.
        return ResponseEntity.status(HttpStatus.CONFLICT).body(body(false, e.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> onUnexpected(Exception e) {
        log.error("Unhandled API error", e);
        // Never echo the raw exception: SQL errors and file paths are internals, and the
        // browser can localize the fixed key just as well.
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(body(false, "error.unexpected"));
    }

    private Map<String, Object> body(boolean success, String message) {
        return Map.of("success", success, "message", String.valueOf(message));
    }
}
