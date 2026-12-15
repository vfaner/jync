package com.qqmu.jync.controller.api;

import java.util.Map;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.service.ai.bridge.FeishuRobotBridge;
import com.qqmu.jync.util.ClientIpResolver;

/**
 * 飞书机器人事件订阅回调入口（公开路径，安全由签名/Verification Token/白名单/限流承担）。
 * 校验通过后立即 200 应答；url_verification challenge 原样返回；消息答案异步经开放平台回发。
 */
@RestController
@RequestMapping("/api/integrations/feishu")
public class FeishuRobotController {

    private final FeishuRobotBridge bridge;

    public FeishuRobotController(FeishuRobotBridge bridge) {
        this.bridge = bridge;
    }

    @PostMapping("/robot")
    public ResponseEntity<?> receive(
            @RequestHeader(value = "X-Lark-Request-Timestamp", required = false) String timestamp,
            @RequestHeader(value = "X-Lark-Request-Nonce", required = false) String nonce,
            @RequestHeader(value = "X-Lark-Signature", required = false) String signature,
            @RequestBody(required = false) byte[] rawBody,
            HttpServletRequest request) {
        if (!bridge.isEnabled()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
        }
        FeishuRobotBridge.CallbackResult result =
                bridge.process(rawBody, timestamp, nonce, signature);
        if (result.rejection() != null) {
            if (!bridge.allowVerificationFailure(ClientIpResolver.resolve(request))) {
                return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).build();
            }
            HttpStatus status = "malformed".equals(result.rejection())
                    ? HttpStatus.BAD_REQUEST : HttpStatus.UNAUTHORIZED;
            return ResponseEntity.status(status).build();
        }
        if (result.challenge() != null) {
            return ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("challenge", result.challenge()));
        }
        // 200 even for ignored/refused messages: a non-2xx makes Feishu retry the delivery.
        return ResponseEntity.ok().build();
    }
}
