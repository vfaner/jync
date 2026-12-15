package com.qqmu.jync.controller.api;

import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.service.ai.bridge.DingTalkRobotBridge;
import com.qqmu.jync.util.ClientIpResolver;

/**
 * 钉钉机器人「接收消息」回调入口（公开路径，安全由签名 + 白名单 + 限流承担）。
 *
 * <p>权限说明：这条路径在 {@code SecurityConfig} 里 permitAll 且豁免 CSRF——钉钉服务器
 * 没有 Jync 会话；任何绕过签名的请求都会在 {@code verify} 处被拒。校验通过后立即
 * 200 应答（钉钉要求秒回），答案由桥梁异步经 sessionWebhook 回发。
 */
@RestController
@RequestMapping("/api/integrations/dingtalk")
public class DingTalkRobotController {

    private final DingTalkRobotBridge bridge;

    public DingTalkRobotController(DingTalkRobotBridge bridge) {
        this.bridge = bridge;
    }

    @PostMapping("/robot")
    public ResponseEntity<Void> receive(
            @RequestHeader(value = "timestamp", required = false) String timestamp,
            @RequestHeader(value = "sign", required = false) String sign,
            @RequestBody(required = false) Map<String, Object> body,
            jakarta.servlet.http.HttpServletRequest request) {
        if (!bridge.isEnabled()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
        }
        if (!bridge.verify(timestamp, sign)) {
            // A failed signature must not become a free oracle: throttle by caller address
            // before answering 401 (the body-size filter caps the request itself).
            if (!bridge.allowVerificationFailure(ClientIpResolver.resolve(request))) {
                return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).build();
            }
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
        }
        DingTalkRobotBridge.RobotMessage message = DingTalkRobotBridge.parse(body);
        if (message != null) {
            bridge.handle(message);
        }
        // 200 even for ignored messages: a non-2xx makes DingTalk retry the delivery.
        return ResponseEntity.ok().build();
    }
}
