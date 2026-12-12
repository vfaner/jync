package com.qqmu.jync.controller.api;

import java.util.Map;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.service.ai.AiOpsDigestService;

/**
 * 管理员手动触发一次 AI 运维摘要（忽略「今天已发送」记录）。
 *
 * <p>权限由 {@code SecurityConfig} 的 {@code ADMIN_ONLY_POST}（{@code /api/ai/**}）前置拦截；
 * 响应里的 message 是 i18n key，由前端按当前语言解析。
 */
@RestController
@RequestMapping("/api/ai/digest")
public class AiDigestApiController {

    private final AiOpsDigestService digest;

    public AiDigestApiController(AiOpsDigestService digest) {
        this.digest = digest;
    }

    @PostMapping
    public Map<String, Object> send() {
        AiOpsDigestService.Result result = digest.sendDigest(true);
        return Map.of("success", result.sent(), "message", result.messageKey());
    }
}
