package com.qqmu.jync.service.ai.bridge;

import java.util.List;
import java.util.Locale;

import org.springframework.context.MessageSource;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.ai.support.SupportAssistantService;
import com.qqmu.jync.service.ai.support.SupportChatRequest;
import com.qqmu.jync.service.ai.support.SupportSink;
import com.qqmu.jync.service.ai.support.SupportToolRegistry;
import com.qqmu.jync.service.auth.AccessGuard;

import lombok.extern.slf4j.Slf4j;

/**
 * Shared read-only AI answering path for chat-bot bridges (DingTalk, Feishu). The tool filter
 * admits only tools explicitly marked read-only by the registry, never a name-prefix guess.
 */
@Component
@Slf4j
public class ReadOnlyChatAnswerer {

    static final int MAX_REPLY_CHARS = 3_000;

    private final SupportAssistantService assistant;
    private final SupportToolRegistry tools;
    private final MessageSource messages;

    public ReadOnlyChatAnswerer(SupportAssistantService assistant, SupportToolRegistry tools,
                                MessageSource messages) {
        this.assistant = assistant;
        this.tools = tools;
        this.messages = messages;
    }

    /** Answers one independent question as a VIEWER; returns a ready-to-send text reply. */
    public String answer(String platform, String senderId, String question) {
        StringBuilder out = new StringBuilder();
        boolean[] writeAttempted = {false};
        try {
            String sender = senderId == null || senderId.isBlank() ? "anonymous" : senderId;
            AccessGuard actor = AccessGuard.of(platform + ":" + sender, UserRole.VIEWER);
            assistant.askWithToolFilter(actor, "zh",
                    new SupportChatRequest(question, List.of()),
                    new SupportSink() {
                        @Override
                        public void delta(String chunk) {
                            out.append(chunk);
                        }

                        @Override
                        public void tool(String callId, String name, String labelKey,
                                         ToolState state) {
                            // Progress is a UI concern; the chat answer is the final text.
                        }

                        @Override
                        public void draft(DraftView draft) {
                            writeAttempted[0] = true;
                        }

                        @Override
                        public void action(ActionView action) {
                            writeAttempted[0] = true;
                        }

                        @Override
                        public void error(String messageKey) {
                            out.setLength(0);
                            out.append(localize(messageKey));
                        }

                        @Override
                        public void error(String messageKey, String detail) {
                            out.setLength(0);
                            out.append(localize(messageKey));
                            if (detail != null && !detail.isBlank()) {
                                out.append("（").append(detail).append('）');
                            }
                        }

                        @Override
                        public void done() {
                        }
                    }, () -> false, tools::isReadOnly);
        } catch (RuntimeException e) {
            log.warn("{} bridge answer failed: {}", platform, e.toString());
            out.setLength(0);
            out.append(localize("ai.bridge.failed"));
        }
        String text = out.toString().trim();
        String notice = writeAttempted[0] ? localize("ai.bridge.writeBlocked") : null;
        if (text.isEmpty()) {
            text = notice != null ? notice : localize("ai.bridge.empty");
            notice = null;
        }
        if (notice != null) {
            // Keep the read-only notice even when the model answer is already at the limit.
            int available = Math.max(0, MAX_REPLY_CHARS - notice.length() - 1);
            if (text.length() > available) {
                text = available > 1 ? text.substring(0, available - 1) + "…" : "";
            }
            text = text.isEmpty() ? notice : text + "\n" + notice;
        } else if (text.length() > MAX_REPLY_CHARS) {
            text = text.substring(0, MAX_REPLY_CHARS - 1) + "…";
        }
        return text;
    }

    public String localize(String key) {
        return messages.getMessage(key, null, Locale.SIMPLIFIED_CHINESE);
    }
}
