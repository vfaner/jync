package com.qqmu.jync.controller.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.qqmu.jync.service.ai.bridge.FeishuRobotBridge;

class FeishuRobotControllerTest {

    private FeishuRobotBridge bridge;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        bridge = mock(FeishuRobotBridge.class);
        mvc = MockMvcBuilders.standaloneSetup(new FeishuRobotController(bridge)).build();
    }

    @Test
    void disabledCallbackIsNotFound() throws Exception {
        when(bridge.isEnabled()).thenReturn(false);

        mvc.perform(post("/api/integrations/feishu/robot")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isNotFound());
    }

    @Test
    void challengeIsReturnedAsJson() throws Exception {
        when(bridge.isEnabled()).thenReturn(true);
        when(bridge.process(any(), any(), any(), any()))
                .thenReturn(new FeishuRobotBridge.CallbackResult("ch-1", null, null));

        mvc.perform(post("/api/integrations/feishu/robot")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.challenge").value("ch-1"));
    }

    @Test
    void authFailureIsUnauthorizedAndMalformedIsBadRequest() throws Exception {
        when(bridge.isEnabled()).thenReturn(true);
        when(bridge.allowVerificationFailure(any())).thenReturn(true);
        when(bridge.process(any(), any(), any(), any()))
                .thenReturn(new FeishuRobotBridge.CallbackResult(null, "invalid-signature", null));
        mvc.perform(post("/api/integrations/feishu/robot")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isUnauthorized());

        when(bridge.process(any(), any(), any(), any()))
                .thenReturn(new FeishuRobotBridge.CallbackResult(null, "malformed", null));
        mvc.perform(post("/api/integrations/feishu/robot")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest());
    }
}
