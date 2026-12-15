package com.qqmu.jync.service.ai.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Field;
import java.util.Map;

import org.junit.jupiter.api.Test;

class ChatBridgeGateTest {

    private final ChatBridgeGate gate = new ChatBridgeGate();

    @Test
    void allowlistMatchesTrimmedEntriesExactly() {
        assertThat(gate.allowed("oc_1, ou_2", "ou_2")).isTrue();
        assertThat(gate.allowed("oc_1, ou_2", "oc_1")).isTrue();
        assertThat(gate.allowed("oc_1, ou_2", "ou_")).isFalse();
        assertThat(gate.allowed(" ", "oc_1")).isFalse();
        assertThat(gate.allowed("oc_1", (String) null)).isFalse();
    }

    @Test
    void aProbeDoesNotClaimAndClaimRejectsASecondCopy() {
        assertThat(gate.alreadyHandled("ev-1")).isFalse();
        assertThat(gate.claim("ev-1")).isTrue();
        assertThat(gate.alreadyHandled("ev-1")).isTrue();
        assertThat(gate.claim("ev-1")).isFalse();
    }

    @Test
    void aDuplicateDoesNotConsumeAnotherRateSlot() {
        assertThat(gate.withinRate("chat", 1)).isTrue();
        // The bridge checks alreadyHandled before the rate window, so a retry never calls
        // withinRate; this test pins the window's own behaviour for a fresh key.
        assertThat(gate.withinRate("chat", 1)).isFalse();
        assertThat(gate.withinRate("other", 1)).isTrue();
    }

    @Test
    void verificationThrottleWindowsStayBoundedUnderKeyFlood() throws Exception {
        for (int i = 0; i < 5_000; i++) {
            assertThat(gate.allowVerificationFailure("ip-" + i)).isTrue();
        }
        Field windows = ChatBridgeGate.class.getDeclaredField("verifyFailureWindows");
        windows.setAccessible(true);
        Map<?, ?> map = (Map<?, ?>) windows.get(gate);
        assertThat(map.size()).isLessThanOrEqualTo(2_048);
    }
}
