package com.qqmu.jync.service.settings;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PasswordPolicyCheckTest {

    private static SecurityPolicyService.Policy policy(int min, boolean complexity) {
        return new SecurityPolicyService.Policy(min, complexity, 0, 0, 0, false,
                false, "", "udp", SecurityPolicyService.MfaPolicy.OFF);
    }

    @Test
    void theDefaultPolicyStillAcceptsSixCharacters() {
        assertThat(PasswordPolicyCheck.validate(policy(6, false), "abcdef")).isEmpty();
        assertThat(PasswordPolicyCheck.validate(policy(6, false), "abc"))
                .contains("account.error.tooShort");
    }

    @Test
    void complexityRequiresAllFourClasses() {
        assertThat(PasswordPolicyCheck.validate(policy(8, true), "Abcdefg1"))
                .contains("account.error.complexity");
        assertThat(PasswordPolicyCheck.validate(policy(8, true), "Abcdef1!x")).isEmpty();
    }
}
