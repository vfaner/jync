package com.qqmu.jync.service.settings;

import java.util.Optional;
import java.util.regex.Pattern;

/**
 * The length and complexity rules of the optional password policy. Both default to the
 * pre-policy behaviour (six characters, no complexity) so an installation that never opened
 * 安全加固 keeps exactly the passwords it had.
 */
public final class PasswordPolicyCheck {

    /** Upper case, lower case, digit and symbol, in any order. */
    private static final Pattern COMPLEXITY =
            Pattern.compile("^(?=.*[a-z])(?=.*[A-Z])(?=.*\\d)(?=.*[^A-Za-z0-9]).+$");

    private PasswordPolicyCheck() {
    }

    /** @return the message-bundle key of the violated rule, or empty when the password passes */
    public static Optional<String> validate(SecurityPolicyService.Policy policy, String raw) {
        int minLength = policy == null ? 6 : policy.passwordMinLength();
        if (raw == null || raw.length() < minLength) {
            return Optional.of("account.error.tooShort");
        }
        if (policy != null && policy.passwordComplexity() && !COMPLEXITY.matcher(raw).matches()) {
            return Optional.of("account.error.complexity");
        }
        return Optional.empty();
    }
}
