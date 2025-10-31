package io.confluent.ruleengine.exceptions;

// ---------- Custom exception for parse errors --------------
public final class SigmaRuleParseException extends RuntimeException {
    public SigmaRuleParseException(String message) {
        super(message);
    }

    public SigmaRuleParseException(String message, Throwable cause) {
        super(message, cause);
    }
}
