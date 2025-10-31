package io.confluent.ruleengine.enums;

import java.util.Locale;

/**
 * Sigma value modifiers (per Sigma specification).
 * Reference: https://sigmahq.io/docs/basics/modifiers.html
 */
public enum SigmaModifier {
    CASED,
    CIDR,
    CONTAINS,
    ENDSWITH,
    FIELDREF,
    GT,
    GTE,
    LT,
    LTE,
    RE,
    STARTSWITH,
    UNKNOWN;

    /**
     * Parse a modifier token (case-insensitive). Accepts common aliases and
     * dash/underscore variants. Returns UNKNOWN if not recognized.
     */
    public static SigmaModifier fromString(String token) {
        if (token == null || token.isEmpty()) {
            return UNKNOWN;
        }

        String normalized = token.trim()
                .toLowerCase(Locale.ROOT)
                .replace('-', '_');

        switch (normalized) {
            case "cased":
                return CASED;
            case "cidr":
                return CIDR;
            case "contains":
                return CONTAINS;
            case "endswith":
                return ENDSWITH;
            case "fieldref":
                return FIELDREF;
            case "gt":
                return GT;
            case "gte":
                return GTE;
            case "lt":
                return LT;
            case "lte":
                return LTE;
            case "re":
                return RE;
            case "startswith":
                return STARTSWITH;
            default:
                return UNKNOWN;
        }
    }
}
