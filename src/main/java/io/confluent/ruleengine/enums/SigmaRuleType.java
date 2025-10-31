package io.confluent.ruleengine.enums;

public enum SigmaRuleType {
    STRING,
    INTEGER,
    DOUBLE,
    BOOLEAN,
    STRING_LIST,
    INTEGER_LIST,
    DOUBLE_LIST,
    OTHER; // fallback

    // Utility method to map an object to EventType
    public static SigmaRuleType fromObject(Object obj) {
        if (obj instanceof String)
            return STRING;
        if (obj instanceof Integer)
            return INTEGER;
        if (obj instanceof Double)
            return DOUBLE;
        if (obj instanceof Boolean)
            return BOOLEAN;
        if (obj instanceof java.util.List<?> list) {
            if (!list.isEmpty()) {
                Object first = list.get(0);
                if (first instanceof String)
                    return STRING_LIST;
                if (first instanceof Integer)
                    return INTEGER_LIST;
                if (first instanceof Double)
                    return DOUBLE_LIST;
            }
            return OTHER; // empty list or unknown type
        }
        return OTHER;
    }
}