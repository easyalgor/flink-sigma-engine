package io.confluent.ruleengine.enums;

public enum ConditionOp {

    NOT("not"),
    OR("or"),
    AND("and"),
    OPEN_BRACE("("),
    CLOSED_BRACE(")"),
    SPACE(" "),
    AGG_SEP("|");

    private String conditionValue;

    ConditionOp(String conditionValue) {
        this.conditionValue = conditionValue;
    }

    public String getConditionValue() {
        return conditionValue;
    }

    public static ConditionOp fromString(String value) {
        for (ConditionOp ct : ConditionOp.values()) {
            if (ct.getConditionValue().equalsIgnoreCase(value)) {
                return ct;
            }
        }
        return null; // or throw an exception if preferred
    }

}
