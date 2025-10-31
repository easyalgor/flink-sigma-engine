package io.confluent.ruleengine.models;

import io.confluent.sigmarules.enums.SigmaRuleType;

public sealed abstract class SigmaBaseField permits SigmaScalarRule, SigmaOrMapField {

    protected final String fieldKey;
    protected final Object fieldValue;
    private final SigmaRuleType ruleType;

    protected SigmaBaseField(String fieldKey, Object fieldValue) {
        this.fieldKey = fieldKey;
        this.fieldValue = fieldValue;
        this.ruleType = SigmaRuleType.fromObject(fieldValue);
    }

    public String getFieldKey() {
        return this.fieldKey;
    }

    public Object getFieldValue() {
        return this.fieldValue;
    }

    public void print() {
        System.out.printf("%s => %s%n",
                fieldKey, getFieldValue());

    }

    public SigmaRuleType getRuleType() {
        return ruleType;
    }

    @Override
    public String toString() {
        return String.format("%s key=%s, value=%s]",
                this.getClass().getSimpleName(),
                this.fieldKey, this.fieldValue);
    }

}
