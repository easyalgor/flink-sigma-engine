package io.confluent.ruleengine.models;

import java.util.ArrayList;
import java.util.List;

import io.confluent.ruleengine.enums.SigmaModifier;

public final class SigmaScalarRule extends SigmaBaseField {

    protected final String fieldKey;
    protected final Object fieldValue;

    protected SigmaScalarRule(String fieldKey, Object fieldValue) {
        super(fieldKey, fieldValue);
        this.fieldKey = fieldKey;
        this.fieldValue = fieldValue;
    }

    public List<SigmaModifier> getModifiers() {
        List<SigmaModifier> modifiers = new ArrayList<>();
        for (String modifier : this.fieldKey.split("\\|")) {
            SigmaModifier sigmaModifier = SigmaModifier.fromString(modifier);
            if (!sigmaModifier.equals(SigmaModifier.UNKNOWN)) {
                modifiers.add(sigmaModifier);
            }
        }
        return modifiers;
    }

    /**
     * Returns the base field name without modifiers.
     * For "filename|startswith", returns "filename".
     */
    public String getBaseFieldName() {
        String[] parts = this.fieldKey.split("\\|");
        return parts[0]; // First part is the base field name
    }

}
