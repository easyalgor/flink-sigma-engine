package io.confluent.ruleengine.models;

import java.util.List;
import java.util.Map;

public final class SigmaOrMapField extends SigmaBaseField {

    protected final List<Map<String, Object>> fieldValue;
    protected final String fieldKey;

    public SigmaOrMapField(String fieldKey, List<Map<String, Object>> fieldValue) {
        super(fieldKey, fieldValue);
        this.fieldValue = fieldValue;
        this.fieldKey = fieldKey;
    }

}
