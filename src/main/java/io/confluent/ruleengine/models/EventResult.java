package io.confluent.ruleengine.models;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.confluent.sigmarules.processor.ConditionProcessor;

public class EventResult {
    LinkedHashMap<?, ?> event;
    private Map<String, List<Map<String, Boolean>>> selectionResults;
    private ConditionProcessor conditionParser;

    public EventResult(LinkedHashMap<?, ?> event, ConditionProcessor conditionParser) {
        this.event = event;
        this.selectionResults = new LinkedHashMap<>();
        this.conditionParser = conditionParser;
    }

    public Map<String, List<Map<String, Boolean>>> getFullResult() {
        return selectionResults;
    }

    public Map<String, Boolean> getSelectionsResult() {

        Map<String, Boolean> selections = new LinkedHashMap<>();

        this.selectionResults.forEach((k, v) -> {

            boolean result = true;
            for (int i = 0; i < v.size(); i++) {

                if (v.get(i).containsValue(Boolean.FALSE)) {
                    result = false;
                    break;
                }
            }
            selections.put(k, result);

        });

        return selections;

    }

    public void putResults(String selectionName, List<Map<String, Boolean>> results) {
        this.selectionResults.put(selectionName, results);
    }

    @Override
    public String toString() {
        return "EventWrapper{" +
                "event=" + event +
                ", selectionResults=" + selectionResults +
                '}';
    }

    public Boolean getConditionResult() {
        Boolean result = this.conditionParser.processCondition(this);
        return result;
    }

    public LinkedHashMap<?, ?> getEvent() {
        return (LinkedHashMap<?, ?>) Map.copyOf(this.event);
    }

}
