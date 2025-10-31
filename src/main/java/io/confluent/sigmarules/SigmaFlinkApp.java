package io.confluent.sigmarules;

import io.confluent.ruleengine.models.EventResult;
import io.confluent.ruleengine.models.SigmaSelection;
import io.confluent.ruleengine.parsers.SigmaRuleParser;
import io.confluent.sigmarules.models.EventWrapper;
import io.confluent.sigmarules.processor.ConditionProcessor;
import io.confluent.sigmarules.processor.RuleProcessor;
import io.confluent.utils.JsonMapperUtils;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Flink Table Function (UDF) that evaluates Sigma rules against events.
 *
 * Usage (in Flink SQL):
 * SELECT * FROM LATERAL TABLE(SigmaFlinkApp(rule_json, event_json));
 */
@FunctionHint(output = @DataTypeHint("ROW<match BOOLEAN, result STRING>"))
public class SigmaFlinkApp extends TableFunction<Row> {

        private static final Logger logger = LoggerFactory.getLogger(SigmaFlinkApp.class);

        /**
         * UDF entry point — invoked automatically by Flink for each row.
         */
        public void eval(String ruleJson, String eventJson) {
                try {
                        // Parse rule and event
                        SigmaRuleParser ruleParser = new SigmaRuleParser(ruleJson, false);
                        SigmaSelection selection = new SigmaSelection(ruleParser.getSigmaRule().getDetection());

                        @SuppressWarnings("rawtypes")
                        LinkedHashMap<?, ?> eventData = (LinkedHashMap) JsonMapperUtils.readJsonFromString(eventJson,
                                        Map.class);

                        // Prepare processors
                        selection.getOrMapRuleList();
                        ConditionProcessor conditionProcessor = new ConditionProcessor(selection.getCondition());
                        RuleProcessor ruleProcessor = new RuleProcessor(conditionProcessor);

                        // Evaluate rule
                        EventResult result = ruleProcessor.process(selection.getScalarRuleList(),
                                        new EventWrapper(eventData));

                        // Create output JSON (result + original event)
                        LinkedHashMap<String, Object> output = new LinkedHashMap<>();
                        output.put("event", eventData);
                        output.put("ruleMatch", result != null && result.getConditionResult());
                        output.put("details", result);

                        // Emit the row
                        collect(Row.of(result != null && result.getConditionResult(), eventData.toString()));

                } catch (Exception e) {
                        logger.error("Error evaluating Sigma rule", e);
                        LinkedHashMap<String, Object> errorOutput = new LinkedHashMap<>();
                        errorOutput.put("error", e.getMessage());
                        errorOutput.put("event", eventJson);
                        try {
                                collect(Row.of(false, JsonMapperUtils.writeValueAsString(errorOutput)));
                        } catch (Exception jsonError) {
                                // fallback
                                collect(Row.of(false, "{\"error\":\"JSON serialization failed\"}"));
                        }
                }
        }

        public Row evalTest(String ruleJson, String eventJson) {
                try {
                        // Parse rule and event
                        SigmaRuleParser ruleParser = new SigmaRuleParser(ruleJson, false);

                        SigmaSelection selection = new SigmaSelection(ruleParser.getSigmaRule().getDetection());

                        @SuppressWarnings("rawtypes")
                        LinkedHashMap<?, ?> eventData = (LinkedHashMap) JsonMapperUtils.readJsonFromString(eventJson,
                                        Map.class);

                        // Prepare processors
                        selection.getOrMapRuleList();
                        ConditionProcessor conditionProcessor = new ConditionProcessor(selection.getCondition());
                        RuleProcessor ruleProcessor = new RuleProcessor(conditionProcessor);

                        // Evaluate rule
                        EventResult result = ruleProcessor.process(selection.getScalarRuleList(),
                                        new EventWrapper(eventData));

                        // Create output JSON (result + original event)
                        LinkedHashMap<String, Object> output = new LinkedHashMap<>();
                        output.put("event", eventData);
                        output.put("ruleMatch", result != null && result.getConditionResult());
                        output.put("details", result);

                        // Emit the row
                        return Row.of(result != null && result.getConditionResult(), eventData);

                } catch (Exception e) {
                        logger.error("Error evaluating Sigma rule", e);
                        LinkedHashMap<String, Object> errorOutput = new LinkedHashMap<>();
                        errorOutput.put("error", e.getMessage());
                        errorOutput.put("event", eventJson);
                        try {
                                collect(Row.of(false, JsonMapperUtils.writeValueAsString(errorOutput)));
                        } catch (Exception jsonError) {
                                // fallback
                                collect(Row.of(false, "{\"error\":\"JSON serialization failed\"}"));
                        }
                        return null;

                }
        }

}
