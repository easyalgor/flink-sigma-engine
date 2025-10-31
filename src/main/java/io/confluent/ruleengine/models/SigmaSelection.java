package io.confluent.ruleengine.models;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.confluent.ruleengine.exceptions.SigmaRuleParseException;

/**
 * Represents a Sigma detection selection within the rule engine.
 * <p>
 * According to the Sigma rule specification, a detection section
 * can include one or more "selections" that define matching conditions
 * on events. Each selection can be:
 * <ul>
 * <li>A map of field/value conditions (scalar rules)</li>
 * <li>A list of alternative maps (OR conditions)</li>
 * </ul>
 * 
 * This class parses and validates those selections and provides
 * safe, immutable access to them for downstream rule processing.
 * 
 * Reference: <a href="https://sigmahq.io/docs/basics/rules.html#selections">
 * Sigma Rule Selections Specification</a>
 */
public class SigmaSelection {

    private static final Logger logger = LoggerFactory.getLogger(SigmaSelection.class);

    /** Sigma keyword for conditions that should be ignored at this level. */
    private static final String CONDITION_KEY = "condition";

    /** Raw detection map passed from the rule definition (immutable copy). */
    private final Map<String, Object> sigmaDetection;

    /** Parsed list of selection maps, each keyed by the selection name. */
    private final List<Map<String, Map<String, Object>>> sigmaSelections;

    /** Parsed OR-maps, where one of many alternative conditions may match. */
    private final List<SigmaOrMapField> orMapRuleList;

    /** Parsed scalar field rules grouped by selection name. */
    private final Map<String, List<SigmaScalarRule>> scalarRuleList;

    /**
     * Constructs a {@code SigmaSelection} by parsing the provided detection map.
     * 
     * @param sigmaDetection the detection section of a Sigma rule
     * @throws IllegalArgumentException if {@code sigmaDetection} is null
     * @throws SigmaRuleParseException  if parsing fails due to invalid structure
     */
    public SigmaSelection(Map<String, Object> sigmaDetection) {

        if (sigmaDetection == null) {
            throw new IllegalArgumentException("sigmaDetection map cannot be null");
        }
        this.sigmaDetection = Map.copyOf(sigmaDetection);

        this.orMapRuleList = new ArrayList<>();
        this.scalarRuleList = new HashMap<>();
        this.sigmaSelections = new ArrayList<>();

        logger.info("SigmaSelection initialized with {} detection entries.", sigmaDetection.size());

        // Parse the provided detection structure
        sigmaDetection.forEach((key, value) -> {
            if (CONDITION_KEY.equals(key))
                return;

            try {
                if (value instanceof Map<?, ?> mapValue) {
                    // Convert to safe map
                    Map<String, Object> safeMap = new LinkedHashMap<>();
                    mapValue.forEach((k, v) -> {
                        if (!(k instanceof String)) {
                            throw new SigmaRuleParseException("Invalid key type in map: " + k);
                        }
                        safeMap.put((String) k, v);
                    });
                    this.sigmaSelections.add(Collections.singletonMap(key, safeMap));
                    logger.debug("Selection added for key: {}", key);

                } else if (value instanceof List<?> listValue) {
                    // OR conditions
                    List<Map<String, Object>> safeList = validateListOfMaps(listValue);
                    this.orMapRuleList.add(new SigmaOrMapField(key, safeList));
                    logger.debug("OrMapField added for key: {} with {} entries", key, safeList.size());

                } else {
                    throw new SigmaRuleParseException("Invalid type for detection key '" + key + "'");
                }
            } catch (Exception ex) {
                logger.error("Error processing detection key '{}': {}", key, ex.getMessage(), ex);
                throw new SigmaRuleParseException("Failed to parse key: " + key, ex);
            }

        });

        initialiseSigmaFields();

        logger.info("Parsing complete. Selections: {}, OrMaps: {}, Scalars: {}",
                sigmaSelections.size(), orMapRuleList.size(), scalarRuleList.size());
    }

    /**
     * Initializes the scalar field rules from the parsed selections.
     * Converts each selection entry into a list of {@link SigmaScalarRule}.
     * 
     * @throws SigmaRuleParseException if a field cannot be initialized
     */
    private void initialiseSigmaFields() {
        sigmaSelections.forEach(selection -> selection.forEach((key, map) -> {
            List<SigmaScalarRule> fields = new ArrayList<>();
            map.forEach((k1, v1) -> {
                try {
                    fields.add(new SigmaScalarRule(k1, v1));
                } catch (Exception ex) {
                    throw new SigmaRuleParseException(
                            "Error initializing field '" + k1 + "' for selection '" + key + "'", ex);
                }
            });
            scalarRuleList.put(key, List.copyOf(fields));
        }));
    }

    /**
     * Validates that the given list contains only maps with String keys and Object
     * values.
     *
     * @param listValue the list to validate
     * @return a list of validated maps
     * @throws SigmaRuleParseException if the list contains invalid entries
     */
    private List<Map<String, Object>> validateListOfMaps(List<?> listValue) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Object obj : listValue) {
            if (!(obj instanceof Map<?, ?> mapObj)) {
                throw new SigmaRuleParseException("Expected Map in list but found: " + obj);
            }
            Map<String, Object> safeMap = new HashMap<>();
            mapObj.forEach((k, v) -> {
                if (!(k instanceof String)) {
                    throw new SigmaRuleParseException("Invalid key type in list map: " + k);
                }
                safeMap.put((String) k, v);
            });
            result.add(safeMap);
        }
        return result;
    }

    public String getCondition() {

        String condString = (String) this.sigmaDetection.get(CONDITION_KEY);
        return condString;

    }

    /**
     * Returns the original detection map as an immutable view.
     * 
     * @return immutable detection map
     */
    public Map<String, Object> getSigmaDetection() {
        return sigmaDetection;
    }

    /**
     * Returns the parsed scalar rule list.
     * Keys are selection names, values are lists of scalar fields.
     * 
     * @return immutable scalar rule map
     */
    public Map<String, List<SigmaScalarRule>> getScalarRuleList() {
        return Map.copyOf(scalarRuleList);
    }

    /**
     * Returns the parsed selections from the detection map.
     * Each element is a map from selection name to field/value pairs.
     * 
     * @return immutable list of selections
     */
    public List<Map<String, Map<String, Object>>> getSigmaSelections() {
        return List.copyOf(sigmaSelections);
    }

    /**
     * Returns the parsed OR map rules from the detection section.
     * Each OR map rule represents multiple alternatives under a single key.
     * 
     * @return immutable list of OR map rules
     */
    public List<SigmaOrMapField> getOrMapRuleList() {
        return List.copyOf(orMapRuleList);
    }
}
