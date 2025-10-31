package io.confluent.ruleengine.parsers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.confluent.ruleengine.models.ParsedSigmaRule;
import java.io.File;
import java.io.IOException;

public class SigmaRuleParser {
    private final String input;
    private final boolean isFile;
    private ParsedSigmaRule sigmaRule;

    public SigmaRuleParser(String input, boolean isFile) {
        this.input = input;
        this.isFile = isFile;
        initialize();
    }

    private void initialize() {
        try {
            ObjectMapper yamlMapper = new ObjectMapper(new YAMLFactory());
            ObjectMapper jsonMapper = new ObjectMapper();

            if (isFile) {
                File file = new File(input);
                String lower = file.getName().toLowerCase();

                if (lower.endsWith(".yaml") || lower.endsWith(".yml")) {
                    sigmaRule = yamlMapper.readValue(file, ParsedSigmaRule.class);
                } else if (lower.endsWith(".json")) {
                    sigmaRule = jsonMapper.readValue(file, ParsedSigmaRule.class);
                } else {
                    throw new IllegalArgumentException("Unsupported file format: " + lower);
                }
            } else {
                // Treat input as string content
                if (input.trim().startsWith("{")) {
                    // Looks like JSON
                    sigmaRule = jsonMapper.readValue(input, ParsedSigmaRule.class);
                } else {
                    // Assume YAML
                    sigmaRule = yamlMapper.readValue(input, ParsedSigmaRule.class);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to parse Sigma rule: " + e.getMessage(), e);
        }
    }

    public ParsedSigmaRule getSigmaRule() {
        return this.sigmaRule;

    }

}
