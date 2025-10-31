package io.confluent.sigmarules.processor;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.slf4j.LoggerFactory;

import io.confluent.ruleengine.enums.SigmaModifier;
import io.confluent.ruleengine.models.EventResult;
import io.confluent.ruleengine.models.SigmaScalarRule;
import io.confluent.sigmarules.models.EventWrapper;
import org.slf4j.Logger;

public class RuleProcessor {

    private final ConditionProcessor conditionParser;

    private static final Logger logger = LoggerFactory.getLogger(RuleProcessor.class);

    public RuleProcessor(ConditionProcessor conditionParser) {
        this.conditionParser = conditionParser;
    }

    public List<List<SigmaScalarRule>> getSubRules(Map<String, List<SigmaScalarRule>> rules) {
        List<List<SigmaScalarRule>> subRules = new ArrayList<>();

        for (Map.Entry<String, List<SigmaScalarRule>> parentRule : rules.entrySet()) {
            List<SigmaScalarRule> subRule = parentRule.getValue();
            subRules.add(subRule);
        }
        return subRules;
    }

    public EventResult process(Map<String, List<SigmaScalarRule>> rules, EventWrapper eventWrapper)
            throws InterruptedException {
        LinkedHashMap<?, ?> event = eventWrapper.getEvent();
        EventResult eventResult = new EventResult(event, this.conditionParser);
        // ✅ Iterate through each rule group (like selection_webdav,
        // selection_executable)
        for (Map.Entry<String, List<SigmaScalarRule>> parentRule : rules.entrySet()) {

            String ruleKey = parentRule.getKey();
            List<SigmaScalarRule> subRules = parentRule.getValue();
            List<Map<String, Boolean>> subResultList = new ArrayList<>();

            for (SigmaScalarRule subRule : subRules) {
                boolean match = false;

                if (event.containsKey(subRule.getBaseFieldName())) {
                    logger.info("Event doesn't contain key provided in the selection");
                }

                // Use base field name to look up the event value
                Object eventValue = event.get(subRule.getBaseFieldName());

                if (eventValue != null) {

                    if (subRule.getFieldValue() instanceof String && eventValue instanceof String) {

                        if (subRule.getModifiers().size() > 0) {
                            match = modfierProcessor(subRule, eventValue.toString());
                        } else {
                            match = subRule.getFieldValue().equals(eventValue);
                        }

                    } else if (subRule.getFieldValue() instanceof List<?> && eventValue instanceof String) {

                        List<?> ruleList = (List<?>) subRule.getFieldValue();

                        match = ruleList.stream()
                                .anyMatch((val) -> {
                                    return val instanceof String && val.equals(eventValue);
                                });
                    }

                } else {

                    match = false;
                }
                subResultList.add(Map.of(subRule.getBaseFieldName(), match));

            }

            eventResult.putResults(ruleKey, subResultList);

        }

        return eventResult;
    }

    private boolean modfierProcessor(SigmaScalarRule subRule, String eventValue) {
        String ruleValue = subRule.getFieldValue().toString();

        return subRule.getModifiers().stream().anyMatch((modifier) -> {
            switch (modifier) {
                case STARTSWITH:
                    // Checks: eventValue starts with val
                    return eventValue.toString().startsWith(ruleValue.toString());

                case ENDSWITH:
                    // Checks: eventValue ends with val
                    return eventValue.toString().endsWith(ruleValue.toString());

                case CONTAINS:
                    // Checks: eventValue contains val anywhere
                    return eventValue.toString().contains(ruleValue.toString());

                case CASED:
                    return ruleValue instanceof String && ruleValue.equals(eventValue);

                case CIDR:
                    return handleCidr(ruleValue, eventValue);

                case GT:
                    // numeric > comparison (if parseable as Number)
                    try {
                        double eventNum = Double.parseDouble(eventValue.toString());
                        double ruleNum = Double.parseDouble(ruleValue.toString());
                        return eventNum > ruleNum;
                    } catch (Exception e) {

                        logger.warn(
                                "GT modifier failed for values: " + eventValue + ", "
                                        + ruleValue,
                                e);
                        return false;
                    }

                case GTE:
                    // numeric >= comparison
                    try {
                        double eventNum = Double.parseDouble(eventValue.toString());
                        double ruleNum = Double.parseDouble(ruleValue.toString());
                        return eventNum >= ruleNum;
                    } catch (Exception e) {
                        logger.warn(
                                "GTE modifier failed for values: " + eventValue + ", "
                                        + ruleValue,
                                e);
                        return false;
                    }

                case LT:
                    // numeric < comparison
                    try {
                        double eventNum = Double.parseDouble(eventValue.toString());
                        double ruleNum = Double.parseDouble(ruleValue.toString());
                        return eventNum < ruleNum;
                    } catch (Exception e) {
                        logger.warn(
                                "LT modifier failed for values: " + eventValue + ", "
                                        + ruleValue,
                                e);
                        return false;
                    }

                case LTE:
                    // numeric <= comparison
                    try {
                        double eventNum = Double.parseDouble(eventValue.toString());
                        double ruleNum = Double.parseDouble(ruleValue.toString());
                        return eventNum <= ruleNum;
                    } catch (Exception e) {
                        logger.warn(
                                "LTE modifier failed for values: " + eventValue + ", "
                                        + ruleValue,
                                e);
                        return false;
                    }

                case RE:
                    return handleRegex(ruleValue, eventValue, subRule);
                default:
                    logger.info(
                            "No valid modifier found, returning default value false");
                    return false;
            }
        });

    }

    private boolean handleCidr(Object val, Object eventValue) {

        try {
            String cidr = val.toString();
            String ip = eventValue.toString();

            // Split the CIDR (e.g., "192.168.1.0/24")
            String[] parts = cidr.split("/");
            if (parts.length != 2) {
                logger.warn("Invalid CIDR format: {}", cidr);
                return false;
            }

            String cidrIp = parts[0];
            int prefixLength = Integer.parseInt(parts[1]);

            // Convert both IPs to byte arrays
            InetAddress cidrAddress = InetAddress.getByName(cidrIp);
            InetAddress targetAddress = InetAddress.getByName(ip);

            // Handle only if both are same family (IPv4 or IPv6)
            if (cidrAddress.getClass() != targetAddress.getClass()) {
                logger.warn("CIDR and IP version mismatch: {} vs {}", cidrIp, ip);
                return false;
            }

            byte[] cidrBytes = cidrAddress.getAddress();
            byte[] targetBytes = targetAddress.getAddress();

            // Create netmask
            int maskBits = prefixLength;
            byte[] mask = new byte[cidrBytes.length];

            for (int i = 0; i < mask.length; i++) {
                int bits = Math.min(8, maskBits);
                mask[i] = (byte) (0xFF << (8 - bits));
                maskBits -= bits;
                if (maskBits <= 0)
                    break;
            }

            // Apply mask and compare
            for (int i = 0; i < mask.length; i++) {
                if ((cidrBytes[i] & mask[i]) != (targetBytes[i] & mask[i])) {
                    return false;
                }
            }

            return true;
        } catch (Exception e) {
            logger.warn("CIDR modifier match failed", e);
            return false;
        }

    }

    private boolean handleRegex(Object val, Object eventValue, SigmaScalarRule subRule) {
        try {
            boolean caseSensitive = subRule.getModifiers()
                    .contains(SigmaModifier.CASED);
            String regex = val.toString();

            boolean hasInlineFlag = regex.matches("^\\(\\?[idmsuxU-]+.*");

            Pattern pattern;

            if (caseSensitive || hasInlineFlag) {
                // Use as is (respect inline flags or case-sensitive rule)
                pattern = Pattern.compile(regex);
            } else {
                // No case flag provided, add case-insensitive
                pattern = Pattern.compile(regex, Pattern.CASE_INSENSITIVE);
            }

            return pattern.matcher(eventValue.toString()).matches();
        } catch (Exception e) {
            logger.warn("RE modifier regex failed", e);
            return false;
        }

    }
}
