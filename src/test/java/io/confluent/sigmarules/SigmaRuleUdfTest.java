package io.confluent.sigmarules;

import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

import io.confluent.ruleengine.models.SigmaSelection;
import io.confluent.ruleengine.parsers.SigmaRuleParser;
import io.confluent.sigmarules.processor.ConditionProcessor;
import io.confluent.sigmarules.processor.RuleProcessor;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

/**
 * Full coverage tests for RuleProcessor.
 */
public class SigmaRuleUdfTest {

  private Row eval(String ruleJson, String eventJson) {
    SigmaFlinkApp udf = new SigmaFlinkApp();
    return udf.evalTest(ruleJson, eventJson);
  }

  @Test
  public void testFilteringMatchingEventsOnly() {
    String ruleJson = """
          {
            "title": "Long DNS Query",
            "logsource": { "product": "zeek", "service": "dns" },
            "detection": {
              "selection1": { "ip": ["192.149.211", "192.149.213"] },
              "selection2": { "query": "ibomma.com" },
              "condition": "selection1 and ( not selection2 )"
            }
          }
        """;

    SigmaFlinkApp udf = new SigmaFlinkApp();
    List<Row> results = new ArrayList<>();

    String[] events = {
        "{\"query\": \"example.com\", \"ip\": \"192.149.211\"}",
        "{\"query\": \"ibomma.com\", \"ip\": \"192.149.211\"}",
        "{\"query\": \"safe-site.net\", \"ip\": \"192.149.213\"}",
        "{\"query\": \"example.com\", \"ip\": \"10.0.0.5\"}"
    };

    for (String eventJson : events) {
      Row result = udf.evalTest(ruleJson, eventJson);
      if (result != null)
        results.add(result);
    }

    long matchedCount = results.stream()
        .filter(r -> Boolean.TRUE.equals(r.getField(0)))
        .count();

    assertEquals(2, matchedCount, "Only 2 matching events should be emitted");
    results
        .forEach(row -> System.out.println("Collected -> matched=" + row.getField(0) + ", event=" + row.getField(1)));
  }

  @Test
  public void testModifiersCount() {
    String ruleJson = """
          {
            "title": "Long DNS Query",
            "logsource": { "product": "zeek", "service": "dns" },
            "detection": {
              "selection1": { "ip": ["192.149.211", "192.149.213"] },
              "selection2": { "query|contains|re": "ibomma.com" },
              "selection3": { "index|gt": "5" },
              "condition": "selection1 and ( not selection2 )"
            }
          }
        """;

    SigmaRuleParser ruleParser = new SigmaRuleParser(ruleJson, false);
    SigmaSelection selection = new SigmaSelection(ruleParser.getSigmaRule().getDetection());
    ConditionProcessor conditionProcessor = new ConditionProcessor(selection.getCondition());
    RuleProcessor ruleProcessor = new RuleProcessor(conditionProcessor);

    List<List<io.confluent.ruleengine.models.SigmaScalarRule>> rulesList = ruleProcessor
        .getSubRules(selection.getScalarRuleList());

    int modCount = rulesList.stream().flatMap(List::stream)
        .mapToInt(rule -> rule.getModifiers().size()).sum();

    assertEquals(3, modCount, "3 modifiers should be emitted");
  }

  @Test
  public void testContainsModifier() {
    String ruleJson = """
            {
              "title": "Contains Test",
              "logsource": { "product": "zeek", "service": "dns" },
              "fieldMappings": { "dns_name": "$.networking.source_dns" },
              "detection": {
                "selection": { "query|contains": "ibomma" },
                "condition": "selection"
              }
            }
        """;
    Row result = eval(ruleJson, "{\"query\": \"ibomma.com\"}");
    assertTrue((Boolean) result.getField(0), "Should match CONTAINS modifier");
  }

  @Test
  public void testStartsWithModifier() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "domain|startswith": "api." },
                "condition": "selection"
              }
            }
        """;
    Row result = eval(ruleJson, "{\"domain\": \"api.google.com\"}");
    assertTrue((Boolean) result.getField(0), "Should match STARTSWITH modifier");
  }

  @Test
  public void testEndsWithModifier() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "domain|endswith": ".com" },
                "condition": "selection"
              }
            }
        """;
    Row result = eval(ruleJson, "{\"domain\": \"example.com\"}");
    assertTrue((Boolean) result.getField(0), "Should match ENDSWITH modifier");
  }

  @Test
  public void testCaseSensitiveModifier() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "val|cased": "TestCase" },
                "condition": "selection"
              }
            }
        """;
    Row match = eval(ruleJson, "{\"val\": \"TestCase\"}");
    Row noMatch = eval(ruleJson, "{\"val\": \"testcase\"}");
    assertTrue((Boolean) match.getField(0), "Exact case should match");
    assertFalse((Boolean) noMatch.getField(0), "Case mismatch should fail");
  }

  @Test
  public void testRegexModifier() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "path|re": "^/home/[a-z]+$" },
                "condition": "selection"
              }
            }
        """;
    Row match = eval(ruleJson, "{\"path\": \"/home/user\"}");
    Row noMatch = eval(ruleJson, "{\"path\": \"/root/admin\"}");
    assertTrue((Boolean) match.getField(0), "Regex should match");
    assertFalse((Boolean) noMatch.getField(0), "Regex should fail");
  }

  @Test
  public void testCIDRModifierIPv4() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "ip|cidr": "192.168.1.0/24" },
                "condition": "selection"
              }
            }
        """;
    Row inside = eval(ruleJson, "{\"ip\": \"192.168.1.45\"}");
    Row outside = eval(ruleJson, "{\"ip\": \"192.168.2.10\"}");
    assertTrue((Boolean) inside.getField(0), "IP should match within CIDR");
    assertFalse((Boolean) outside.getField(0), "IP outside CIDR should fail");
  }

  @Test
  public void testGTandLTModifiers() {
    String ruleJson = """
            {
              "detection": {
                "gt_sel": { "val|gt": "10" },
                "lt_sel": { "val|lt": "20" },
                "condition": "gt_sel and lt_sel"
              }
            }
        """;
    Row match = eval(ruleJson, "{\"val\": \"15\"}");
    Row noMatch = eval(ruleJson, "{\"val\": \"5\"}");
    assertTrue((Boolean) match.getField(0), "15 > 10 and < 20 should match");
    assertFalse((Boolean) noMatch.getField(0), "5 < 10 should fail");
  }

  @Test
  public void testGTEandLTE() {
    String ruleJson = """
            {
              "detection": {
                "gte": { "val|gte": "10" },
                "lte": { "val|lte": "20" },
                "condition": "gte and lte"
              }
            }
        """;
    Row matchEqual = eval(ruleJson, "{\"val\": \"10\"}");
    Row within = eval(ruleJson, "{\"val\": \"15\"}");
    Row above = eval(ruleJson, "{\"val\": \"25\"}");
    assertTrue((Boolean) matchEqual.getField(0), "Equal to lower bound should match");
    assertTrue((Boolean) within.getField(0), "Within range should match");
    assertFalse((Boolean) above.getField(0), "Above range should fail");
  }

  @Test
  public void testInvalidCIDR() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "ip|cidr": "invalidCIDR" },
                "condition": "selection"
              }
            }
        """;
    Row result = eval(ruleJson, "{\"ip\": \"192.168.1.1\"}");
    assertFalse((Boolean) result.getField(0), "Invalid CIDR should fail safely");
  }

  @Test
  public void testInvalidNumberComparison() {
    String ruleJson = """
            {
              "detection": {
                "sel": { "value|gt": "abc" },
                "condition": "sel"
              }
            }
        """;
    Row result = eval(ruleJson, "{\"value\": \"10\"}");
    assertFalse((Boolean) result.getField(0), "Invalid numeric comparison should fail gracefully");
  }

  @Test
  public void testMissingFieldInEvent() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "nonexistent|contains": "xyz" },
                "condition": "selection"
              }
            }
        """;
    Row result = eval(ruleJson, "{\"field\": \"xyz\"}");
    assertFalse((Boolean) result.getField(0), "Missing event field should not match");
  }

  @Test
  public void testMultipleSelectionsANDCondition() {
    String ruleJson = """
            {
              "detection": {
                "sel1": { "domain|contains": "google" },
                "sel2": { "ext|endswith": ".com" },
                "condition": "sel1 and sel2"
              }
            }
        """;
    Row match = eval(ruleJson, "{\"domain\": \"www.google\", \"ext\": \".com\"}");
    Row noMatch = eval(ruleJson, "{\"domain\": \"www.yahoo\", \"ext\": \".com\"}");
    assertTrue((Boolean) match.getField(0));
    assertFalse((Boolean) noMatch.getField(0));
  }

  @Test
  public void testMultipleSelectionsORCondition() {
    String ruleJson = """
            {
              "detection": {
                "sel1": { "domain|contains": "google" },
                "sel2": { "ext|endswith": ".org" },
                "condition": "sel1 or sel2"
              }
            }
        """;
    Row match1 = eval(ruleJson, "{\"domain\": \"google\", \"ext\": \".xyz\"}");
    Row match2 = eval(ruleJson, "{\"domain\": \"bing\", \"ext\": \".org\"}");
    Row noMatch = eval(ruleJson, "{\"domain\": \"bing\", \"ext\": \".net\"}");
    assertTrue((Boolean) match1.getField(0));
    assertTrue((Boolean) match2.getField(0));
    assertFalse((Boolean) noMatch.getField(0));
  }

  @Test
  public void testRegexCaseInsensitive() {
    String ruleJson = """
            {
              "detection": {
                "selection": { "text|re": "test.*pattern" },
                "condition": "selection"
              }
            }
        """;
    Row match = eval(ruleJson, "{\"text\": \"TESTpattern\"}");
    assertTrue((Boolean) match.getField(0), "Regex should match case-insensitive");
  }

}
