## Sigma Flink Rule Engine UDF

Evaluate Sigma rules against streaming events using Apache Flink. This project provides a Flink Table Function (UDF) that accepts a Sigma rule (YAML or JSON) and an event (JSON), evaluates the rule, and emits whether the event matches.

- **Group/Artifact**: `io.confluent:sigma-flink:1.0-SNAPSHOT`
- **Main UDF class**: `io.confluent.sigmarules.SigmaFlinkApp`
- **Java**: 17
- **Flink**: Table API (`flink-table-api-java`, provided scope)

### Why

Use standardized Sigma rules to filter or enrich logs in Flink SQL/Table API jobs without rewriting detection logic.

---

## Table of Contents

- Overview
- Features
- How it works
- Quickstart (build, test, package)
- Use in Flink SQL
- Use in Java/Table API
- Examples
- Contributing
- Development notes
- Version compatibility
- License

---

## Overview

The UDF emits rows with the schema:

- `match` (BOOLEAN) — whether the event matched the rule condition
- `result` (STRING) — JSON string with the original event and evaluation details (or error)

---

## Features

- Parse Sigma rules from YAML or JSON strings (auto-detected)
- Support for selections and OR-map lists per the Sigma spec
- Powerful selection matching with modifiers: STARTSWITH, ENDSWITH, CONTAINS, CASED, CIDR, GT/GTE/LT/LTE, RE (regex)
- Regex support with inline flags and optional case-insensitive matching by default
- Numeric comparisons (GT/GTE/LT/LTE) when values are parseable as numbers
- CIDR/subnet membership checks for IP address matching
- Condition parsing and evaluation: supports `and`, `or`, `not`, parentheses with correct operator precedence (converted to postfix / RPN internally)
- Default-safe behavior: unknown selection tokens evaluate to false (and are logged)
- Works in Flink SQL via LATERAL TABLE and in Table API/Java
- Emits detailed evaluation results (per-selection match details) as JSON in the `result` field
- Shaded JAR for easy deployment to Flink clusters

---

## How it works

High-level flow:

1. `SigmaFlinkApp.eval(ruleJsonOrYaml, eventJson)` is invoked for each input row
2. `SigmaRuleParser` parses the rule into `ParsedSigmaRule`
3. `SigmaSelection` extracts selection blocks and the condition string
4. `RuleProcessor` evaluates field selections against the event
5. `ConditionProcessor` combines selection results according to the condition
6. The UDF emits `ROW<match BOOLEAN, result STRING>`

Key classes:

- `io.confluent.sigmarules.SigmaFlinkApp` — Flink `TableFunction<Row>` entry point
- `io.confluent.ruleengine.parsers.SigmaRuleParser` — rule parsing (YAML/JSON)
- `io.confluent.ruleengine.models.SigmaSelection` — selection parsing and validation
- `io.confluent.sigmarules.processor.RuleProcessor` — field comparison and results
- `io.confluent.sigmarules.processor.ConditionProcessor` — condition evaluation

---

## Quickstart

Build, test, and package a shaded JAR:

```bash
mvn clean verify
```

Package without tests:

```bash
mvn -DskipTests clean package
```

Artifacts:

- Shaded JAR: `target/sigma-flink-1.0-SNAPSHOT.jar`
- Javadocs JAR also produced by the build

Requirements:

- Java 17+
- Maven 3.8+
- Flink cluster/SQL Client compatible with the Table API version in the POM (currently 1.20.2)

---

## Use in Flink SQL

1. Place the shaded JAR on the Flink SQL Client or cluster classpath
2. Register the UDF:

```sql
CREATE FUNCTION sigma_match
  AS 'io.confluent.sigmarules.SigmaFlinkApp'
  USING JAR 'confluent-artifact://cfa-w135n9';
```

3. Create the even rule table and insert event and the corresponding sigma rule

```sql
CREATE TABLE eventRule (
  `event` STRING,
  `rule` STRING
);

INSERT INTO eventRule VALUES
  ('{"query": "example.com", "ip": "192.149.211", "user":"krishna" "count":"2"}',
   '{"title": "Detect Ibomma", "logsource": {"product": "zeek", "service": "dns"},
     "detection": {"selection1": {"ip": ["192.149.211", "192.149.213"]},
                   "selection2": {"query": { "dname": "ibomma"}},
                   "selection3": {"user": "ravi"},
                   "condition": "selection3 or ( selection3 or ( selection2 and selection1 ) )"}}');
```

3. Call via a lateral table function:

```sql
SELECT e.*, t.`match`,t.`result`
FROM eventRule e,
       LATERAL TABLE(sigma_match(e.rule, e.event)) AS t(`match`,`result`);
```

Notes:

- The UDF auto-detects rule format (JSON vs YAML)
- The `result` string contains the original event and evaluation details

---

## Use in Java/Table API

Call directly (as used in tests):

```java
SigmaFlinkApp udf = new SigmaFlinkApp();
Row row = udf.evalTest(ruleJson, eventJson);
boolean matched = row != null && Boolean.TRUE.equals(row.getField(0));
```

Or register it in your `TableEnvironment` and use in SQL.

---

## Examples

- Unit test showcasing usage: `src/test/java/io/confluent/sigmarules/SigmaRuleUdfTest.java`
- Log4j configuration: `src/main/resources/log4j2.properties`

---

## Contributing

Contributions are welcome! Please:

1. Open an issue to discuss significant changes
2. Fork the repo and create a feature branch
3. Add tests for new behavior
4. Run `mvn clean verify` to ensure PMD and tests pass
5. Submit a pull request with a clear description and rationale

Coding guidelines:

- Java 17, avoid overly short variable names, prefer readability
- Keep control flow simple; avoid unnecessary try/catch
- Add concise comments only where non-obvious context is needed
- Follow existing formatting and avoid unrelated reformatting

---

## Development notes

- Flink dependency is `provided`; ensure your runtime provides a compatible Flink version
- `SigmaRuleParser` accepts rule content strings; file-path based parsing is available in the parser but is not used by the UDF
- `ConditionProcessor` supports `and`, `or`, `not`, and parentheses with precedence

---

## Version compatibility

- Java: 17
- Flink Table API: 1.20.x
- Jackson: 2.18.x
- Kafka JSON Serializer (provided for helpers): 8.0.0

See `pom.xml` for exact versions.

---

## License

Apache License 2.0. See `LICENSE` (or `https://www.apache.org/licenses/LICENSE-2.0`).

## Planned features (roadmap)

We're planning the following enhancements in future releases. These are higher priority items we'd welcome help implementing via feature branches and pull requests:

1. Search for nested fields / field mappings — allow Sigma rules to reference nested JSON fields and provide a configurable field-mapping layer so rules can be written against logical field names.
2. Support aggregations (correlations) — enable correlating events over time (counts, windows, joins) so Sigma detections can express aggregated conditions.
3. Field name transformations — support transforming input field names according to mappings (normalize, rename) before rule evaluation.

If you'd like to work on any of these, open a feature branch named `feature/<short-feature-name>` and submit a PR against `main` following the contribution guidelines in `CONTRIBUTING.md`.

## Contributing

We welcome contributions. Please read `CONTRIBUTING.md` for the developer workflow, branch naming, testing, and PR guidance.

Quick checklist for contributors:

- Fork the repo and create a branch named `feature/<short-feature-name>`.
- Add tests for new behavior (unit tests under `src/test/java`).
- Run `mvn -DskipTests=false clean verify` and ensure PMD passes. The project uses PMD rules and will fail the build on violations.
- Open a Pull Request with a clear description and link to any related issue.

Maintainers: please ensure releases are cut from a non-SNAPSHOT version and include a signed Git tag. See `RELEASE.md` for a release checklist.
