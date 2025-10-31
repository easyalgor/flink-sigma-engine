# Changelog

All notable changes to this project will be documented in this file.

The format is based on "Keep a Changelog" and follows semantic versioning when releases are created.

## [Unreleased]

- Initial project import and UDF implementation for Sigma rules evaluation in Flink.
- Build and dependency management via `pom.xml` (Java 17, Flink Table API 1.20.x).
- Logging configured with `src/main/resources/log4j2.properties`.

### Planned

- Search for nested fields and field mappings (allow Sigma rules to reference nested JSON fields and logical names).
- Support aggregations (correlations) for counts, windows and joins.
- Field name transformations prior to rule evaluation.
- Support for Sigma modifiers (case-insensitive, regex flags, normalizers).

## [1.0.0] - 2025-10-31

- Initial public release (placeholder). Update the date and list actual release notes when cutting the release.

--
_To release:_ update the `1.0.0` entry with the release date and the precise changes, create a signed git tag, and follow `RELEASE.md`.
