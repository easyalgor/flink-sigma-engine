# Release checklist

This file describes steps and checks to perform when publishing a new release of the Sigma Flink UDF.

Pre-release

- Ensure all tests pass: `mvn clean verify`.
- Update `pom.xml` to a non-SNAPSHOT version (e.g., `1.0.0`) and commit the change.
- Make sure `pom.xml` includes a valid license (Apache-2.0) and `scm` information. The project POM already contains a `<scm>` section. Update the URLs if the repository is under a different org/user.
- Update `CHANGELOG.md` (if present) or the release notes entry describing the changes.
- Ensure no secrets or credentials are committed to the repo.

Creating the release (GitHub)

- Create a signed git tag with the release version: `git tag -s v1.0.0 -m "Release v1.0.0"` and push tags: `git push --tags`.
- Create a GitHub Release pointing to the tag and include release notes and upgrade instructions.

Publishing artifacts (optional, Maven Central / OSSRH)

- If you plan to publish to Maven Central use OSSRH. Typical steps:
  1. Configure `distributionManagement` in `pom.xml` or use your release tooling (Maven Release Plugin, GitHub Actions).
  2. Ensure the POM contains proper `<scm>`, `<licenses>`, and `<developers>` blocks (already present in this project).
  3. Sign artifacts with GPG and upload (or configure CI to do so).

Post-release

- Bump `pom.xml` to the next snapshot version: `1.1.0-SNAPSHOT` and push.
- Update documentation/README with the released version and any user-facing changes.

Notes

- This repo is a library/UDF intended to be distributed as a shaded JAR (the build already uses `maven-shade-plugin`). For Flink usage, prefer distributing the shaded artifact to the cluster or the job's classpath.
