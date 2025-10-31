# Contributing

Thanks for your interest in contributing to Sigma Flink UDF!

Please follow these guidelines to make collaboration smooth and efficient.

Branching

- Create a branch from `main` named `feature/<short-feature-name>` for new features or `fix/<short-bug>` for fixes.
- Keep changes focused and open a separate PR per logical change.

Developer workflow

- Run tests locally: `mvn clean verify` (the project enforces PMD rules during `verify`).
- Add unit tests for new behavior in `src/test/java`.
- Follow existing code style and keep the API stable when possible.

Pull Requests

- Ensure the PR description explains the problem, the solution, and any backward-compatibility concerns.
- Link related issues if any.
- CI should pass (build, PMD, and tests).

Code ownership & reviews

- Expect at least one maintainer review before merging.
- Be responsive to review comments; maintainers may request small changes before merging.

License and CLA

- This repository is licensed under the Apache License 2.0. By contributing, you agree your contribution will be licensed under the project license.

Contact

- For larger design discussions open an issue first describing the proposed change.

Thank you for helping improve this project!
