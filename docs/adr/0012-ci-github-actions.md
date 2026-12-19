# 0012: GitHub Actions for CI

- Status: Accepted
- Date: 2026-12-19

## Context
Every push to `main` should be checked automatically; the repo is on GitHub.

## Decision
One workflow, `.github/workflows/ci.yml`: ruff lint, ruff format check, mypy
(strict), pytest unit tests on Python 3.12, with pip caching, read-only
permissions and cancellation of superseded runs. A DAG import job is added in M5.
Tool versions are pinned exactly in `pyproject.toml`.

## Alternatives considered
- **GitLab CI / CircleCI / Jenkins.** Rejected: extra accounts or servers; the
  code is already on GitHub.
- **pre-commit hooks only.** Rejected: they run only on my machine and can be
  skipped; CI is the shared check. (They can be added later as a convenience.)

## Consequences
A green badge in the README means lint, types and unit tests pass on the
pushed commit.

## How I would explain this in an interview
"CI runs lint, strict type-checking and unit tests on every push, with pinned
tool versions so a result is reproducible."
