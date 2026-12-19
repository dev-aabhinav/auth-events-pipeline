# 0011: Testing strategy

- Status: Accepted
- Date: 2026-12-19

## Context
Tests must be deterministic (CI must not flake), cover the dangerous cases
(crashes between load and watermark, re-runs, late events, bad rows), and not
need Keycloak running for every change.

## Decision
- **pytest unit tests** (`tests/unit/`): no network, no Docker. The API client
  is tested with **recorded Keycloak responses** (JSON fixtures captured from
  the real server in M1/M2). Time is passed into functions as a parameter
  (`now`) instead of read from the clock, so tests fix it. Random data uses
  fixed seeds.
- **Integration tests** (`tests/integration/`, marker `integration`): run
  against the Docker stack; they cover real Keycloak paging, real PostgreSQL
  transactions and crash injection.
- **DAG import test** in CI (M5): every DAG file imports without errors.

## Alternatives considered
- **Mocking every HTTP call by hand.** Rejected: hand-written fakes drift from
  the real API; recorded fixtures come from the actual server.
- **Only integration tests.** Rejected: slow and need Docker in CI.
- **Freezing time with a library (freezegun/time-machine).** Rejected as the
  default: passing `now` in is simpler to explain; a library can be added later
  if needed.

## Consequences
Unit tests run in seconds; integration tests are run locally before each
milestone is closed, and their results are recorded.

## How I would explain this in an interview
"Unit tests use recorded responses from the real API and an injected clock, so
they are fast and never flaky. The dangerous behaviour, like crashing between
the load and the watermark update, is proven with integration tests on the real
database."
