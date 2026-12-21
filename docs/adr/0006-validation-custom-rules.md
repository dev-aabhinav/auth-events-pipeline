# 0006: Custom Pandas validation rules with a quarantine table

- Status: Accepted
- Date: 2026-12-19

## Context
Bad rows (missing fields, unknown event types, future timestamps, duplicate
keys in a batch, unknown realm/user) must never reach the fact table. Each
failing row must be kept, with the reason and run ID, so it can be fixed and
replayed.

## Decision
A small rule table in code: each rule has an ID, a description and a function
that returns a boolean mask of failing rows. Rows failing any rule go to
`quarantine_events` with every reason that failed and the run ID; passing rows
continue. Rules and their reasons are documented in `docs/DATA_QUALITY.md`.

## Alternatives considered
- **Great Expectations.** Rich reporting. Rejected: heavy dependency and
  configuration for a dozen rules; it validates datasets more naturally than it
  splits rows into pass/quarantine.
- **Pandera.** Neat schema checks. Rejected: good for types, but per-row reason
  codes for quarantine still need custom code.
- **Soda.** Rejected: designed for checks on warehouse tables after loading;
  I want to stop bad rows before loading.

## Consequences
I own about 100 lines of rule code and its tests. Adding a rule = one entry in
the table plus one test with a deliberately bad event.

## How I would explain this in an interview
"Validation is a filter, not just a report: every row either passes or lands in
quarantine with an explicit reason and run ID. A simple rule table made that
easier than bending a framework to it."

## Note added 2026-12-21 (M3)
Refined by ADR 0021: the realm check is a consistency check (the pipeline
cannot read the realm id without `view-realm`), and an **unknown user is not
a quarantine reason**, because deleted users and service accounts produce real
events.
