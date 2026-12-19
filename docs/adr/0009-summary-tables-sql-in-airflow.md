# 0009: Summary tables as plain SQL run by Airflow

- Status: Accepted
- Date: 2026-12-19

## Context
DAG 2 builds daily summaries (logins per hour, failure rate per user, admin
actions, suspicious activity) for the last few days (lookback), replacing those
days each time so late events are reflected.

## Decision
SQL files in `sql/`, run by Airflow tasks. Each recompute does
`DELETE FROM summary WHERE day BETWEEN :start AND :end; INSERT ... SELECT ...`
in **one transaction**, so readers never see a half-replaced day and a re-run
gives the same result.

## Alternatives considered
- **dbt-core.** The industry standard for SQL models, with tests and lineage.
  Rejected for now: five summary queries do not justify a second tool and its
  project structure; I can explain how these would become incremental dbt models
  (`incremental_strategy='delete+insert'`) as the scaling path.
- **Pandas for summaries.** Rejected: aggregation belongs where the data is; it
  avoids pulling the fact table into memory.

## Consequences
I write the delete+insert logic myself, which makes the idempotency visible.

## How I would explain this in an interview
"Each summary day is recomputed by deleting and re-inserting it inside one
transaction. That is idempotent, and with a 3-day lookback late events show up
in the summaries without any special handling."
