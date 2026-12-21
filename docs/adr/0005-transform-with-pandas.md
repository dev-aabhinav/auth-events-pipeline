# 0005: Pandas for transforms

- Status: Accepted
- Date: 2026-12-19

## Context
Each 15-minute window holds hundreds to a few thousand events (synthetic
traffic). The transform flattens nested JSON (`details`, admin
`representation`), converts epoch milliseconds to UTC timestamps, joins a user
lookup, tags events and hashes IPs.

## Decision
Use **pandas** (3.x) in the `pipeline.transform` module, with pure functions
that take and return DataFrames.

## Alternatives considered
- **Polars.** Faster and stricter typing. Rejected: at this volume speed does not
  matter, and pandas is what most interviewers know.
- **PySpark.** Rejected: a cluster framework for kilobytes of data is the wrong
  tool; discussed as the scaling path in SYSTEM_DESIGN.md.
- **SQL-only ELT** (land JSON, transform in the warehouse). Attractive and
  common with dbt. Rejected for now: validation with per-row quarantine reasons
  and IP hashing with a secret key are clearer in Python, and I want the same
  clean rows to go to both PostgreSQL and BigQuery.

## Consequences
Whole window held in memory: fine for thousands of rows, documented limit for
millions. `pd.json_normalize` handles nested fields; types are set explicitly
so behaviour does not depend on pandas' type guessing.

## How I would explain this in an interview
"The data per run is small, so I optimised for readability and testability.
Pandas lets me write each step as a small pure function with a unit test. If
volume grew 1000x I would move the transform to Spark or into SQL."

## Note added 2026-12-21 (M3)
The transform extracts nested fields with small explicit functions
(`_stage_user`, `_stage_admin`) instead of `pd.json_normalize`: user and admin
events nest different fields, and each field needs a lenient conversion (a
wrong type becomes NA so validation can quarantine it). Pandas does the
column work: dtypes, time conversion, validation masks, lookups.
