# 0027: Summaries rebuilt by day, suspicious-activity rules, and a read-only dashboard

- Status: Accepted
- Date: 2026-12-23

## Context
The brief asks for:
- daily summary tables, recomputed with a 3-day lookback so late events count;
- a suspicious-activity table;
- a Grafana dashboard, all started by `docker compose up`.

Facts that shape the design:
- **Late data.** Events reach `fact_auth_events` late in two ways:
  - Keycloak commits after the event's timestamp; the overlap window covers
    this.
  - The daily reconciliation (00:30) loads yesterday's stragglers.
  Backfills can also change any past day. A summary computed once at midnight
  would miss all of these.
- **The table is partitioned by day** and every row has `event_date`, so "a
  day" is a natural, cheap unit to recompute.
- **Volume.** The live warehouse has about 1,000–3,500 events a day
  (`bench/results/`). Recomputing 3 days is a few thousand rows.
- **The two attacks the simulator produces:**
  - brute force: 40 wrong passwords on one account from one IP in 60 s;
  - password spray: 1 wrong password on each of 15 accounts from one IP in
    2 minutes (added in M7).
  - For comparison, a normal person gives up after at most 3 wrong
    passwords.
- **Data the dashboard must never see:** `raw_events` and
  `quarantine_events.event` hold raw IPs and typed usernames (ADR 0020).

## Decision
1. **Four tables, all keyed by `event_date` first** (migration 005):
   - `summary_logins_hourly`;
   - `summary_user_failures_daily` (failure rate per user, with unknown names
     grouped by their keyed hash);
   - `summary_admin_actions_daily`;
   - `suspicious_activity`.
2. **Rebuild, don't update.** For days `D-2..D`, every table gets a
   `DELETE ... WHERE event_date BETWEEN` and then an `INSERT ... SELECT` from
   the fact table (`sql/summaries/<table>.sql`).
   - All four run in **one REPEATABLE READ transaction**, so they agree with
     each other, and readers see either the old days or the new ones.
   - A **session advisory lock** (`7_201_004`) is taken *before* the
     transaction. A rebuild waiting inside its own REPEATABLE READ transaction
     would hold a stale snapshot, and fail on rows the first rebuild
     replaced.
3. **Schedule.** DAG `auth_events_daily_summary` runs **hourly at :07**,
   with `catchup=False` and one run at a time.
   - The tables are daily-grain, but today's report fills in during the day.
   - Every late or reconciled event reaches the report within the hour, as
     long as it falls in the 3-day lookback.
   - A manual run uses the trigger time (Airflow 3 manual runs have no
     logical date).
4. **Rules** (thresholds are constants in `pipeline/summaries.py`):
   - `brute_force_user`: one account (`user_id`, or the hash of an unknown
     name) fails **≥ 10 times within any 10 minutes**.
     - The window slides (`count(*) OVER (... RANGE BETWEEN '10 min'
       PRECEDING AND CURRENT ROW)`), so attempts on both sides of a clock
       boundary count together.
     - `succeeded_after` marks a successful login within 10 minutes of the
       last failure: the attacker got in.
   - `password_spray_ip`: one `ip_hash` fails on **≥ 5 different accounts
     within any hour**. `COUNT(DISTINCT)` isn't allowed in a window function,
     so each failure is self-joined to the same IP's failures in the hour
     before it. Failures are a few percent of events, and the
     `(ip_hash, event_time)` index exists.
   - `peak` stores the number that crossed the threshold; `failures` stores
     the day's total.
   - **Both rules ignore `user_disabled` failures.**
     - A disabled account fails whatever the password, so those attempts
       are not guessing.
     - On the live stack, the first version flagged `leela.singh92`: 42
       failures, all `user_disabled`, peaking at exactly 10 in 10 minutes.
       It was a resident whose account an admin had disabled on Dec 19, still
       logging in. That was a false positive.
     - Disabled-account attempts stay visible per user
       (`summary_user_failures_daily.user_disabled`, and the dashboard's
       failure-rate table).
     - Test: `test_a_disabled_account_still_being_used_is_not_brute_force`.
5. **Hours in UTC regardless of the session.** The code uses
   `date_trunc('hour', event_time, 'UTC')` (the 3-argument form, PostgreSQL
   12+). The 2-argument form follows the session's TimeZone. In India
   (+05:30) that would cut hours at :30 UTC; a test runs in that zone.
6. **Dashboard.** Grafana 13.4.1 with everything provisioned from files:
   data source, folder and dashboard JSON (`allowUiUpdates: false`: change
   it in git, reviewed like code).
   - Stat tiles query the fact table live for the last 24 hours, always with
     an `event_date` filter for partition pruning.
   - Charts and tables read the summaries.
   - The dashboard states that the data is synthetic.
   - Usage reporting, update checks and the news feed are off.
7. **Read-only role.** Grafana connects as `dashboard_reader`.
   - It has SELECT, granted table by table, on the fact, summary, run, state
     and BigQuery-state tables, and only the non-personal columns of
     `quarantine_events`. Nothing on `raw_events`.
   - The role is created without a password. `python -m pipeline migrate`
     sets one from `DASHBOARD_DB_PASSWORD` (quoted with `sql.Literal`;
     stored as SCRAM).
   - A test runs **every panel query as that role**.

## Alternatives considered
- **Incremental summary updates (add each run's rows to the counters).**
  Rejected:
  - it is not idempotent (a retried run counts twice);
  - distinct counts can't be added up;
  - late rows and backfills would need their own corrections.
  Rebuilding a few days is cheap and always right.
- **Materialized views with `REFRESH MATERIALIZED VIEW CONCURRENTLY`.**
  Rejected: a refresh recomputes the *whole* history every time, not 3 days.
- **Daily schedule only (00:45).** Simpler, but the dashboard would show
  nothing for today and an attack would surface up to a day later. Hourly
  costs a 3-day recompute per hour (milliseconds at this volume).
- **Fixed clock buckets for the rules** (`date_trunc('10 minutes')`).
  Rejected: an attack split across a bucket boundary halves its count and
  slips under the threshold. A test does exactly that.
- **Grafana with the pipeline's own database user.** Rejected: a dashboard
  (or anyone who gets its credentials) could write or delete warehouse data
  and read raw IPs.
- **Alerting from Grafana.** Deferred: the pipeline's own alerts (ADR 0024)
  cover failures. Alerts on `suspicious_activity` are a natural next step
  (SYSTEM_DESIGN, M9).

## Consequences
- **Idempotent.** Rebuilding the same days twice gives identical rows
  (tested). A failed rebuild rolls back completely and leaves the previous
  report (tested).
- **Late events older than 3 days** are loaded into the fact table but don't
  reach the summaries until `python -m pipeline summaries --day D --days N`
  is run (RUNBOOK).
- **Rules work per UTC day.** An attack that spans midnight is judged as two
  halves. Accepted for a demo; a production version would evaluate windows
  across the day boundary.
- **Thresholds are judgment, not measurement.** They are set above the
  simulator's normal behaviour, and a test asserts normal failures flag
  nothing. On real traffic they would need tuning against a known-good
  baseline.
- **One more secret** (`DASHBOARD_DB_PASSWORD`) and an admin login for
  Grafana, both from `.env`.

## How I would explain this in an interview
"Summaries are rebuilt, never incrementally updated. Every hour I delete and
re-insert the last three days of each summary table from the fact table, in
one REPEATABLE READ transaction, so the report is idempotent, consistent
across tables, and picks up late events and backfills automatically. The
suspicious-activity rules use sliding windows, a window function for brute
force and a self-join for password spray, because fixed buckets let an
attack hide across a boundary. Grafana is fully provisioned from git and
reads through a SELECT-only role that can't see raw IPs, and a test runs
every panel query as that role."
