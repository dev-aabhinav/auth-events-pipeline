# System design

How this pipeline is designed: the requirements, the design that meets them,
the failure cases, and how it would change at a larger scale. It is written
the way you would present it in a system-design interview.
- Component details: [ARCHITECTURE.md](ARCHITECTURE.md).
- Decisions with their alternatives: [adr/](adr/README.md).
- Every number below is measured, with its source. Nothing is an estimate.
  All data is synthetic.

## 1. Problem
An identity server (Keycloak) records every login, failed login, token
refresh, logout and admin change. Those events are useful for three things:
- security: brute force, password spraying;
- operations: login volume, failure rates;
- audit: who changed which account.

Keycloak isn't built for any of them. It keeps events for 7 days, its API
only lists events, and it has no aggregates. The pipeline copies the events
into a warehouse that is **complete, exactly-once and queryable**, then
builds summaries and detections on top.

**Plain English.** The guard's logbook at the hostel gate is thrown away
after a week. A clerk copies it every 15 minutes into permanent registers,
one book per day. The warden writes a report from the registers, and the
notice board shows the report.

## 2. Requirements
**Functional**
1. Extract user and admin events incrementally from Keycloak's REST API.
2. Keep every raw response, so any run can be replayed.
3. Transform: UTC times, usernames, category tags, keyed-hash IPs
   (pseudonymised).
4. Validate every row; failures go to a quarantine table with every rule
   they broke.
5. Load into a day-partitioned PostgreSQL fact table, optionally copied to
   BigQuery.
6. Rebuild daily summaries and a suspicious-activity table (brute force,
   password spray) so late events are counted.
7. Show it on a dashboard. Support backfills of any past range Keycloak
   still holds.

**Non-functional**
- **Exactly-once in the warehouse.** No duplicates after retries, overlaps,
  re-runs or crashes; no gaps.
- **Late data.** Events committed after their timestamp must still be
  loaded.
- **Freshness.** Minutes, not hours.
- **Operability.** Retries, alerts, a runbook, metrics per run, and one
  command to start everything.
- **Privacy.** Raw IPs only in the raw table (30-day retention); the
  dashboard's role can't read them.
- **Honesty.** Every claim backed by a measured run.

**Out of scope:** real-time (sub-second) detection, multiple Keycloak
clusters, and production hosting (ADR 0013: local Compose plus a recorded
demo).

## 3. High-level design
```mermaid
flowchart LR
    KC[Keycloak<br/>events API] -->|every 15 min:<br/>watermark − 10 min .. interval end| EX[extract<br/>page by time]
    EX --> RAW[(raw_events<br/>one row per page)]
    RAW --> TR[transform + validate<br/>pandas]
    TR -->|bad rows| Q[(quarantine_events)]
    TR -->|good rows| ST[staging]
    ST -->|INSERT … ON CONFLICT<br/>+ watermark, one transaction| F[(fact_auth_events<br/>partition per day)]
    F -.->|changed days, load job| BQ[(BigQuery copy)]
    F -->|hourly: rebuild last 3 days| S[(summaries +<br/>suspicious_activity)]
    S -->|SELECT-only role| G[Grafana]
    F --> G
```

| Concern | Design | Why (ADR) |
|---|---|---|
| Orchestration | Airflow 3, DAG 1 every 15 min (extract → load), DAG 2 hourly (summaries), maintenance daily | Retries, backfills, history and alerts come for free; logic stays in plain Python (0001, 0003, 0024) |
| Incremental read | Watermark = end of the last loaded window; each run reads from watermark − 10 min | Re-reading the last 10 minutes catches events committed late (0018) |
| Gaps | The watermark only moves forward, and only from a window that starts at or before it | A failed or skipped run can't be jumped over (0025) |
| Replay | Every API page stored in `raw_events` | Transform bugs are fixed by replaying, not by re-reading Keycloak (0019) |
| Dedup | Event key `<stream>:<keycloak id>`; primary key `(event_date, event_key)`; `ON CONFLICT DO UPDATE … WHERE content IS DISTINCT FROM` | Re-reads cost nothing and real changes are counted (0017, 0022) |
| Atomicity | Rows and watermark in one transaction | A crash keeps both or neither (0023) |
| Storage | PostgreSQL, one partition per day | Day queries read one partition; retention drops whole partitions (0007) |
| Late data in reports | Summaries delete and re-insert the last 3 days, every hour | Idempotent, and late events count automatically (0027) |
| Detection | Sliding 10-minute window per account; 1-hour distinct-account count per IP | Clock buckets would split an attack across a boundary (0027) |
| Privacy | Keyed hash of IPs and unmatched usernames; read-only dashboard role | Pseudonymised analytics; least privilege (0020, 0027) |
| Cloud copy | BigQuery partition replaced per changed day by a load job | The free sandbox has no DML; replacing a day is idempotent (0026) |

## 4. Correctness
The core claim: **every Keycloak event ends up in the fact table exactly
once, or in quarantine.** How each risk is handled:

| Risk | Mechanism | Evidence |
|---|---|---|
| Overlapping windows read an event twice | Primary key + `ON CONFLICT`; re-reads come back "unchanged" | M8: the same hour run twice gave 0 inserted, 6,184 unchanged |
| A crash between writing rows and moving the watermark | One transaction | M8: killed with `os._exit(9)` at 4 checkpoints on 6,586 events; nothing kept each time; the rerun loaded all once |
| An event committed late (≤ 10 min) | Overlap window | M8: an event 2 min behind the watermark was loaded by the next run |
| An event later than the overlap | Reconcile against Keycloak, then a backfill | M8: 15 events 23 min to 3½ days behind were found and loaded, exactly 5 per backfill |
| A skipped or failed run | Airflow retries; the watermark never jumps a gap | M5: a run failed 3 times, then succeeded on try 4 |
| A transform bug | Quarantine, then replay from `raw_events` | M3/M4: replays inserted only what was missing |
| Bad input | 16 validation rules; quarantine with every rule broken | M8: 50 of 50 injected bad events quarantined with exactly the expected rules |

End state after the 4-hour M8 session: Keycloak's 44,172 events = 44,122
loaded + 50 quarantined, with 0 duplicates, 0 missing and 0 extra
(`bench/results/2026-12-23-m8-measurements/`). That is checked key by key
against Keycloak's own tables, not the pipeline's counters.

## 5. Performance (measured, one machine)
All on 4 vCPU and 15.7 GiB RAM with every service in Docker Compose, during
the M8 4-hour session:

| | Normal runs | Spike runs (10× traffic) |
|---|---|---|
| Rows inserted per 15-minute run | p50 760, max 836 | p50 5,563, max 5,740 |
| Seconds per run (pipeline work) | p50 1.37, max 1.49 | p50 2.60, max 3.26 |

- Event to warehouse: p50 5.9 min, p95 13.3 min. Most of it is the
  15-minute schedule, not processing.
- Backfill: 11,805 events in 2.31–2.56 s.
- The slowest dashboard query p95: 13.8 ms.

**What this does and doesn't show.** It shows the design keeps up with its
own synthetic load with a lot of headroom: about 3 s of work in a 15-minute
interval. It does **not** show behaviour at production volumes. Those were
never measured, so this document gives no numbers for them.

## 6. Failure modes and operations
| Failure | What happens | Recovery |
|---|---|---|
| Keycloak down | Extract fails; Airflow retries, then alerts (webhook) | The next successful run reads from the unchanged watermark (M5: self-healed) |
| Warehouse down | Load fails; the transaction never commits | Same: retry; nothing partial to clean up |
| Process killed mid-load | The transaction rolls back | The next run redoes the window |
| Event > 10 min late | Not loaded by the scheduled run | The daily maintenance DAG reconciles yesterday; manual backfill (RUNBOOK) |
| Partition missing for a day | Rows go to the default partition, and a health check flags it | RUNBOOK "Rows in the default partition" |
| Older than the summaries lookback | Report stale for that day | `pipeline summaries --day D --days 1` |
| Keycloak's 7-day expiry | Events older than 7 days are gone at the source | The warehouse is the long-term copy; backfill only within 7 days |

**Observability:**
- `pipeline_runs` stores counts and per-step seconds for every run.
- The dashboard shows minutes behind, events per run and quarantine counts.
- Airflow alerts after the last retry.
- `bench/m8/reconcile.py` is the ground-truth check.

## 7. Scaling: what would change, and why
Not measured. These are design directions, in the order the bottlenecks
would appear:
1. **Polling the events API.** Paging by time through a REST API costs a
   query on Keycloak's database per page. With many more events, switch to
   **push**: a Keycloak event-listener SPI writing to a queue (Kafka, Pub/Sub).
   The pipeline then consumes from the queue. The idempotent load, event key
   and partitioning stay exactly as they are: they don't care where the rows
   come from.
2. **One pandas process.** The transform holds a run's events in memory.
   Larger runs: shorter intervals first, then chunked transforms, then a
   distributed engine. The validation rules are plain functions over columns,
   so they port.
3. **One PostgreSQL warehouse.** Day partitions keep queries and retention
   cheap. For much more history or many analysts, make BigQuery the primary
   store. Its copy already replaces whole day partitions, so it is idempotent
   by design. PostgreSQL would then be a staging area.
4. **Detection latency.** Today it is up to about an hour (15-minute loads,
   hourly rebuild). Real-time blocking would need stream processing on the
   queue from point 1. The SQL rules (sliding windows) map directly onto
   streaming windows.
5. **Airflow LocalExecutor.** Fine for a few short tasks. More DAGs or
   heavier tasks would need the Celery or Kubernetes executor; the DAGs stay
   thin.

## 8. Security and privacy
- **No real people.** The simulator's identities and TEST-NET IPs are
  synthetic.
- **IPs.** Keyed-hashed (HMAC) before the fact table; raw IPs only in
  `raw_events`, dropped after 30 days.
- **Least privilege.** Grafana uses `dashboard_reader`, which has SELECT on
  named tables and safe columns only, and nothing on raw data.
- **Secrets.** All from `.env` (git-ignored) or Airflow connections;
  `.env.example` has placeholders only (ADR 0014). `deploy/vm/make_env.py`
  generates them where they're used.
- **Network exposure (ADR 0029).** Every port binds to 127.0.0.1 by default,
  because Docker's published ports bypass host firewalls. On the public demo
  VM only Grafana is exposed, as an anonymous read-only viewer with every
  login method off. Its role has a 5 s statement timeout and 10 connections
  at most, since a viewer can send its own SELECT. Tested: a 30 s query was
  cancelled at 5.0 s, and `raw_events` was denied.

## 9. Trade-offs I would revisit
- **Detection thresholds were tuned against the simulator.** M8 showed the
  sensitivity to traffic shape: the old spike mode produced 24 false
  brute-force findings. ADR 0028 makes spikes add people, not speed. The same
  4-hour session then produced 0 false findings, with the same 4 of 5
  attacks flagged (`bench/results/2026-12-23-m9-spike-crowd/`). A real
  deployment would tune against real traffic and probably compare each
  account with its own baseline.
- **Windows don't cross midnight.** This is simpler per-day logic, but an
  attack at 23:55–00:05 is judged as two halves (ADR 0027).
- **Polling plus overlap** was right for a REST-only source. With a queue it
  becomes unnecessary.
