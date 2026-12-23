M8 measurements, 2026-12-23 (UTC)
==================================

All data is synthetic: the simulator's 60 invented residents, invented staff
and TEST-NET IP addresses. No real person's data is involved.

Machine: 4 vCPU, 15.7 GiB RAM, Linux 6.18.44-fc-v5705, Docker 29.9.3,
Python 3.13.18, PostgreSQL 18.7 (warehouse), Keycloak 26.8.3, Airflow 3.4.1
(LocalExecutor). Everything runs on this one machine in Docker Compose.
Each output file also starts with its own time and the machine line.

Settings: SIM_RESIDENTS=60, SIM_VISITS_PER_MINUTE=20 (normal traffic, always
on), EXTRACT_OVERLAP_MINUTES=10, the incremental DAG every 15 minutes, the
summaries DAG at :07 with a 3-day lookback.

All commands run from the repository root with the stack up
(`docker compose up -d`). The bench scripts use `PYTHONPATH=. .venv/bin/python -m bench.m8.<name>`.


1. Long session: 12:45-16:45 UTC (4 hours)
------------------------------------------
Command (12:38 UTC):
    setsid nohup bench/m8/session.sh 2026-12-23T12:45:00Z 4 \
        bench/results/2026-12-23-m8-measurements/session_log.tsv &

Normal traffic all the time, plus, each hour: spike (10x the rate for 10
minutes), brute-force (1 minute, 40 attempts), and once a spray (2 minutes).
session_log.tsv  when each scenario ran (UTC) and the simulator's own counts.

Volume: 31,691 events loaded with event times in the session window
(16 scheduled runs, 4 of them peak runs).

run_stats.txt
    python -m bench.m8.run_stats --from 2026-12-23T12:45:00+00:00 \
        --to 2026-12-23T16:45:00+00:00 --session-log .../session_log.tsv
    - One line per scheduled run, then p50/p95/max per class:
      - "spike": the run's interval holds the spike;
      - "after_spike": only its 10-minute overlap re-reads the spike;
      - "normal": neither.
    - Classes come from session_log.tsv, not from the counts.
    - With n = 4 or 8 or 16, nearest-rank p95 equals the max.
    - "wall" is finished_at - started_at in pipeline_runs: the pipeline's
      own work inside the Airflow task, without the scheduler's start-up
      delay.
    Results:
    - 16 of 16 runs succeeded on the first try.
    - Rows inserted per run:
      - normal: p50 760, max 836;
      - spike: p50 5,563, max 5,740.
    - Events extracted per run (including overlap re-reads): normal p50
      1,294; spike p50 6,079; after_spike p50 6,181.
    - Seconds per run:
      - normal: p50 1.366, p95 1.490;
      - spike: p50 2.604, p95/max 3.257;
      - all 16: p50 1.490, p95 3.257.
    - Seconds per step, all 16 runs (p50 / p95): extract 0.165 / 0.791,
      user lookup 0.021 / 0.033, transform 0.190 / 0.438, load 0.098 / 0.274.
    - Load latency (loaded_at - event_time, rows first inserted by these
      runs, n = 31,691): p50 5.9 min, p95 13.3 min, max 17.1 min. The max is
      the injected late events of case a, below.
    - Quarantine share: 50 of 31,741 distinct events (0.158%). All 50 are the
      known-bad events injected below; organic traffic had 0 quarantined.
      By rule: invalid_ip 10, missing_client_id 10, and 5 each for
      error_without_code, invalid_user_id, missing_actor, missing_session_id,
      missing_user_id, unknown_admin_operation, unknown_event_type. (The
      two-rule case counts under both of its rules.)

2. Known-bad events, end to end through Keycloak
------------------------------------------------
injected_bad.json
    python -m bench.m8.inject bad --per-case 5 --out .../injected_bad.json
    (13:02:07 UTC)
    - 50 events written straight into Keycloak's event tables: 10 cases,
      5 each (one case breaks two rules).
    - The rules Keycloak makes impossible to break are listed in the file
      with the reason.
inject_check_1_after_1315_run.txt, inject_check_3_after_session.txt
    python -m bench.m8.inject check .../injected_bad.json .../injected_late_*.json
    - All 50 were quarantined with exactly the expected rule ids; 0 were
      loaded.
    - The 13:15 run recorded rows_quarantined = 50.

3. Late-arriving events
-----------------------
injected_late_*.json
    python -m bench.m8.inject late --label <case> --at <time> --count 5 --out ...
    (13:02:35-13:02:42 UTC; both watermarks were at 13:00)
    - Case a: event time 12:58, inside the next run's overlap (from 12:50).
    - Case b: 12:37, outside the overlap.
    - Case c: Dec 21 09:20, inside the summaries' 3-day lookback.
    - Case d: Dec 19 22:20, outside the lookback.
reconcile_1_after_injection_before_run.txt
    python -m bench.m8.reconcile   (13:03 UTC): 20 missing, as expected.
inject_check_1_after_1315_run.txt
    - a: all 5 loaded by the 13:15 run, 17.0-17.1 minutes after their event
      time.
    - b, c, d: not loaded (missed by design).
late_repair_backfill.txt
    docker compose run --rm pipeline run --backfill --start ... --end ... --run-id m8-late-{b,c,d}
    Each backfill inserted exactly 5 (611, 1,257 and 1,206 unchanged); the
    watermarks stayed at 13:15.
reconcile_2_after_repair.txt
    0 missing, 0 duplicates.
late_summary_before.txt, late_summary_after.txt
    summary_logins_hourly:
    - Dec 21 09:00: 452, then 457 after the scheduled 14:07 rebuild.
    - Dec 19 22:00: 51, still 51 after the 14:07 rebuild (outside the
      lookback); 56 after the manual run
      `docker compose run --rm pipeline summaries --day 2026-12-19 --days 1`.

4. Re-runs and crashes
----------------------
rerun_same_window.txt
    docker compose run --rm pipeline run --backfill --start 2026-12-23T12:00:00Z \
        --end 2026-12-23T13:00:00Z --run-id m8-rerun-{1,2}
    - Both runs: 6,184 extracted, 0 inserted, 6,184 unchanged.
    - Afterwards the fact table held 18,795 rows and 18,795 distinct keys.
backfill_and_crash_{1,2,3}.txt  (12:42-12:43 UTC, three times)
    python -m bench.m8.backfill --start 2026-12-19T00:00:00+00:00 \
        --end 2026-12-23T12:30:00+00:00 \
        --crash-start 2026-12-23T08:00:00+00:00 --crash-end 2026-12-23T10:30:00+00:00
    Uses scratch databases warehouse_bench and warehouse_crash on the same
    server; the live warehouse is untouched.
    - Backfill: 11,805 events (every event Keycloak held up to 12:30), one
      run per UTC day.
      - Time: 2.56 s, 2.31 s and 2.55 s over the 3 runs (4,604-5,108
        events/s).
      - Reconcile: 0 duplicates, 0 missing, 0 extra.
      - The same backfill again: 0 inserted, 11,805 unchanged, 2.23-2.35 s.
    - Crash: 6,586 real events.
      - A child process was killed with os._exit(9) at each load
        checkpoint: partitions_created, staged, upserted (after the upsert,
        before the watermark update) and watermark_moved (before commit).
        Every time, nothing was kept: 0 rows, no watermark, no staging
        table.
      - The next load inserted 6,586; one more load left 6,586 unchanged.
      - Reconcile: 0 duplicates, 0 missing.
crash_and_rerun_tests.txt
    .venv/bin/python -m pytest -v -p no:cacheprovider -m integration \
        tests/integration/test_load.py tests/integration/test_extract_pipeline.py \
        tests/integration/test_bigquery_sync.py
    38 passed. This covers the crash-at-each-checkpoint and killed-process
    tests, load twice, overlapping runs, late events in the overlap, and the
    BigQuery copy against a fake client.

5. Final state after the session
--------------------------------
reconcile_3_after_session.txt  (16:47 UTC)
    - Keycloak 44,172 events; loaded 44,122; quarantined 50.
    - 0 duplicates, 0 missing, 0 extra.
    - The fact table: 44,122 rows, 44,122 distinct keys.

6. Dashboard queries
--------------------
dashboard_queries.txt
    python -m bench.m8.dashboard_queries --repeat 20   (16:47 UTC, 3-day range)
    - All 12 panel queries ran as dashboard_reader.
    - p50 0.17-11.01 ms; slowest p95 13.81 ms (Logins, 24 h).
    - The three fact-table queries read 2 of 5 daily partitions (pruning).

7. Detection during the session (functional, with a finding)
------------------------------------------------------------
detections_during_session.txt, detections_analysis.sql, detections_analysis.txt
- Brute force: the 4 brute-force runs against enabled accounts on Dec 23
  were all flagged, with peaks of 40-45 failures in 10 minutes. That is 3 in
  the session plus 1 from the morning.
  - The 14:20 run hit an account the simulator had already disabled: 42
    user_disabled failures. It was not flagged, by design (rule excludes
    user_disabled since M7).
- Spray: the 14:35 spray was flagged (12 accounts from one IP).
- FINDING: 24 more brute_force_user findings for ordinary accounts (peaks
  10-17). Every one of them has its peak 10-minute window overlapping a
  spike.
  - Cause: spike mode replays the normal mix at 10x the rate over the same
    60 residents, so each resident makes about 33 visits in 10 minutes and
    ordinary typos reach the threshold of 10.
  - No false positive peaked outside a spike.
  - Not changed in M8: this needs a decision (make spikes add people rather
    than speed, or change the rule).

8. Not measured yet
-------------------
- Real BigQuery: not connected (sandbox not set up), so BigQuery duplicates
  and timings are not measured yet. M6 evidence uses a fake client only.

9. Cleanup after the measurements
---------------------------------
cleanup_injected_bad.txt  (after section 5, i.e. after 16:47 UTC)
- The 50 injected known-bad events were deleted from Keycloak's event tables
  (40 user, 10 admin, by the ids in injected_bad.json).
- Why: they are not events Keycloak produced. The M1 integration test
  test_admin_events_carry_representation_without_passwords checks that
  Keycloak's own admin events always name an actor, and failed on the 5
  injected missing_actor events.
- After the cleanup: all 91 integration tests passed. The reconcile showed
  44,122 = 44,122 loaded, with 0 duplicates, 0 missing and 0 extra.
- The quarantine rows stay as the record of what the pipeline did. The 20
  late events are valid and stay.
