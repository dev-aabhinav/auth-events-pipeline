M9: re-measure after changing the simulator's spike shape, 2026-12-23/24 (UTC)
=============================================================================

All data is synthetic: invented residents, invented staff and TEST-NET IP
addresses. No real person's data is involved.

Machine: same as M8 (4 vCPU, 15.7 GiB RAM, Linux 6.18.44-fc-v5705, Docker
29.9.3, Python 3.13.18, PostgreSQL 18.7, Keycloak 26.8.3, Airflow 3.4.1).
Each output file starts with its own time and machine line.

Why
---
M8 found 24 false brute-force findings, all peaking during spikes. The old
spike mode replayed the normal mix at 10x the rate over the same 60
residents, so each made about 33 visits in 10 minutes and ordinary typos
reached the threshold (10 failures in 10 minutes).
M9 (ADR 0028): a spike now draws from a crowd of 10x the people (600). The
first 60 are the regular residents, so each person's rate stays normal.
Normal traffic, the attacks, the rules and their thresholds are unchanged.

Setup (19:48-19:49 UTC)
-----------------------
    docker compose build simulator && docker compose up -d simulator
    docker compose run --rm -T simulator seed
- The seed command reported {"seeded": 282, "people": 600}. The restarted
  always-on simulator seeded at the same time and reported
  {"seeded": 258, "people": 600}: 540 new people in total.
- A check against Keycloak's user_entity found 0 of the 600 crowd members
  missing.
- First spike, 20:05: 202 logins from 167 distinct users in one minute
  (more than the 60 regulars, so the crowd is in use).

Session: 20:00-24:00 UTC, the same driver and seeds as M8
---------------------------------------------------------
    setsid nohup bench/m8/session.sh 2026-12-23T20:00:00Z 4 \
        bench/results/2026-12-23-m9-spike-crowd/session_log.tsv &
session_log.tsv: when each scenario ran (UTC) and the simulator's counts.
Volume: 32,023 events loaded with event times in the session window.

Detections, before and after (bench/m8/detections.py)
-----------------------------------------------------
detections_m8_session_old_spike.txt
    python -m bench.m8.detections --from 2026-12-23T12:45:00+00:00 \
        --to 2026-12-23T16:45:00+00:00 \
        --session-log bench/results/2026-12-23-m8-measurements/session_log.tsv
    The M8 session (old spike), re-analysed with the new tool. It
    reproduces the M8 hand analysis:
    - attacks flagged 4 of 5;
    - false findings 24, all 24 with the peak window overlapping a spike.
detections_m9_session_crowd_spike.txt
    python -m bench.m8.detections --from 2026-12-23T20:00:00+00:00 \
        --to 2026-12-24T00:00:00+00:00 --session-log .../session_log.tsv
    - Attacks flagged 4 of 5: 3 brute-force runs (peaks 40-41) and the
      spray (12 accounts from one IP).
    - Not flagged, as in M8: the 21:35 brute force hit an account the
      simulator had disabled (41 user_disabled failures), which the rule
      excludes by design.
    - False findings: 0.

Pipeline numbers (run_stats.txt)
--------------------------------
    python -m bench.m8.run_stats --from 2026-12-23T20:00:00+00:00 \
        --to 2026-12-24T00:00:00+00:00 --session-log .../session_log.tsv
- 16 of 16 scheduled runs succeeded on the first try.
- Rows inserted per run:
  - normal: p50 746, max 828 (n = 8);
  - spike: p50 5,644, max 5,892 (n = 4);
  - after_spike: p50 751 (n = 4).
- Seconds per run (pipeline work):
  - normal: p50 1.400, max 1.835;
  - spike: p50 2.685, max 2.855;
  - all 16: p50 1.835, max 2.855.
- Per step, all 16 (p50 / max): extract 0.311 / 0.659, user lookup
  0.062 / 0.089, transform 0.152 / 0.305, load 0.093 / 0.362.
- Load latency: p50 5.8 min, p95 13.1 min, max 15.1 min (n = 32,023).
- Quarantined: 0 of 32,023 (no injections in this session).

Correctness (reconcile_after_session.txt, 00:02 UTC on Dec 24)
--------------------------------------------------------------
    python -m bench.m8.reconcile
- Every event Keycloak holds up to the 00:00 watermark: 78,254.
- Loaded: 78,254. Duplicates 0, missing 0, extra 0.
- The 50 known-bad events injected in M8 were deleted from Keycloak after
  M8, so none count as quarantined here.

Not measured
------------
- Real BigQuery: still not connected.
- No traffic was generated between 17:03:37 and 19:46:00 UTC on Dec 23 (last
  and first Keycloak events around the gap): the
  Docker daemon had stopped while idle. The reconcile shows nothing missing,
  so no events were lost, only not produced.
