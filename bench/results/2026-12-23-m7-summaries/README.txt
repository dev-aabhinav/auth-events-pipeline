M7: summaries, suspicious activity and the Grafana dashboard.
Functional checks, not performance measurements.

Date:     2026-12-23 (UTC), 09:57-10:22 (checks.txt at 10:21Z)
Machine:  4 vCPU, 15 GiB RAM, Linux 6.18, Docker 29.9.3 (cloud container)
Data:     synthetic only (simulator, fake names). 10,696 fact rows over 4 days
          (Dec 19, 20, 21, 23; the stack was stopped on Dec 22).
Versions: PostgreSQL 18, Airflow 3.4.1, Grafana 13.4.1

Files:
  output.txt     the live run: attacks, rebuilds, findings, checks
  checks.txt     ruff, mypy, unit, integration and DAG tests
  mutations.sh   six deliberate bugs, one at a time; each must fail a test
  mutations.txt  their output
  dashboard.png  the provisioned dashboard at 10:20Z (full page, 2x)

What was run:
  1. docker compose up -d with the rebuilt image: pipeline-migrate applied
     migration 005 and set the dashboard_reader password
     ({"applied": ["005_summaries.sql"], "dashboard_password_set": true}).
     Grafana started healthy.
  2. Attacks with the simulator: brute-force (1 min, 40 wrong passwords, then
     the right one) at 09:57:55Z; spray (one wrong password on each of 15
     accounts from one IP, 112 s) at 09:58:56Z. Loaded by the 10:00 and 10:15
     runs of auth_events_incremental.
  3. auth_events_daily_summary: scheduled 10:07 and manual 10:15 runs
     succeeded; each rebuild of 3 days took 0.036 s inside the task.
  4. docker compose run --rm pipeline summaries --day 2026-12-23 --days 5,
     three times: identical row counts each time (0.041-0.043 s).
  5. Checks on the result: hourly summary totals = fact rows (4,777 logins and
     failures); dashboard_reader reads the fact table and is refused
     raw_events; Grafana /api/health ok.
  6. Every dashboard panel loaded in Chromium (Playwright), no panel errors.

Results:
  - Findings over all 5 days: 3, all deliberate attacks.
      Dec 19 brute_force_user rohan.rao32: the M1 survey's brute-force run.
      Dec 23 brute_force_user rohan.rao32: peak 45 failures in 10 minutes,
        then a successful login (succeeded_after = true).
      Dec 23 password_spray_ip: 13 accounts from one IP within the hour.
  - Normal traffic flagged nothing with the final rules.
  - Spray shows 13 accounts, not 15: 2 of the sprayed accounts were disabled,
    and the rules ignore user_disabled failures (see the next point).
  - A false positive found and fixed: the first version of the rules flagged
    leela.singh92 (42 failures, peak exactly 10 in 10 minutes), all
    user_disabled, a resident still using an account an admin had disabled on
    Dec 19. The rules now skip user_disabled. Test:
    test_a_disabled_account_still_being_used_is_not_brute_force. Mutation 6
    shows that test fails without the fix.

Mutations (mutations.txt), each caught by at least one test:
  1. 2-argument date_trunc (hours follow the session time zone)
  2. brute force counted over the whole day instead of 10 minutes
  3. spray without the 1-hour window
  4. advisory lock never released
  5. no DELETE before INSERT (rows pile up on rebuild)
  6. user_disabled failures counted again

Not measured: rebuild time at larger volumes, and dashboard query times.
Those belong to M8 (measurements).
