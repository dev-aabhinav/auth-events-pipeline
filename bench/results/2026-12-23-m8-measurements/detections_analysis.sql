-- Which suspicious_activity findings on 2026-12-23 are real attacks?
-- Run: docker compose exec -T warehouse-db psql -U pipeline -d warehouse -f - < this file

-- 1. The deliberate brute-force runs: 20+ failures for one account within 2 minutes.
SELECT to_char(date_trunc('minute', min(event_time)) AT TIME ZONE 'UTC', 'HH24:MI') AS started,
       username, count(*) AS fails, string_agg(DISTINCT error, ',') AS errors
  FROM fact_auth_events
 WHERE event_date = '2026-12-23' AND event_type = 'LOGIN_ERROR'
 GROUP BY username, date_trunc('hour', event_time), floor(extract(minute FROM event_time) / 2)
HAVING count(*) >= 20
 ORDER BY 1;

-- 2. For every brute_force_user finding: its peak 10-minute window (the rule's
--    own definition, user_disabled excluded) and whether it falls in a spike.
--    Spike scenarios ran 12:50-13:00, 13:50-14:00, 14:50-15:00, 15:50-16:00 UTC
--    (session_log.tsv). The attack targets are the accounts found by query 1.
WITH f AS (
    SELECT username, event_time FROM fact_auth_events
     WHERE event_date = '2026-12-23' AND event_type = 'LOGIN_ERROR'
       AND error IS DISTINCT FROM 'user_disabled'
       AND username IN (SELECT username FROM suspicious_activity
                         WHERE event_date = '2026-12-23' AND rule = 'brute_force_user')
), w AS (
    SELECT username, event_time,
           count(*) OVER (PARTITION BY username ORDER BY event_time
                          RANGE BETWEEN interval '10 minutes' PRECEDING AND CURRENT ROW) AS n
      FROM f
), peak AS (
    SELECT DISTINCT ON (username) username, event_time, n FROM w
     ORDER BY username, n DESC, event_time
), spikes(s, e) AS (VALUES
    (timestamptz '2026-12-23 12:50+00', timestamptz '2026-12-23 13:00:02+00'),
    ('2026-12-23 13:50+00', '2026-12-23 14:00:02+00'),
    ('2026-12-23 14:50+00', '2026-12-23 15:00:02+00'),
    ('2026-12-23 15:50+00', '2026-12-23 16:00:02+00'))
SELECT CASE WHEN p.n >= 40 THEN 'attack target' ELSE 'not an attack' END AS kind,
       p.username, p.n AS peak,
       to_char(p.event_time AT TIME ZONE 'UTC', 'HH24:MI:SS') AS peak_window_ends,
       EXISTS (SELECT 1 FROM spikes
                WHERE s < p.event_time AND e > p.event_time - interval '10 minutes')
           AS peak_window_overlaps_a_spike
  FROM peak p
 ORDER BY 1, 4;

-- 3. Summary of query 2.
WITH f AS (
    SELECT username, event_time FROM fact_auth_events
     WHERE event_date = '2026-12-23' AND event_type = 'LOGIN_ERROR'
       AND error IS DISTINCT FROM 'user_disabled'
       AND username IN (SELECT username FROM suspicious_activity
                         WHERE event_date = '2026-12-23' AND rule = 'brute_force_user')
), w AS (
    SELECT username, event_time,
           count(*) OVER (PARTITION BY username ORDER BY event_time
                          RANGE BETWEEN interval '10 minutes' PRECEDING AND CURRENT ROW) AS n
      FROM f
), peak AS (
    SELECT DISTINCT ON (username) username, event_time, n FROM w
     ORDER BY username, n DESC, event_time
), spikes(s, e) AS (VALUES
    (timestamptz '2026-12-23 12:50+00', timestamptz '2026-12-23 13:00:02+00'),
    ('2026-12-23 13:50+00', '2026-12-23 14:00:02+00'),
    ('2026-12-23 14:50+00', '2026-12-23 15:00:02+00'),
    ('2026-12-23 15:50+00', '2026-12-23 16:00:02+00'))
SELECT CASE WHEN p.n >= 40 THEN 'attack target' ELSE 'not an attack' END AS kind,
       EXISTS (SELECT 1 FROM spikes
                WHERE s < p.event_time AND e > p.event_time - interval '10 minutes')
           AS peak_window_overlaps_a_spike,
       count(*) AS findings, min(p.n) AS min_peak, max(p.n) AS max_peak
  FROM peak p GROUP BY 1, 2 ORDER BY 1, 2;
