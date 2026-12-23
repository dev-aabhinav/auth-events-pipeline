-- Two rules over login failures (LOGIN_ERROR), per UTC day. Thresholds are
-- parameters (pipeline/summaries.py, ADR 0027).
--
-- Only failures that could be password guessing count: `user_disabled` is
-- left out. A disabled account fails whatever the password, and the people
-- behind disabled accounts keep trying: on the live stack that produced a
-- false brute-force finding (10 attempts in 10 minutes, all user_disabled)
-- before this rule existed. Those attempts stay visible per user in
-- summary_user_failures_daily.user_disabled.
--
-- brute_force_user: one account fails >= %(bf_failures)s times within any
--   %(bf_window)s. A sliding window (RANGE ... PRECEDING), not clock buckets,
--   so 6 failures at 10:08 and 6 at 10:11 are caught together.
-- password_spray_ip: one IP fails against >= %(spray_accounts)s different
--   accounts within any %(spray_window)s. COUNT(DISTINCT) is not allowed in a
--   window function, so each failure is joined to the same IP's failures in
--   the window before it (a small self-join: failures are a few percent of
--   events, and fact_auth_events_ip_idx covers (ip_hash, event_time)).
--
-- Windows don't cross midnight (everything is per event_date): an attack
-- split across 23:59/00:00 is judged as two halves. Accepted in ADR 0027.
WITH failures AS (
    SELECT event_date, realm, event_time, ip_hash, user_id, username,
           coalesce(user_id, 'unknown:' || username_attempt_hash, 'unknown') AS user_key
      FROM fact_auth_events
     WHERE event_date BETWEEN %(first_day)s AND %(last_day)s
       AND event_type = 'LOGIN_ERROR'
       AND error IS DISTINCT FROM 'user_disabled'
),
per_user AS (
    SELECT *, count(*) OVER (
               PARTITION BY event_date, realm, user_key ORDER BY event_time
               RANGE BETWEEN %(bf_window)s::interval PRECEDING AND CURRENT ROW) AS in_window
      FROM failures
),
brute_force AS (
    SELECT event_date, realm, user_key, max(user_id) AS user_id, max(username) AS username,
           min(event_time) AS first_seen, max(event_time) AS last_seen, count(*) AS failures,
           max(in_window) AS peak, count(DISTINCT ip_hash) AS distinct_ips
      FROM per_user
     GROUP BY event_date, realm, user_key
    HAVING max(in_window) >= %(bf_failures)s
),
per_ip AS (
    SELECT f.event_date, f.realm, f.ip_hash, f.event_time,
           count(DISTINCT g.user_key) AS accounts_in_window
      FROM failures f
      JOIN failures g
        ON g.event_date = f.event_date AND g.realm = f.realm AND g.ip_hash = f.ip_hash
       AND g.event_time BETWEEN f.event_time - %(spray_window)s::interval AND f.event_time
     WHERE f.ip_hash IS NOT NULL
     GROUP BY f.event_date, f.realm, f.ip_hash, f.event_time
),
ip_peak AS (
    SELECT event_date, realm, ip_hash, max(accounts_in_window) AS peak
      FROM per_ip
     GROUP BY event_date, realm, ip_hash
    HAVING max(accounts_in_window) >= %(spray_accounts)s
),
ip_totals AS (
    SELECT event_date, realm, ip_hash, count(*) AS failures,
           count(DISTINCT user_key) AS distinct_users,
           min(event_time) AS first_seen, max(event_time) AS last_seen
      FROM failures
     WHERE ip_hash IS NOT NULL
     GROUP BY event_date, realm, ip_hash
),
spray AS (
    SELECT t.*, p.peak FROM ip_peak p JOIN ip_totals t USING (event_date, realm, ip_hash)
)
INSERT INTO suspicious_activity
    (event_date, rule, realm, subject_type, subject, username, first_seen, last_seen,
     failures, peak, distinct_users, distinct_ips, succeeded_after)
SELECT b.event_date, 'brute_force_user', b.realm, 'user', b.user_key, b.username,
       b.first_seen, b.last_seen, b.failures, b.peak, 1, b.distinct_ips,
       -- The most dangerous variant: the account then logged in successfully
       -- within one window after the last failure.
       EXISTS (SELECT 1 FROM fact_auth_events s
                WHERE s.event_type = 'LOGIN' AND s.user_id = b.user_id
                  AND s.event_date BETWEEN b.event_date AND b.event_date + 1
                  AND s.event_time BETWEEN b.first_seen
                                       AND b.last_seen + %(bf_window)s::interval)
  FROM brute_force b
UNION ALL
SELECT s.event_date, 'password_spray_ip', s.realm, 'ip', s.ip_hash, NULL,
       s.first_seen, s.last_seen, s.failures, s.peak, s.distinct_users, 1, false
  FROM spray s
