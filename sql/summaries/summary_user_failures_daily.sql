-- Per user and day: logins, failures, failure rate. Users whose typed name
-- doesn't exist are grouped by the keyed hash of that name (ADR 0020).
INSERT INTO summary_user_failures_daily
    (event_date, realm, user_key, username, logins, failures, failure_rate,
     invalid_credentials, user_disabled, user_not_found, distinct_ips)
SELECT event_date,
       realm,
       coalesce(user_id, 'unknown:' || username_attempt_hash, 'unknown') AS user_key,
       max(username),
       count(*) FILTER (WHERE event_type = 'LOGIN'),
       count(*) FILTER (WHERE event_type = 'LOGIN_ERROR'),
       -- count(*) >= 1 in every group, so no division by zero.
       round((count(*) FILTER (WHERE event_type = 'LOGIN_ERROR'))::numeric / count(*), 4),
       count(*) FILTER (WHERE error = 'invalid_user_credentials'),
       count(*) FILTER (WHERE error = 'user_disabled'),
       count(*) FILTER (WHERE error = 'user_not_found'),
       count(DISTINCT ip_hash)
  FROM fact_auth_events
 WHERE event_date BETWEEN %(first_day)s AND %(last_day)s
   AND event_type IN ('LOGIN', 'LOGIN_ERROR')
 GROUP BY event_date, realm, coalesce(user_id, 'unknown:' || username_attempt_hash, 'unknown')
