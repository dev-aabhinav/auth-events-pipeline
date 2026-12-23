-- Logins per UTC hour and realm, for the days first_day..last_day.
-- date_trunc(..., 'UTC'): the 3-argument form truncates in UTC whatever the
-- session's TimeZone is (the 2-argument form would use the session's zone).
INSERT INTO summary_logins_hourly
    (event_date, hour_start, realm, logins, login_failures, client_logins, token_events,
     logouts, admin_actions, users_logged_in, users_failed)
SELECT event_date,
       date_trunc('hour', event_time, 'UTC') AS hour_start,
       realm,
       count(*) FILTER (WHERE event_type = 'LOGIN'),
       count(*) FILTER (WHERE event_type = 'LOGIN_ERROR'),
       count(*) FILTER (WHERE event_type = 'CLIENT_LOGIN'),
       count(*) FILTER (WHERE category = 'token'),
       count(*) FILTER (WHERE category = 'logout'),
       count(*) FILTER (WHERE category = 'admin_action'),
       count(DISTINCT user_id) FILTER (WHERE event_type = 'LOGIN'),
       count(DISTINCT coalesce(user_id, 'unknown:' || username_attempt_hash))
           FILTER (WHERE event_type = 'LOGIN_ERROR')
  FROM fact_auth_events
 WHERE event_date BETWEEN %(first_day)s AND %(last_day)s
 GROUP BY event_date, date_trunc('hour', event_time, 'UTC'), realm
