-- Admin changes per day, actor and action. `action` comes from the transform
-- (details->>'action': create_user, disable_user, grant_realm_roles, ...).
INSERT INTO summary_admin_actions_daily
    (event_date, realm, actor_user_id, actor_username, action, actions, target_users)
SELECT event_date,
       realm,
       coalesce(user_id, 'unknown'),
       max(username),
       coalesce(details ->> 'action', lower(event_type)),
       count(*),
       count(DISTINCT details ->> 'target_user_id')
  FROM fact_auth_events
 WHERE event_date BETWEEN %(first_day)s AND %(last_day)s
   AND category = 'admin_action'
 GROUP BY event_date, realm, coalesce(user_id, 'unknown'),
          coalesce(details ->> 'action', lower(event_type))
