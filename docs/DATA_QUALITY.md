# Data quality

How the pipeline decides that an event is good enough for the fact table, and
what happens to the ones that aren't. Decisions: ADR 0006 (rule table +
quarantine), ADR 0021 (the rule set, the realm check), ADR 0020 (privacy).
All data is synthetic.

## Where validation sits

```mermaid
flowchart LR
    RAW[(raw_events)] --> STAGE["stage_events<br/>lenient: bad field → NA"]
    STAGE --> VAL{"validate<br/>16 rules"}
    VAL -->|passes every rule| FIN["finalise<br/>category, username lookup,<br/>hashed IP, minimised details"]
    FIN --> FACT["clean rows → load (M4)"]
    VAL -->|fails any rule| Q[("quarantine_events<br/>event as received + rule_ids")]
```

Staging never raises on bad data: a broken field becomes NA so the row can
reach validation and be quarantined *with a reason*, instead of crashing the
run and blocking every good event in the same window.

## The rules
A row is quarantined if it fails **any** rule, and `rule_ids` lists **every**
rule it failed. The code is `RULES` in `pipeline/validate.py`; a unit test
fails if this table and the code disagree (`tests/unit/test_data_quality_doc.py`).

| Rule id | Stream | Fails when |
|---|---|---|
| `missing_time` | both | `time` is missing or not an integer (epoch ms) |
| `missing_event_type` | both | user: `type` missing; admin: `operationType` or `resourceType` missing |
| `unknown_event_type` | user | `type` is not one of the realm's enabled event types |
| `unknown_admin_operation` | admin | `operationType` not CREATE/UPDATE/DELETE/ACTION, or `resourceType` not UPPER_SNAKE |
| `time_outside_window` | both | event time is outside the run's extract window |
| `time_in_future` | both | event time is more than 5 minutes after it was fetched |
| `missing_realm_id` | both | `realmId` is missing |
| `realm_id_inconsistent` | both | `realmId` differs from the id carried by most events of the run |
| `invalid_ip` | both | IP address missing or not a valid IPv4/IPv6 address |
| `missing_user_id` | user | successful login/token/logout event without `userId` |
| `invalid_user_id` | both | user id present but not a UUID |
| `missing_session_id` | user | successful login/token/logout event without `sessionId` |
| `error_without_code` | user | `*_ERROR` event without an `error` code |
| `missing_client_id` | user | `clientId` is missing |
| `missing_actor` | admin | admin event without `authDetails.userId` (who did it) |
| `duplicate_event_key` | both | a second row with an event key already in the batch |

### What is deliberately *not* an error
Measured on 1,482 landed events (ADR 0021):

| Situation | Why it is valid |
|---|---|
| `*_ERROR` without `sessionId` | Failed attempts never get a session |
| `LOGIN_ERROR` / `user_not_found` without `userId` | No account matched what was typed |
| `CLIENT_LOGIN` without `sessionId` | Service-account login (client credentials) |
| `userId` not in the user lookup | Deleted users and service accounts produce real events; `username` is NULL |
| Event time inside the overlap part of the window | That is what the overlap is for; duplicates are removed by event key |

### Known limits
- If *every* event of a run carried the same wrong realm id, the consistency
  check would pass. The endpoint is realm-scoped, so this needs a Keycloak
  bug (ADR 0021).
- `invalid_user_id` assumes Keycloak's default UUID ids; LDAP-federated users
  (`f:...`) would need the rule relaxed.
- `enable_user` is derived only when an admin request changed nothing but
  `enabled`; a full profile update containing `enabled: true` is recorded as
  `update_user` (the previous state is not in the event).

## Quarantine table
`quarantine_events` (migration 002, columns in `DATA_MODEL.md`): the event
exactly as received, `rule_ids`, run id, stream, parsed time if any.
Rerunning a transform for a run **replaces** that run's quarantine rows (one
copy per run and event). Raw IPs are present here, so it follows the raw
retention: 30 days (ADR 0020, deleted daily by the `auth_events_maintenance` DAG).

Triage queries:

```sql
-- What failed recently, and why?
SELECT rule_id, count(*)
  FROM quarantine_events, unnest(rule_ids) AS rule_id
 WHERE quarantined_at > now() - interval '1 day'
 GROUP BY rule_id ORDER BY count(*) DESC;

-- Look at examples of one rule.
SELECT run_id, event_key, event
  FROM quarantine_events
 WHERE rule_ids @> ARRAY['invalid_ip']
 LIMIT 20;
```

Fix-and-replay: fix the cause (a rule, or the realm configuration), then rerun
`python -m pipeline transform --run-id <run>` for the affected runs while
their raw pages are still in `raw_events`. From M4 the load will pick up the
replayed rows idempotently.

## How it is tested
- One deliberately broken event per rule (28 cases), each next to valid
  events that must stay valid (`tests/unit/test_validate.py`).
- A test fails if any rule has no broken-event case.
- All 686 recorded real events pass with zero quarantines.
- Integration: bad events injected into `raw_events` land in
  `quarantine_events` with the expected `rule_ids` and the original JSON; a
  rerun replaces them (`tests/integration/test_transform_pipeline.py`).
- Real runs so far: 0 of 2,466 events quarantined
  (`bench/results/2026-12-21-m3-transform-cli/`).
- **End to end through Keycloak (M8,
  `bench/results/2026-12-23-m8-measurements/`).**
  - 50 known-bad events were written straight into Keycloak's own event
    tables (`bench/m8/inject.py`): 5 per case for the 10 rules Keycloak lets
    us break, one case breaking two rules at once:

    | Stream | Cases |
    |---|---|
    | user | `invalid_ip`, `missing_user_id`, `invalid_user_id`, `missing_session_id`, `error_without_code`, `missing_client_id`, `unknown_event_type` (a real Keycloak type this realm doesn't emit), `invalid_ip` + `missing_client_id` |
    | admin | `missing_actor`, `unknown_admin_operation` |

  - The next scheduled run (13:15 UTC) read them through the real API. All
    50 were quarantined with exactly the expected `rule_ids`, 0 were loaded,
    and the run recorded `rows_quarantined = 50` (`inject_check_*.txt`).
  - Not injectable through Keycloak, so covered by the unit tests only:
    - `missing_time`, `missing_event_type`: Keycloak always sets them;
    - `time_outside_window`, `time_in_future`: the API only returns events
      inside the requested window;
    - `missing_realm_id`, `realm_id_inconsistent`: the API filters by realm;
    - `duplicate_event_key`: Keycloak's primary key.
- Quarantine share over the long M8 session: see the M8 results README.
