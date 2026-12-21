# 0021: Validation rule set, realm check without view-realm, unknown users are not errors

- Status: Accepted (refines ADR 0006)
- Date: 2026-12-21

## Context
ADR 0006 chose a rule table with a quarantine. M3 had to decide the actual
rules, and three questions came up:

1. **Which fields are really required?** A rule that quarantines legitimate
   events is worse than no rule. I measured null fields per event type on
   1,482 landed events (run `m2-check-1`): successful `LOGIN`,
   `REFRESH_TOKEN` and `LOGOUT` always had `userId` and `sessionId`;
   `CLIENT_LOGIN` (a service account) had a user but no session; every
   `*_ERROR` lacked `sessionId`; only `user_not_found` lacked `userId` (3 of
   146 `LOGIN_ERROR`); admin events always had `authDetails.userId` and
   `authDetails.ipAddress`.
2. **How to check the realm?** Events carry `realmId` (a UUID). The pipeline's
   service account has only `view-events` and `view-users`, which cannot read
   the realm's own id; that needs `view-realm` (ADR 0015).
3. **Unknown users.** ADR 0006 listed "unknown user" as a quarantine reason.
   But a user can be deleted after their events were recorded, and service
   accounts never appear in the user list. Their events are real.

## Decision
- The rule set is the 16 rules in `pipeline/validate.py` (`RULES`),
  documented one per row in `docs/DATA_QUALITY.md`. Required-field rules
  apply only to the event types where the measurement above shows the field
  is always present.
- **Realm check:** every event must have a `realmId`, and all events of one
  run and stream must carry the same one. The expected id is the one held by a
  strict majority of the run's events; rows with another id are quarantined
  (`realm_id_inconsistent`); without a strict majority, every row is. The
  endpoint is realm-scoped, so a mismatch means a corrupted response, not a
  real event from another realm.
- **Unknown users are not quarantined.** An event whose `userId` is not in the
  current user lookup is loaded with `username` = NULL.
- **Event types:** user `type` must be one of the realm's 10 enabled event
  types; admin `operationType` must be one of Keycloak's four operations and
  `resourceType` must look like an enum value (UPPER_SNAKE_CASE), because
  Keycloak adds resource types between versions.
- **User ids must be UUIDs.** Keycloak's default; a realm with LDAP
  federation (ids like `f:...`) would need this rule relaxed.
- A test fails if a rule exists without a deliberately broken example event
  (`test_every_rule_has_at_least_one_bad_event_case`), and another runs all
  686 recorded real events through the rules and expects zero quarantines.

## Alternatives considered
- **Grant `view-realm` and compare with the real realm id.** Exact, but gives
  the pipeline read access to the whole realm configuration for one check.
  Rejected under least privilege.
- **Configure the expected realm id** (`EXPECTED_REALM_ID`). Exact and cheap,
  but one more setting that silently breaks when the realm is re-created
  (the id changes on every import). Rejected for now; easy to add.
- **Read the id from a role's `containerId`** (role mappings are visible
  with `view-users`). Works today, but depends on an incidental field.
  Rejected as fragile.
- **Quarantine events of unknown users.** Rejected: it would quarantine every
  service-account login and all history of deleted users.

## Consequences
- A run whose events *all* carry a wrong realm id would pass the consistency
  check. Given a realm-scoped endpoint this needs a Keycloak bug, not bad
  data; accepted and noted in `DATA_QUALITY.md`.
- If Keycloak changes which fields it fills, the required-field rules will
  quarantine events loudly instead of loading incomplete rows: the intended
  failure mode. Re-record fixtures after an upgrade (ADR 0011).
- `username` can be NULL in the fact table; summaries must not assume it.

## How I would explain this in an interview
"Before writing a rule I measured which fields are actually present for each
event type, so the rules don't quarantine valid events. The pipeline can't
read the realm's id without extra permissions, so instead of widening its
access I check that every event in a run carries the same realm id. And I
don't treat an unknown user as an error, because deleted users and service
accounts produce real events."
