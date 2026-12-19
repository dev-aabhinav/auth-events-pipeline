# 0015: Keycloak events API: filtering, paging, ordering and IDs

- Status: Accepted
- Date: 2026-12-19
- Verified against: Keycloak 26.8.3 (Docker image `keycloak/keycloak:26.8.3`), by
  reading the `release/26.8` source and by `tests/integration/test_keycloak_events_api.py`
  (11 tests, all passing on 2026-12-19; output saved in
  `bench/results/2026-12-19-m1-keycloak-api-survey/`).

## Context
The extractor (M2) reads user events from `GET /admin/realms/{realm}/events`
and admin events from `GET /admin/realms/{realm}/admin-events`. Its correctness
depends on details that are easy to get wrong from memory: how the time filter
works, how paging works, the sort order, and whether events have a stable ID.

## What was verified

| Question | Answer for Keycloak 26.8.3 | Evidence |
|---|---|---|
| Time filter granularity | `dateFrom`/`dateTo` accept **epoch milliseconds** (exact) or `yyyy-MM-dd` (whole UTC day). | Source: `DateUtil.toStartOfDay/toEndOfDay`; test `test_date_string_means_the_whole_utc_day` |
| Bounds | **Both inclusive**: `time >= dateFrom AND time <= dateTo`. | Source: `JpaEventQuery`, `JpaAdminEventQuery`; test `test_epoch_millis_filter_is_inclusive_on_both_ends` (user + admin) |
| Bad date | HTTP 400 with a message. | `test_malformed_date_is_rejected` |
| Paging | `first` (offset) + `max` (page size). Default `max` is **100**; `max=-1` returns everything. | Source: `Constants.DEFAULT_MAX_RESULTS`; `test_default_page_is_100_newest_first`; manual check |
| Order | By `time` only, **newest first** by default; `direction=asc` gives oldest first. **No tie-breaker**: events in the same millisecond have no defined order. | Source: `cq.orderBy(cb.desc(root.get("time")))`; `test_direction_asc_sorts_oldest_first` |
| Same-millisecond events | Happen in practice: 3 milliseconds held 2 events each, among 897 user events from the simulator (8 worker threads). | `bench/results/2026-12-19-m1-keycloak-api-survey/` |
| Stable ID | Every event has `id`, a random UUID assigned once when the event is created and stored as the primary key. Unique and identical on every read. | Source: `EventBuilder.send()` sets `UUID.randomUUID()`; `test_every_event_has_a_unique_id_that_is_stable` |
| When `time` is set | In `EventBuilder.send()`, during the request, **before** the request's database transaction commits. An event becomes visible only after that commit, so it can appear slightly after later-stamped events. | Source |
| Admin events | Same filters and ordering. `representation` holds the changed object as JSON **without credentials**. Disable/enable appear as `UPDATE USER` with `{"enabled":false}`; role changes as `CREATE`/`DELETE` on `REALM_ROLE_MAPPING`. The actor is `authDetails.userId`. | `test_admin_events_carry_representation_without_passwords`; manual check |
| Missing fields | `LOGIN_ERROR` with `user_not_found` has `userId: null` (typed name in `details.username`); error events have `sessionId: null`; `realmId` is the realm's UUID, not its name. | Manual check |
| Authorisation | Since the fix for **CVE-2026-19688** the Admin API requires the token to carry the `kc-admin-api` client scope, or it answers **401**, even with the right roles. Our `pipeline-extractor` client has that scope plus only `view-events` and `view-users`. The audience comes from the configured hostname, so `KC_HOSTNAME` is fixed. | Hit as a real 401 in M1; Keycloak's upgrade notes |
| Retention | Events are deleted after `eventsExpiration` (user) and the `adminEventsExpiration` realm attribute (admin): both 7 days in our realm. | Realm read back through the Admin API |

## Decision
The extractor (M2) will:
1. Use **epoch-millisecond** bounds and `direction=asc`, never date strings.
2. Treat the extract window as `[start, end)`: send `dateTo = end - 1` because
   `dateTo` is inclusive.
3. Page by **time (keyset/seek) instead of offset**:
   - request `dateFrom = cursor, dateTo = end - 1, first = 0, max = page_size`;
   - if fewer than `page_size` rows come back, the window is finished;
   - if the page is full, let `t` be the last row's time: keep the rows with
     `time < t`, fetch **every** event at exactly `t` in one request
     (`dateFrom = dateTo = t, max = -1`), then continue from `cursor = t + 1`.

   This never relies on the order of same-millisecond events, and new events
   arriving during the run cannot shift later pages, which offset paging allows.
4. Use Keycloak's `id` as the basis of the event key (the event-key ADR in M2
   finalises the format), so the fallback hash of fields is not needed.
5. Keep the 10-minute overlap window: the expected visibility delay (one request
   duration) is far smaller, and M8 measures it.

## Alternatives considered
- **Offset paging (`first += max`).** Simplest. Rejected: with no tie-breaker,
  two events in the same millisecond can swap between requests, so one is read
  twice and the other never. The integration test shows any miss is limited to
  tied events, but "limited" still means lost data.
- **Date strings (`yyyy-MM-dd`).** Rejected: every 15-minute run would download
  the whole day so far and filter in Python, which is wasteful and grows during
  the day.
- **Reading Keycloak's database directly.** Exact and fast. Rejected: couples the
  pipeline to Keycloak's internal schema, which can change between versions,
  and needs database credentials instead of a read-only API client.
- **A hash of event fields as the key.** Not needed: the stored UUID is stable.
  A hash would risk collisions for two identical events in one millisecond.

## Consequences
- One extra request per full page; cheap.
- If one millisecond ever held more events than memory allows, the tie request
  would be large. That is not realistic here, and is noted in SYSTEM_DESIGN.md.
- The extractor must map `realmId` to the realm name, and admin actor IDs to
  usernames, from the user lookup.
- Upgrading Keycloak means re-running the integration tests before trusting the
  extractor.

## How I would explain this in an interview
"Before writing the extractor I checked the API against the exact version I
run, in the source and with integration tests. Filtering is per millisecond and
inclusive on both ends, events have stable UUIDs, but the order is by timestamp
only, with no tie-breaker. So I page by time instead of offset: when a page is
full I fetch the whole last millisecond in one go and continue after it. That
can't skip or repeat events, even if new ones arrive mid-run."
