# 0017: Event key: Keycloak's event id, with a hash fallback

- Status: Accepted
- Date: 2026-12-20

## Context
Idempotent loading (M4/M6) needs one value that identifies an event across
runs, so the overlap window, retries and backfills never create duplicates.
ADR 0015 verified that Keycloak 26.8 gives every user and admin event a random
UUID `id`, assigned once and stored as its primary key. User and admin events
will share one fact table.

## Decision
- `event_key = "<stream>:<id>"`, e.g. `user:28da4968-ef49-...`,
  `admin:8eb1f83d-...` (`pipeline/keys.py`).
- Fallback if an event ever arrives without an id:
  `"<stream>:sha256:<hex>"`, the SHA-256 of a canonical JSON of the event's
  identifying fields (user: time, type, realmId, clientId, userId, sessionId,
  ipAddress, error, details; admin: time, operationType, resourceType,
  resourcePath, realmId, error, details, authDetails, representation).
  Canonical = sorted keys and fixed separators, so the same content always
  hashes the same. `is_hash_key()` lets later steps count such events.
- Extraction de-duplicates the pages of a window by this key; the loaders use
  it as the conflict key.

## Collision risk
- **id keys**: UUIDv4 has 122 random bits; an accidental collision is
  negligible at any volume this system will see.
- **hash keys**: SHA-256 collisions are negligible. The real risk is two
  *genuinely different* events with identical fields: same millisecond, type,
  user, session, IP and details. They would get one key and be stored once (an
  undercount). Keycloak's details usually contain a unique token id, which makes
  this unlikely; the fallback has never been needed with Keycloak 26.8.

## Alternatives considered
- **The bare id without a prefix.** Works today because UUIDs don't collide,
  but the prefix makes the source explicit and costs nothing.
- **Always hash the fields** (as the brief suggested when no id exists).
  Rejected: needless risk of merging distinct events when a stable id exists.
- **A database sequence assigned at load.** Rejected: a re-read event would get
  a new number, which defeats deduplication.

## Consequences
- Keys are about 41 characters; fine as a text primary key.
- If Keycloak ever changed how ids work, ADR 0015's integration tests would show
  it (`test_every_event_has_a_unique_id_that_is_stable`).

## How I would explain this in an interview
"Every event gets a key from its source's own UUID, prefixed with the stream.
The key is the deduplication contract for the whole pipeline: overlap windows,
retries and backfills can re-read an event any number of times, and the loader
keeps one row per key. If an event ever had no id, I'd fall back to a
deterministic hash of its fields, and I've written down exactly when that
could merge two real events."
