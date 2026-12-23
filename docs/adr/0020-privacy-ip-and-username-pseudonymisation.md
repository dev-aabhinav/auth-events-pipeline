# 0020: Pseudonymise IPs and typed usernames with a keyed hash; minimise details; raw retention

- Status: Accepted
- Date: 2026-12-21

## Context
Keycloak events carry personal data beyond the pseudonymous user id:

- the client **IP address** of every login, refresh and admin action;
- the **username typed** at login, including for `user_not_found` attempts,
  where it can be anything the person typed (sometimes their password);
- in admin events, the **representation** of the changed user: first name,
  last name, email;
- token and session identifiers in `details`.

All data in this project is synthetic (RFC 5737 IPs, `.example` emails, fake
names), but the pipeline should be safe to point at a real realm. The
analysis still needs: failures **per IP** and **per attempted username** to
detect brute force (M7), and who changed what in admin events.

## Decision
1. **IP addresses** are replaced in the transform by
   `HMAC-SHA256(IP_HASH_KEY, "ip" ‖ canonical IP)`, truncated to 32 hex
   characters (`pipeline/privacy.py`). The IP is canonicalised first (IPv6
   compressed, IPv4-mapped IPv6 reduced to IPv4), so one address always gives
   one hash.
2. **Typed usernames** are kept only when Keycloak found no user
   (`userId` empty), and only as `HMAC(IP_HASH_KEY, "username" ‖ casefolded
   trimmed name)` in `username_attempt_hash`. For known users the
   `username` column comes from the Keycloak user lookup by `user_id`, never
   from what was typed.
3. **Details are allow-listed.** User events keep `auth_method`,
   `grant_type`, `client_auth_method`, `scope`; token ids, refresh-token
   ids and the typed username are dropped. Admin events keep the operation,
   resource type and path, the target user id, whether `enabled` was set,
   role names for role mappings and a derived `action`. The user
   representation (names, email) is never copied.
4. **Raw data keeps everything** (`raw_events`, `quarantine_events`): it is
   needed for replay and triage. Its retention is **30 days**, enforced by a
   daily delete in the Airflow maintenance task (M5, implemented 2026-12-23 in `pipeline/maintenance.py`, DAG `auth_events_maintenance`) using the `fetched_at` /
   `quarantined_at` indexes. The fact table holds only pseudonymised data and
   has no retention limit in this demo.
5. The key lives only in the environment (`IP_HASH_KEY`, ADR 0014); it is a
   required secret, so the pipeline refuses to start without it.

## Alternatives considered
- **Plain SHA-256 of the IP.** Rejected: there are about 4.3 billion IPv4
  addresses; anyone can hash them all in minutes and reverse every value.
  The secret key prevents that.
- **Truncating IPs** (keep /24 for IPv4, /48 for IPv6). Common for web
  analytics. Rejected as the only measure: it merges different attackers
  behind one network and still stores a partial real address. It could be
  added *next to* the hash later for "failures per network" (noted for M7).
- **Dropping IPs entirely.** Rejected: per-IP failure counts are the core of
  brute-force detection.
- **Encrypting IPs (reversible).** Rejected: nobody in the reporting path
  needs the real IP; a reversible value is a liability. Investigations that
  need it can use the raw layer within its retention period.
- **Hashing every typed username.** Rejected: for known users the user id and
  the looked-up username are more useful and safe; hashing only unknown
  attempts keeps accidental passwords out without losing information.

## Consequences
- Hashes are stable only while the key is unchanged. **Rotating the key**
  breaks continuity: the same IP gets a new hash from the rotation onwards.
  Acceptable for a demo; a real deployment would rotate rarely and annotate
  the dashboard at the rotation date.
- Keyed hashes are still **pseudonymous personal data** (whoever has the key
  can test a guess), not anonymous data. The key must be protected like a
  password.
- 32 hex characters = 128 bits: collisions are negligible at this scale and
  rows stay shorter than with the full 256-bit digest.
- Service-account logins (`CLIENT_LOGIN`) get no `username`: Keycloak leaves
  service-account users out of its user list. Seen in the M3 CLI run
  (`bench/results/2026-12-21-m3-transform-cli/`).

## How I would explain this in an interview
"I never store raw IPs in the analytics tables. I replace them with an HMAC
using a secret key, because a plain hash of an IPv4 address can be reversed
by brute force. The hash still lets me count failures per IP. Usernames that
didn't match any account are hashed too, because people sometimes type their
password there. Raw responses keep everything for 30 days for replay and
investigations, then they're deleted."
