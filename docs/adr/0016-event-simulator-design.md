# 0016: Event simulator design

- Status: Accepted
- Date: 2026-12-19

## Context
The pipeline needs realistic, repeatable traffic in Keycloak: normal logins,
wrong passwords, token refreshes, logouts, admin changes, and scenarios (a
brute-force burst, a traffic spike, a quiet night). It must never use real
people's data, and the events must come from Keycloak itself, not be faked in
its database.

## Decision
- **Real endpoints.** User traffic uses the OpenID Connect token endpoint
  (password grant → `LOGIN`/`LOGIN_ERROR`, refresh grant → `REFRESH_TOKEN`) and
  the logout endpoint (`LOGOUT`). Admin traffic uses the Admin REST API, logged in
  as one of three fake staff accounts (`warden-a`, `warden-b`,
  `night-supervisor`) through the built-in `admin-cli` client, so admin events
  show different actors.
- **Synthetic identities only.** Names are random pairs from two short lists;
  emails use `hostel.example` (RFC 2606 reserved); IPs come only from the RFC 5737
  documentation ranges. Each resident has a "home" and a "mobile" IP; attackers
  use `203.0.113.250-254`.
- **IP addresses via `X-Forwarded-For`.** Keycloak runs with
  `--proxy-headers xforwarded`, so it records the fake person's IP instead of the
  simulator container's.
- **Plan, then execute.** `scenarios.py` builds a list of timed actions from a
  seeded random generator (pure, deterministic, unit-tested). `runner.py` runs
  them on time with an 8-thread pool. Arrivals follow a **Poisson process**.
- **Modes:** `normal` (default 20 visits/min plus ~0.3 admin changes/min),
  `spike` (10× visits), `quiet` (1 visit/min, no admin), `brute-force` (40 wrong
  passwords against one account from one attacker IP in 60 s, optionally ending
  in success), `admin` (20 admin changes, 3 s apart). The Compose service runs
  `forever` (seed, then normal traffic in 10-minute chunks).
- **Standard library only.** No pip install, so the image is just
  `python:3.12-slim` plus the code.
- **Keycloak's own brute-force lockout is off** in the demo realm, because
  detecting brute force is the pipeline's job (M7).

The outcome mix (e.g. 8% typos, 2% give-ups, 1% unknown usernames) is a design
choice to exercise every path, **not** a claim about real-world behaviour.

## Alternatives considered
- **Browser (authorization code) flow** with HTML form parsing. More realistic
  (adds `CODE_TO_TOKEN`) but much more fragile code. Rejected: the password grant
  produces the same `LOGIN`/`LOGIN_ERROR` events with a fraction of the code. The
  password grant is discouraged for real applications (OAuth 2.0 Security BCP),
  which is acceptable for a load generator.
- **Writing rows into Keycloak's event table.** Rejected: fake data that
  Keycloak never produced would hide real API behaviour.
- **Faker library for names.** Rejected: one more dependency for something two
  short lists do.
- **Separate service account for admin actions.** Rejected: all admin events
  would have one actor; staff users give "admin actions by actor" something to
  show.

## Consequences
- Trusting `X-Forwarded-For` is only safe because Keycloak is reachable only
  inside Compose and on localhost; documented in `docker-compose.yml`.
- Late-arriving events with *old* timestamps cannot be produced through
  Keycloak's API (it stamps events itself). M3/M8 inject them at the raw-landing
  stage instead, and say so.
- Wrong passwords show in Keycloak's log as `WARN` lines; expected.

## How I would explain this in an interview
"The simulator drives Keycloak's real login, refresh, logout and admin
endpoints, so every event in my pipeline was produced by Keycloak itself. It
plans traffic from a fixed seed and then executes the plan, which makes the
planning unit-testable. All identities are synthetic: reserved email domain and
documentation-only IP ranges."
