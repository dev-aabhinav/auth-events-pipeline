# 0002: Keycloak 26.8 as the event source

- Status: Accepted
- Date: 2026-12-19

## Context
The pipeline needs a real source of authentication events (logins, failed
logins, token refreshes, logouts, admin changes) that I can run locally, fill
with synthetic traffic, and query through an API, with no cost and no real
users' data.

## Decision
Run **Keycloak 26.8.3** (latest release on Maven Central on 2026-12-19) in
Docker with its own PostgreSQL 18 database (Keycloak 26.8 is built and tested
against PostgreSQL 18). One demo realm with user events and admin events
(including representation) enabled and an event expiry set. The pipeline reads
events through the Admin REST API using a dedicated service-account client
with only the `view-events` and `view-users` roles.

How the events endpoints filter by time, paginate and order, and whether events
have stable IDs, is verified against this exact version in M1 and recorded in
its own ADR. Nothing in the extract design is final until then.

## Alternatives considered
- **Auth0 / Okta log APIs.** Real SaaS products with good log APIs. Rejected:
  free tiers limit log retention and rate, traffic generation through hosted
  login pages is awkward, and the demo would depend on an external account.
- **Synthetic log files only.** Simplest. Rejected: no real API means no
  pagination, token expiry, time filters or late events, which are exactly the
  problems this project is meant to show I can handle.
- **Other self-hosted IdPs (Authentik, Zitadel).** Rejected: Keycloak is the most
  widely deployed open-source IdP and the one interviewers are most likely to
  know.

## Consequences
- Realistic API behaviour (OAuth tokens, paging) without cost.
- Keycloak stores events in its own database and deletes them after the
  configured expiry, so the pipeline must run more often than the expiry.
- Keycloak's documentation states that writes of events use PostgreSQL's
  asynchronous commit; this is a durability detail to keep in mind when
  reasoning about events that appear late.
- Polling the Admin API is not how one would do this at very large scale; see
  `docs/SYSTEM_DESIGN.md` (event listener SPI, streaming).

## How I would explain this in an interview
"I wanted a source that behaves like production: an authenticated API with
paging, time filters and late events. Keycloak gives me that locally for free,
and I drive it with a simulator that only creates fake users."
