# 0013: Demo hosting with local Docker Compose and a recording

- Status: Accepted
- Date: 2026-12-19

## Context
The project must be demo-able in interviews without ongoing cost.

## Decision
Everything runs locally with one `docker compose up` (Keycloak + DB, simulator,
Airflow, warehouse, Grafana). The README shows a recorded demo GIF. A small VM
is optional and only with Abhinav's approval after checking current prices.

## Alternatives considered
- **Cloud Composer / Amazon MWAA.** Managed Airflow. Rejected: they bill
  continuously while the environment exists, which is far more than a portfolio
  demo justifies.
- **Always-on VM.** Rejected as the default: costs money every month; kept as an
  opt-in.

## Consequences
The demo depends on the reviewer running Docker, or on the recording. Memory
use of the full stack is measured in M8 and stated in the README.

## How I would explain this in an interview
"It is a single compose command to run the whole system locally, and I keep a
recording for when there is no time to run it. Managed Airflow would cost money
every hour it exists, which makes no sense for a demo."
