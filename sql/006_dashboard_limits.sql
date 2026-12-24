-- Limits for the read-only dashboard role (M9, ADR 0029).
--
-- Why: on the public demo VM, anyone can open Grafana as an anonymous viewer.
-- A viewer can't change anything, but Grafana lets a viewer send its own
-- SELECT to the data source. The role already can't read raw IPs or typed
-- usernames (migration 005), so the remaining risk is load: one huge query,
-- or many at once. These two settings cap both.
--
-- The slowest dashboard query measured in M8 took 13.81 ms at p95, so 5 s
-- leaves a lot of room. Grafana opens at most 5 connections (maxOpenConns in
-- the data source), so 10 never limits the dashboard itself.
--
-- Roles are cluster-wide, and ALTER ROLE is safe to run again.
ALTER ROLE dashboard_reader SET statement_timeout = '5s';
ALTER ROLE dashboard_reader CONNECTION LIMIT 10;
