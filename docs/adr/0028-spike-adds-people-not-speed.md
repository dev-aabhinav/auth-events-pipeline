# 0028: A traffic spike is more people, not the same people faster

- Status: Accepted (refines the spike mode of 0016)
- Date: 2026-12-23

## Context
- ADR 0016's `spike` mode ran the normal visit mix at 10× the rate, over the
  same 60 synthetic residents. Each resident therefore made about 33 visits
  in 10 minutes instead of about 3.
- Normal visits include typos: 8% have 1–2 wrong passwords, and 2% give up
  after 2–3. At 33 visits, ordinary residents reached 10 failures in 10
  minutes, which is the brute-force threshold (ADR 0027).
- M8 measured the effect over a 4-hour session
  (`bench/results/2026-12-23-m8-measurements/`): **24 false brute-force
  findings**. Every one had its peak window overlapping a spike, and none
  peaked outside one. The real attacks were all flagged.

So the false findings came from the **simulation**, not only from the rule.
A real busy period (exam results, the start of term) brings **more people**,
each behaving normally. Nobody's personal login rate rises tenfold.

## Decision
- `plan_spike(rng, crowd, ...)` draws visits from a **crowd** of
  `SPIKE_MULTIPLIER` (10) × the regular residents: 600 by default.
  `spike_crowd(residents, seed)` builds it.
- The crowd is drawn in the same order as the residents, so **its first 60
  are exactly the regular residents** (tested). Normal, quiet, brute-force,
  spray and admin traffic still use the 60 regulars.
- `seed` (and `forever` at startup) creates the whole crowd in Keycloak.
- **The rule and its thresholds are not changed.** Tuning the rule until the
  bench looked good would fit the detector to the simulator.

## Alternatives considered
- **Raise the threshold** (e.g. to 20). Rejected: it would hide the
  symptom and weaken detection of slower guessing. The cause was the
  traffic shape.
- **Require failures from several IPs, or compare each account with its own
  baseline.** Good ideas for real traffic, where they'd be tuned on real
  data. Changing the rule to fix a simulator artefact would be the wrong
  order.
- **Keep the old spike and document the false positives.** Rejected: the
  spike mode exists to measure the pipeline under load. An unrealistic
  per-person rate makes the detection numbers measure the simulator instead
  of the rule.

## Consequences
- **Verified by re-measuring** with the same driver, seeds and length as M8
  (`bench/results/2026-12-23-m9-spike-crowd/`, 20:00–24:00 UTC):
  - **0 false findings**, against 24 before.
  - Attacks flagged: 4 of 5, as before. The miss is again a brute force
    against an account the simulator had disabled, excluded by design.
  - Load was unchanged in kind: spike runs inserted p50 5,644 rows
    (M8: 5,563).
- **A regression test** (`test_a_spike_adds_people_not_speed`) runs 20
  seeds:
  - the old shape crosses the threshold for every seed (11–19 failures for
    the worst person);
  - the new shape stays below it for every seed (5–8).
  - The threshold is imported from `pipeline/summaries.py`, so a rule
    change re-checks it.
- Keycloak holds 600 synthetic users instead of 60. Seeding them takes
  seconds and is idempotent: an existing user returns HTTP 409, which is
  treated as "already there".
- The thresholds remain judgment, not measurement (ADR 0027). On real
  traffic they would be tuned against a known-good baseline.

## How I would explain this in an interview
"Measuring the pipeline under a 10× spike showed 24 false brute-force
alerts, all during spikes. Before touching the rule I asked whether the
traffic was realistic. My simulator made the same 60 people log in ten times
as often, so ordinary typos added up to an attack pattern. Real spikes are
more people, not faster people. I changed the simulator, wrote a test that
reproduces the old problem and proves the new shape fixes it, and re-ran the
same 4-hour session: 0 false alerts, with every real attack against an
enabled account still caught. I deliberately didn't raise the threshold to
make the numbers look good."
