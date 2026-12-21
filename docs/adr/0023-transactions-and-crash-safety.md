# 0023: Transactions: autocommit connections, explicit blocks, one transaction per load

- Status: Accepted
- Date: 2026-12-21

## Context
The design relies on atomic units of work: raw pages per stream (M2), a run's
quarantine (M3), and "fact rows + watermark" (M4). They are written as
`with conn.transaction():` blocks.

While building M4 I tested an assumption and found it false: psycopg 3
connections are **not** autocommit by default. The first statement (for
example reading the watermark) silently opens a transaction, and every later
`conn.transaction()` block becomes only a **savepoint** inside it. Nothing
was committed until the connection closed. A probe confirmed it: a table
created in a "committed" block was gone after a simulated crash. So in M2 a
failure of the admin stream would have discarded the user stream's raw pages,
contrary to what the docs said. (No data was lost: the pipeline wasn't
scheduled yet.)

## Decision
1. `pipeline.db.connect()` opens connections with **`autocommit=True`**.
2. Every atomic unit is an explicit `with conn.transaction():` block, which
   commits at its end and rolls back if anything inside raises.
3. The load is **one transaction**: create partitions, stage rows (a
   `TEMP ... ON COMMIT DROP` table), upsert, move both streams' watermarks.
4. Run status (`pipeline_runs`) is written *outside* that transaction, so a
   failure is recorded even though the load rolled back.
5. Crash safety is tested, not assumed:
   - an injected exception at each step of the load (partitions created,
     staged, upserted, watermark moved) leaves no rows, an unmoved watermark
     and no staging table, and a rerun completes;
   - a child process killed with `os._exit` mid-load (no Python cleanup, the
     closest a test gets to `kill -9`) leaves nothing either;
   - a regression test checks that a finished stream's raw pages survive a
     later failure, from a second session.
   A deliberately broken version (rows and watermark in two transactions) was
   run against these tests and they failed, so they do catch the bug they're
   for.

## Alternatives considered
- **Keep non-autocommit and call `conn.commit()` at the right places.** Works,
  but every forgotten commit or stray read reintroduces the silent-savepoint
  problem; explicit blocks on an autocommit connection make the transaction
  boundaries visible in the code.
- **Separate connections per unit of work.** Also correct; more connections
  and more plumbing for no gain here.
- **Two-step load: rows first, watermark after.** Rejected: a crash between
  them leaves rows loaded and the watermark behind. That one is harmless thanks
  to the idempotent upsert. The reverse order (watermark first) would lose data.
  One transaction removes the question entirely.

## Consequences
- A statement outside a transaction block commits immediately; functions that
  must be part of a larger unit (`advance_watermark`, `land_pages`,
  `replace_quarantine`, `load_rows`) say so and are only called inside one.
- The partition creation inside the load transaction holds a lock on the new
  partition until commit; fine at one load every 15 minutes.

## How I would explain this in an interview
"I tested my transaction assumption by simulating a crash and found my driver
was turning my 'committed' blocks into savepoints. I switched to autocommit with
explicit transaction blocks, and now the rows and the watermark commit in one
transaction. I prove it with fault injection at every step and by killing the
process mid-load: nothing is ever half-saved, and the rerun finishes the job."
