# Wake latency — measurements (Phase 3)

Measured 2026-12-03, before changing anything. All numbers are
statistics over timestamps only — no message content, no tokens.

## Method

- **Queue side**: read-only (`mode=ro`) queries on the live
  `queue.db`. The retained history at measurement time was 67
  records, created 2026-12-03 08:25–10:45 UTC, all of them
  claimed, 31 replied. Distributions below are over
  `created_at → claimed_at` (n=67) and `claimed_at → replied_at`
  (n=31) in whole seconds (the queue stores second resolution).
- **Hook side**: the hook invocation log
  (`discord_bridge_pending.jsonl`), 2,528 live (non-dry-run)
  invocations over 08:19–11:50 UTC the same day: poll gaps,
  per-invocation duration, wake outcomes, and the record ids in
  each wake payload.
- **Cooldown simulation**: the Phase 2 channel cooldown (120s,
  DM/owner exempt, newer-row breaks it) replayed over the day's
  128 recorded wakes to estimate its effect before it ships.

## Results

### The poll is not the bottleneck

| Stage | median | p90 | max |
| --- | --- | --- | --- |
| poll gap between hook invocations | 5.0 s | 5.0 s | 33.7 s |
| hook execution duration | 73 ms | 86 ms | 5.6 s (one restart poll) |
| created → first wake carrying the record | 2.5 s | 3.5 s | 4.5 s |
| created → claimed | 8 s | 19 s | 148 s |
| claimed → replied | 14 s | 54 s | 147 s |

A 5s poll yields an average ~2.5s wait for the next poll, and the
measurements match that almost exactly — the hook and its
(indexed, see `tests/test-targeted.mjs`) pending SELECT are
healthy. Shortening the poll interval is not available anyway
(5s is the hooks-runtime minimum) and would buy ~2s at most.

### Where the time actually goes

- **First wake → claim** (created→claimed minus created→wake):
  typically ~5s, tail to ~140s. This is **agent-runtime startup**
  — a worker agent has to be spawned, read the wake payload and
  call `/pending`. That machinery lives outside this repo; the
  repo cannot shorten it, and this document does not pretend
  otherwise.
- **Claim → reply**: median 14s of agent work (reading context,
  generating, sending). Also outside the repo.
- The anecdotal "worker startup once took 10–24 minutes" report
  does **not** appear in this dataset: the worst created→claimed
  is 148s. The retained queue history only reaches back to
  08:25 UTC today (compaction prunes older terminal rows), so
  the report can neither be confirmed nor refuted from queue
  data; it most plausibly described a runtime stall, which
  leaves no trace in queue timestamps beyond the gap itself.
- Split at the core switch (982b4b3 went live ~09:39 UTC):
  created→claimed before — median 9s, p90 23s, max 148s (n=56);
  after — median 7s, max 9s (n=11). Small samples; no regression,
  and the tail shrank, but n=11 is too small to claim a win.

### The one repo-side problem the data does show: re-wake noise

58 records appeared in wake payloads; they were carried **219
times** — a median of 2 wakes per record, max 30, with 46 of 58
records woken more than once. While the runtime is still
starting up (~5–15s), every 5s poll re-wakes for the same
unclaimed rows. Each such wake costs a worker spawn decision
even when it ends in "already handled".

The Phase 2 channel cooldown targets exactly this. Replaying
the day's 128 wakes through the cooldown rules (guild channels,
120s, newer row / DM / owner exempt):

- **58 of 128 wake invocations would have been suppressed
  entirely** (all their channels in cooldown);
- wake-row appearances drop **219 → 88 (−60%)**.

That is a simulation on measured data, not a live A/B; the
cooldown ships with Phase 2 and its live effect can be re-measured
with this same method after a day of operation.

## What was changed in the repo

- Nothing in Phase 3 itself: the measurement says the repo's
  own stages (poll, query, claim SQL) are already fast, and the
  one repo-fixable inefficiency (re-wake noise) was already
  addressed by the Phase 2 cooldown, quantified above.
- Deliberately NOT done: shrinking the wake payload further
  (it is already 7 small fields per record and capped by
  `hook_wake_limit`), or "optimising" the claim path (EXPLAIN
  shows indexed lookups; `/status` counts are `COUNT(*)` over
  the same indexes).

## Re-measuring

Repeat the two queries above (any `mode=ro` sqlite3 client) and
the log replay after a day on the new hook; compare
created→claimed percentiles and wakes-per-record against the
baselines in this file (median 8s / 2.0 wakes per record,
219 appearances per 58 records).
