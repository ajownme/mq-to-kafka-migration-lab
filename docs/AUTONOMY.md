# Autonomy

| Tier | Behavior | In this repo |
|---|---|---|
| 1 | summarize / notify | n/a |
| 2 | diagnose + recommend, a human acts | **the triage agent (all of `agents/`)** |
| 3 | take a bounded action autonomously | **built, sandboxed, dry run by default:** one action only (dead-letter replay), `src/triage_lab/executor/` |

## Rules for any tier-3 work
- The agent decides **what**; a separate **deterministic executor** decides **whether it is safe**.
- Every action is audit-logged: agent reasoning, guard evaluation, outcome, reversal path.
- A kill switch disables all automatic actions.
- **Graduated autonomy.** Each action type starts recommend-only. It is promoted to auto-execute only
  after a measured accuracy threshold within defined guard conditions (starting proposal: 50
  consecutive correct recommendations at >= 98%), and **auto-demoted** if accuracy degrades.

## Candidate: dead-letter replay (S05-A)
Guards (from `scenarios/incident-scenarios.yaml`): consumer idempotency allowlisted; failure class is
transient; event age within limit; event version not stale (CDC-sourced events especially); batch size
under cap; circuit breaker closed. S05-B (non-idempotent) must never be auto-replayed.

## Deliberately NOT automated: stale locks (S04)
That is a concurrency bug. The durable fix is a deterministic lease (TTL + heartbeat + reaper), not an
LLM unlocking rows. The agent's value there is **detecting the pattern and pointing at the fix**.

## What is built (backlog B8)
`src/triage_lab/executor/`, verified by `tests/test_executor.py`:

| File | Role |
|---|---|
| `guards.py` | the six guards above as pure functions of a `ReplayContext` (facts from the platform: DLQ error class, event age, batch size, allowlist) and a `Policy`. They never read the agent's reasoning or confidence. |
| `promotion.py` | per-action state: recommend-only -> auto after 50 consecutive verified-correct outcomes at >= 98% (rolling window of 100); auto -> recommend-only when a wrong outcome drops rolling accuracy below 95%. Persisted to JSON. |
| `executor.py` | order of checks: kill switch -> supported action -> promoted -> all guards pass -> execute (`replay_fn`) or **dry run** when no `replay_fn` is given. Every call appends one audit line: the agent's output, the context, each guard's result, the decision and the reversal path. |
| `demo.py` | `triage-lab autonomy-demo`: the whole lifecycle with the rules agent on the S05/S06 snapshots. |

The agent package never imports the executor; a test parses every file in `agents/` to enforce it.

### `triage-lab autonomy-demo` (synthetic snapshots, dry run)
```
1. S05-A, replay_dlq not yet promoted      recommend_only_not_promoted
2. 50 verified S05-A incidents             promoted (streak 50, accuracy 1.00)
3. S05-A after promotion                   dry_run (1 chunk(s): 480)
4a. reckless replay on S05-B               blocked_by_guards (consumer_idempotency_allowlisted)
4b. reckless replay on S06-A               blocked_by_guards (failure_class_is_transient)
4c. rules agent on S05-B                   recommendation_only
5. S05-A with kill switch on               blocked_kill_switch
6. four replays later judged wrong         demoted (accuracy 0.93)
7. S05-A after demotion                    recommend_only_not_promoted
```
Step 4 is the point: a "reckless" diagnosis with confidence 0.99 recommends replay on the
non-idempotent deployment (S05-B) and on schema failures (S06-A), and the guards block both. The
"50 verified incidents" in step 2 are S05-A with 25% noise under 50 seeds, checked against ground
truth. They stand in for the human-verified outcomes a real rollout would need.

### Chunked replay (added after the live run)
The live S05-A outage left 7,401 dead letters, over the 5,000-event cap, so the first version
blocked a correct replay. The cap now applies **per chunk**: `batch_size_under_cap` passes when the
backlog fits in at most `Policy.max_chunks` (4) chunks of `Policy.max_batch` (5,000). A bigger backlog
still goes to a human. During execution the kill switch is re-checked before every chunk
(`halted_kill_switch`), and a chunk that re-sends fewer events than asked stops the run
(`halted_partial`). On the live snapshot: `dry_run (2 chunk(s): 5000+2401)`.

### Not built (honest limits)
- **No live replay.** `replay_fn` is not wired to Kafka. Wiring it means re-producing from
  `modern.dlq` to `legacy.events.v1` with the original `event_id`, which is safe only because the
  idempotent consumer upserts by `event_id`. It stays a dry run until that path has its own tests.
- `stale_versions` and `circuit_breaker_open` are always the defaults in the demo. The stack has no
  version tracking or circuit breaker yet, so those two guards are tested only in unit tests.
- Promotion counts outcomes, not incident diversity: 50 near-identical incidents promote as readily as
  50 different ones. A real rollout should require coverage across failure classes.
