# Autonomy

| Tier | Behavior | In this repo |
|---|---|---|
| 1 | summarize / notify | n/a |
| 2 | diagnose + recommend, a human acts | **the triage agent (all of `agents/`)** |
| 3 | take a bounded action autonomously | planned: one sandboxed action only (dead-letter replay) |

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

## Where the code goes
`src/triage_lab/executor/` (does not exist yet). The agent package must never import from it.
