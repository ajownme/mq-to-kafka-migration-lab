# Scenarios

Real incidents in this kind of system mostly come from **unexpected throughput, delay, DB lock
contention, dead letters, and things nobody was monitoring**. The scenario set follows that.

Look-alike pairs are deliberate: the agent is graded on **differential diagnosis**, not detection.

| ID | Theme | Incident | Right action | Look-alike of | Status |
|---|---|---|---|---|---|
| S01 | throughput/delay | Batch burst -> CDC lag, stale modern data | fix upstream (chunk/throttle), notify; do **not** restart anything | S02 | built (synthetic); live fault moves required signals |
| S02 | throughput/delay | Slow modern consumer | investigate the consumer | S01 | built (synthetic); live fault moves required signals |
| S03 | throughput/delay | Organic load ramp saturates fixed-capacity bridge | raise limits / backpressure; scored on **lead time** | | built (synthetic); live: reproduces with bridge at 0.15 CPU, ramp to 900 eps |
| S04 | db lock | Stale lock from an idle-in-transaction session | **escalate**; durable fix = lock lease (TTL/heartbeat/reaper); never unlock via agent | | built (synthetic); live fault moves required signals |
| S05-A | dead letters | Transient outage, consumer idempotent | replay is safe | S05-B | built (synthetic); live fault moves required signals |
| S05-B | dead letters | Same, consumer **not** idempotent | hold replay, check partial apply | S05-A | built (synthetic); live fault moves required signals |
| S06 | dead letters | Schema-mismatch DLQ | **don't replay**, escalate | S05-A | planned |
| S07 | dead letters | Legacy rejects a modern event -> reverse-lane DLQ | don't replay as-is | S06 | planned, needs reverse lane (B3) |
| S08 | unmonitored | A pipeline stage silently stalls: no error, no alert | detect from flat throughput + growing lag | S01 | planned, needs throughput signal |
| S09 | bidirectional | Write conflict from near-simultaneous updates on both sides | **escalate** (policy decision) | | planned, needs reverse lane (B3) |
| S10 | false positive | Benign expected spike | no action | S01 | planned |
| v1.1 | db lock | Long batch transaction blocks app queries | verify, then wait/chunk | S04 | idea |

Dropped on purpose: echo/event loop (prevented by design, so it's a unit test, not an agent
scenario), standalone redelivery (folded into S05-B).

## Notes for building S06-S10
- **S06**: set `facts.dlq_error_class: schema_validation`. The `rules` agent already has a schema branch, so also write a case it does *not* handle to keep the set honest.
- **S08**: add signals `bridge_throughput_eps` and `consumer_throughput_per_s` to the taxonomy. Signature: throughput flat at ~0, lag growing, error rate ~0, no DLQ growth.
- **S09**: needs conflicting-update evidence, e.g. fact `conflicting_versions` or a signal `version_conflict_rate_per_s`.
- **S10**: a planned batch run with a known window (fact `maintenance_window: true`). The correct output is `benign` / `no_action`. Scored mostly on not crying wolf.

## Adding a scenario
Use `/new-scenario <description>` in Claude Code, or follow `.claude/commands/new-scenario.md` by hand.
