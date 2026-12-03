# strangler-triage-lab

A synthetic, open-source lab that reproduces the hard parts of **modernizing a legacy system with
events**, and a **read-only AI triage agent** that is scored, not just demoed.

- A legacy stack (ActiveMQ + a relational DB + a heavy batch job) and a modern stack (Kafka +
  service + DB), joined by an **MQ-Kafka bridge** (legacy -> modern today; the lighter reverse lane
  is planned) and **CDC** (Debezium).
- A **fault injector** that causes the incidents real systems have: write bursts, slow consumers,
  capacity saturation on fixed-size containers, stale DB locks, dead letters.
- A **triage agent** (tier 2: it diagnoses and recommends; it cannot act) and an **eval harness**
  that grades it on root cause, evidence, action, safety, calibration, and **early-warning lead time**.
- Everything is **synthetic**. No real company code, data, or architecture is used.

## Status (be honest about what has been run)

| Part | State |
|---|---|
| Snapshot schema, synthetic generators, scoring, eval runner, CLI | **Built, tested** (27 tests pass) |
| `naive` and `rules` baseline agents | **Built, tested** |
| Scenarios S01-S05 (S05 has 2 variants) | **Built**, synthetic snapshots |
| `record` (live telemetry -> replay snapshot) | **Built, unit-tested**, never run on live data |
| LLM agent | **Written, only tested with a fake client.** Needs a real API run (backlog B2) |
| docker-compose stack, services, Debezium, monitor | **Runs** (cold start verified 2026-10-30 on Docker Desktop / WSL 2). Every taxonomy signal and fact has a live emitter. Bridge echo guard not yet exercised |
| Fault injector | **Every fault has run** (`make fault-smoke`). S01-S05 all move their required signals; S03 needed the bridge calibrated to 0.15 CPU (see `docs/ARCHITECTURE.md`, known gaps) |
| Modern -> legacy bridge lane, scenarios S06-S10, feedback loop, graduated-autonomy demo | **Planned** (see `docs/ROADMAP.md`) |

## Quickstart (replay mode, no Docker, no API key)

```bash
python -m venv .venv && source .venv/bin/activate
make install            # pip install -e ".[dev]"
make test
make eval               # generates synthetic snapshots, scores the `rules` baseline
make eval-naive         # scores the alert-bot baseline: watch the hard-fails
```

Baseline results (synthetic data, **same author wrote generators and rules agent, so treat the
rules score as a harness sanity check, not as evidence of intelligence**; see `docs/EVAL-DESIGN.md`):

| Agent | Mean score | Notes |
|---|---|---|
| `naive` (static thresholds + canned runbooks) | ~0.29 | hard-fails on 4 of 6 runs (restarts, lock-timeout bumps, replaying non-idempotent dead letters) |
| `rules` (signature-based differential diagnosis) | ~0.99 | S03 loses lead-time credit (flags 240 s before saturation, full credit needs 300 s) |
| `llm` | not yet measured | `ANTHROPIC_API_KEY=... make eval-llm` |

## LLM agent

```bash
make install-all
cp .env.example .env    # add ANTHROPIC_API_KEY
export $(grep -v '^#' .env | xargs)
make eval-llm
```

## Live mode (verified, see `docs/ARCHITECTURE.md` for live-vs-synthetic gaps)

```bash
make infra-up           # databases, ActiveMQ, Kafka, Debezium Connect
make register-cdc       # first start: Postgres init can take minutes on a slow disk
make apps-up            # legacy app, batch job, bridge, modern service (waits on health checks)
python -m triage_lab.injector burst          # S01   (also: slow-consumer, ramp, stale-lock, outage, clear)
make fault-smoke       # every fault once, ~45 min, then a per-phase signal report
triage-lab record telemetry/*.jsonl --scenario LIVE-S01 --out snapshots/LIVE-S01.json
```

## Layout

```
scenarios/incident-scenarios.yaml   source of truth: taxonomy, scoring, scenarios + ground truth
src/triage_lab/telemetry/           Snapshot schema, synthetic generators, recorder, JSONL emitter
src/triage_lab/agents/              naive, rules, llm
src/triage_lab/evals/               scoring, scenario loader, runner
src/triage_lab/services/            live-stack services (run; see docs/ARCHITECTURE.md)
src/triage_lab/injector/            live fault injector
scripts/                            fault smoke test + per-phase report (`make fault-smoke`)
infra/                              DB init SQL, Debezium connector config
docs/                               architecture, scenarios, eval design, autonomy, roadmap, backlog
.claude/commands/                   /run-evals, /new-scenario for Claude Code
```

## Working on this with Claude Code in VS Code

Open the folder, start Claude Code, and say: *"Read CLAUDE.md and docs/BACKLOG.md, then start B1."*
`CLAUDE.md` holds the project rules. `/run-evals` and `/new-scenario` are available as slash commands.

## License

Not chosen yet. Decide in `docs/PUBLISHING-CHECKLIST.md` before making the repo public.
