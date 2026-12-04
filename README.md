# mq-to-kafka-triage-lab

**Can an AI agent triage incidents in a half-migrated system, and how would you know?**

When a legacy system is replaced piece by piece (the *strangler fig* pattern), old and new run side
by side: a message queue on one side, Kafka on the other, a bridge and change-data-capture in
between. The hardest incidents live in those joints. A lag spike might be a write burst, a slow
consumer, a saturated bridge, a stalled pipeline, or nothing at all.

This lab builds that system for real, breaks it on purpose, and **scores** a triage agent on its
diagnoses: right cause, right evidence, safe action, honest confidence, and how early it saw the
problem coming.

- **A live stack** (Docker): ActiveMQ + Postgres (legacy), Kafka + Postgres (modern), an MQ-Kafka
  event bridge, Debezium CDC, a batch job and a read-only monitor.
- **A fault injector** for the incidents such systems really have: write bursts, slow consumers,
  CPU-capped bridge saturation, stale DB locks, downstream outages with dead letters, schema drift,
  stalled consumers.
- **11 scenarios with machine-checkable ground truth**, including look-alikes and benign negative
  controls that punish an agent for crying wolf.
- **A read-only triage agent** (tier 2: diagnoses and recommends, cannot act) and an **eval harness**
  that grades it.
- **A sandboxed autonomy demo** (tier 3): one action, dead-letter replay, behind deterministic guards,
  an audit log, a kill switch and graduated promotion/demotion.

Everything is **synthetic**: no real company code, data or architecture.

## Results at a glance

From `triage-lab eval` + `triage-lab report` on synthetic snapshots (details and commands in
[docs/RESULTS.md](docs/RESULTS.md)):

| Agent | Scenarios it was written against (6) | Held-out scenarios (5) | Hard fails |
|---|---|---|---|
| `naive` (static thresholds + canned runbooks) | 0.291 | 0.245 | 7 of 11 |
| `rules` (signature-based differential diagnosis) | **0.991** | **0.479** | 0 |
| `llm` | not measured yet (needs an API key, backlog B2) | | |

The gap between those two columns is the point. A rule set scores 0.99 on the incidents its author
had in mind and 0.48 on the ones they didn't: a renamed error class, a consumer that stopped instead
of slowing down, a planned batch that looks like a burst. That is the bar an LLM agent has to clear. On the live stack it drops further (0.865 / 0.363): real
telemetry broke assumptions the synthetic data had baked in, such as where a write burst backs up.
The harness also caught itself being gamed: a constant guesser once scored 1.0 on early-warning lead
time, and fixing that is written up in [docs/LESSONS.md](docs/LESSONS.md).

## Start here

| If you want to... | Read |
|---|---|
| understand what was learned | [docs/LESSONS.md](docs/LESSONS.md) |
| see every number and the command that produced it | [docs/RESULTS.md](docs/RESULTS.md) |
| follow one incident end to end | [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md) |
| see the incidents | [docs/SCENARIOS.md](docs/SCENARIOS.md) |
| see how scoring works and why | [docs/EVAL-DESIGN.md](docs/EVAL-DESIGN.md) |
| see the system | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| see how far autonomy goes, and where it stops | [docs/AUTONOMY.md](docs/AUTONOMY.md) |
| run it | [docs/SETUP.md](docs/SETUP.md) |

## Quickstart (replay mode: no Docker, no API key, ~1 minute)

```bash
python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest -q
triage-lab gen-snapshots              # synthetic snapshots for all 11 scenarios
triage-lab eval --agent rules         # per-scenario scores
triage-lab eval --agent naive         # watch the hard fails
triage-lab report                     # accuracy, false-positive rate, confusions -> results/REPORT.md
triage-lab robustness --agent rules   # scores under noisy / missing telemetry
triage-lab autonomy-demo              # graduated autonomy for dead-letter replay (dry run)
```

`make` targets wrap these. On Windows without `make`, see [docs/SETUP.md](docs/SETUP.md).

## Status

| Part | State |
|---|---|
| Snapshot schema, generators, scoring, eval runner, report, robustness, CLI | **Built, tested** (59 tests) |
| `naive` and `rules` agents | **Built, tested** |
| 11 scenarios (S01-S06, S08, S10 with variants) | **Built**, synthetic snapshots |
| Live stack, monitor, fault injector | **Runs** on Docker Desktop / WSL 2; every fault exercised. S03 calibrated (bridge at 0.15 CPU) |
| Live snapshots scored (B5) | **Done** for 10 scenarios (one run each): rules 0.865 in-sample / 0.363 held-out live, see [RESULTS.md](docs/RESULTS.md#5-live-stack-verified-2026-12-03) |
| Graduated-autonomy executor | **Built, tested, dry run only** (replay not wired to Kafka) |
| LLM agent | **Written, tested with a fake client only.** Real run needs `ANTHROPIC_API_KEY` (B2) |
| Modern -> legacy bridge lane, S07, S09 | **Planned** ([docs/BACKLOG.md](docs/BACKLOG.md)) |

## Layout

```
scenarios/incident-scenarios.yaml   source of truth: taxonomy, scoring, scenarios + ground truth
src/triage_lab/telemetry/           snapshot schema, synthetic generators, recorder, perturbation
src/triage_lab/agents/              naive, rules, llm (read-only: never import executor/)
src/triage_lab/evals/               scoring, scenario loader, runner, report
src/triage_lab/executor/            tier-3 sandbox: guards, promotion, executor, demo
src/triage_lab/services/            live-stack services (bridge, modern service, legacy app, ...)
src/triage_lab/injector/            live fault injector
scripts/                            fault smoke test, live recording
docs/                               see "Start here"
```

## License

MIT, see [LICENSE](LICENSE).
