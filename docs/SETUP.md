# Setup

Two ways to run the lab. **Replay mode** needs only Python and runs in seconds; it is what CI runs.
**Live mode** runs the full stack in Docker and is how the telemetry and the faults were validated.

## Replay mode (Python 3.11+, no Docker, no API key)

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest -q
triage-lab gen-snapshots             # synthetic snapshots -> snapshots/
triage-lab eval --agent rules        # also: --agent naive
triage-lab robustness --agent rules  # scores under noise and dropped samples
```

Live snapshots recorded from the stack are committed in `snapshots-live/`; score against them with
`triage-lab eval --agent rules --snapshots snapshots-live --label live`.

## LLM agent

```bash
pip install -e ".[dev,agent]"
cp .env.example .env                 # set ANTHROPIC_API_KEY (and optionally TRIAGE_MODEL)
triage-lab eval --agent llm
```

## Live mode (Docker)

What it was validated on: Docker Desktop 29.9 on Windows 11 (WSL 2), 8 CPUs, 8 GB RAM, a 5400 rpm
laptop HDD. The stack uses about 3 GB of RAM (Kafka ~1.8 GB, Debezium Connect ~0.55 GB).

| Step | With make | Without make (e.g. Windows) |
|---|---|---|
| install with service libs | `make install-all` | `pip install -e ".[dev,agent,services]"` |
| start everything | `make apps-up` | `docker compose --profile apps up -d --build --wait` |
| register CDC (once per fresh stack) | `make register-cdc` | `curl -X POST -H "Content-Type: application/json" --data @infra/debezium/legacy-connector.json http://localhost:8083/connectors` |
| fault smoke test (~45 min) | `make fault-smoke` | `bash scripts/fault_smoke.sh results/fault-smoke.phases` then `python scripts/phase_report.py results/fault-smoke.phases` |
| record live snapshots (~3.5 h) | | `python scripts/record_live.py [S01 S05-A ...]` |
| stop and wipe | `make down` | `docker compose --profile apps down -v` |

On Windows PowerShell use `curl.exe` (plain `curl` is an alias for `Invoke-WebRequest`) and quote
the data file: `--data "@infra/debezium/legacy-connector.json"`.

Expect on a slow disk: first start ~5 min (Postgres first-time init ~3 min). The stack noticeably
slows the machine; stop it when not in use.

## Telemetry and faults

Services write one JSON line every 10 s to `telemetry/<component>.jsonl`. Faults are switched at
runtime through `telemetry/control.json`, written by the host-side injector:

```bash
python -m triage_lab.injector burst            # S01   batch job runs 500k rows over 300 s
python -m triage_lab.injector slow-consumer    # S02   +800 ms per message
python -m triage_lab.injector ramp             # S03   50 -> 900 events/s over 1080 s
python -m triage_lab.injector stale-lock       # S04   idle-in-transaction lock on 1,000 rows
python -m triage_lab.injector outage           # S05   modern DB "unreachable" for 240 s
python -m triage_lab.injector schema-drift     # S06   30% of new events use schema_version 2
python -m triage_lab.injector stall            # S08   consumer pauses, stays in its group
python -m triage_lab.injector clear            # undo all switches
triage-lab record telemetry/*.jsonl --scenario LIVE-S01 --since <unix ts> --until <unix ts> \
    --out snapshots-live/LIVE-S01.json
```

For S05-B (non-idempotent consumer), recreate the modern service with
`MODERN_IDEMPOTENT=false docker compose --profile apps up -d --force-recreate modern-service`.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `docker: command not found` right after installing | open a new terminal (PATH is read at start) |
| Docker says Virtual Machine Platform is missing | enable it in an **elevated** PowerShell: `dism.exe /online /enable-feature /featurename:VirtualMachinePlatform /all /norestart`, then restart Windows |
| modern service shows no CDC data | the Debezium connector is not registered (step "register CDC") |
| `fault_smoke.sh` waits on "drained" forever | consumer cannot keep up; check `docker compose logs modern-service` |
| everything is slow | expected on an HDD; give commands minutes, not seconds |
