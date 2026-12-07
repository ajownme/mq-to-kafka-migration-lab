# Setup

Two ways to run the lab. **Replay mode** needs only Python and runs in seconds; it is what CI runs.
**Live mode** runs the full pipeline in Docker; it is where faults are injected and incidents recorded.

## Replay mode (Python 3.11+, no Docker)

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -e ".[dev,services]"     # services: client libs for the service unit tests
pytest -q
migration-lab gen-snapshots          # synthetic snapshots -> snapshots/
python scripts/compare_live.py       # live vs synthetic, per fault (docs/RESULTS.md)
python scripts/package_data.py 1     # build the incident dataset release -> dist/
```

Live snapshots recorded from the stack are committed in `snapshots-live/`. To score triage agents
on them, see [ai-incident-triage-agents](https://github.com/ajownme/ai-incident-triage-agents).

## Live mode (Docker)

What it was validated on: Docker Desktop 29.9 on Windows 11 (WSL 2), 8 CPUs, 8 GB RAM, a 5400 rpm
laptop HDD. The stack uses about 3 GB of RAM (Kafka ~1.8 GB, Debezium Connect ~0.55 GB).

| Step | With make | Without make (e.g. Windows) |
|---|---|---|
| install with service libs | `make install-all` | `pip install -e ".[dev,services]"` |
| start everything | `make apps-up` | `docker compose --profile apps up -d --build --wait` |
| register CDC (once per fresh stack) | `make register-cdc` | `curl -X POST -H "Content-Type: application/json" --data @infra/debezium/legacy-connector.json http://localhost:8083/connectors` |
| fault smoke test (~45 min) | `make fault-smoke` | `bash scripts/fault_smoke.sh results/fault-smoke.phases` then `python scripts/phase_report.py results/fault-smoke.phases` |
| crash test (~7 min per run) | `make delivery-test` | `python scripts/delivery_test.py [--targets activemq,kafka --backlog 8 --persistent]` |
| record live snapshots (~4 h) | | `python scripts/record_live.py [S01 S05-A ...]` |
| after a schema change in `infra/postgres/` | | `docker compose --profile apps down -v`, then start and register CDC again (init scripts only run on fresh volumes) |
| stop and wipe | `make down` | `docker compose --profile apps down -v` |

On Windows PowerShell use `curl.exe` (plain `curl` is an alias for `Invoke-WebRequest`) and quote
the data file: `--data "@infra/debezium/legacy-connector.json"`.

Expect on a slow disk: first start ~5 min (Postgres first-time init ~3 min). The stack noticeably
slows the machine; stop it when not in use.

## Dashboards (optional, P3)

```bash
docker compose --profile apps --profile observability up -d
```
Grafana: http://localhost:3000 (anonymous viewer; `admin`/`admin` to edit), with the dashboard "MQ -> Kafka
migration lab" as home. Prometheus: http://localhost:9090. The `metrics` service serves the
latest line of each `telemetry/*.jsonl` file as `lab_<signal>{component=...}`, the same files the
incident recorder reads. On a slow disk Grafana's first start takes a few minutes (measured
~4.5 min: it migrates its own database). The dashboard JSON is generated: edit
`scripts/gen_dashboard.py`, then run it.

## Telemetry and faults

Services write one JSON line every 10 s to `telemetry/<component>.jsonl`. Faults are switched at
runtime through `telemetry/control.json`, written by the host-side injector:

```bash
python -m migration_lab.injector burst            # S01   batch job runs 500k rows over 300 s
python -m migration_lab.injector slow-consumer    # S02   +800 ms per message
python -m migration_lab.injector ramp             # S03   50 -> 900 events/s over 1080 s
python -m migration_lab.injector stale-lock       # S04   idle-in-transaction lock on 1,000 rows
python -m migration_lab.injector outage           # S05   modern DB "unreachable" for 240 s
python -m migration_lab.injector schema-drift     # S06   30% of new events use schema_version 2
python -m migration_lab.injector reverse-reject   # S07   30% of modern updates break a legacy rule
python -m migration_lab.injector stall            # S08   consumer pauses, stays in its group
python -m migration_lab.injector conflict --n 20  # S09   both systems update the same 20 records
python -m migration_lab.injector clear            # undo all switches
migration-lab record telemetry/*.jsonl --scenario LIVE-S01 --since <unix ts> --until <unix ts> \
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
