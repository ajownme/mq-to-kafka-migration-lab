"""`migration-lab`: produce the incident dataset (docs/DATA-CONTRACT.md).

gen-snapshots  deterministic synthetic snapshots for every scenario
record         live telemetry JSONL (from the Docker stack) -> a replay snapshot
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .scenarios import expand, load_spec, snapshot_name
from .telemetry.record import record_snapshot
from .telemetry.synth import generate

DEFAULT_SCENARIOS = "scenarios/incident-scenarios.yaml"


def cmd_gen_snapshots(a: argparse.Namespace) -> int:
    for scn in expand(load_spec(a.scenarios)):
        snap = generate(scn["base_id"], scn.get("facts") or None, scn["id"])
        snap.scenario_id = scn["id"]
        snap.save(Path(a.out) / snapshot_name(scn))
        print(f"wrote {Path(a.out) / snapshot_name(scn)}  ({len(snap.samples)} samples)")
    return 0


def cmd_record(a: argparse.Namespace) -> int:
    facts = dict(kv.split("=", 1) for kv in a.fact or [])
    for k, v in facts.items():                     # --fact consumer_idempotent=false -> bool
        facts[k] = {"true": True, "false": False}.get(v.lower(), v)
    snap = record_snapshot(a.inputs, a.scenario, facts, since=a.since, until=a.until)
    snap.save(a.out)
    print(f"wrote {a.out} ({len(snap.samples)} samples)")
    return 0


def cmd_contract_check(a: argparse.Namespace) -> int:
    from .contract import check
    rep = check()
    for line in rep.ok:
        print(f"ok      {line}")
    for line in rep.waived:
        print(f"WAIVED  {line}")
    for line in rep.errors:
        print(f"ERROR   {line}")
    print(f"\n{len(rep.errors)} error(s), {len(rep.waived)} waived")
    return 1 if rep.errors else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="migration-lab")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("gen-snapshots", help="generate synthetic replay snapshots")
    g.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    g.add_argument("--out", default="snapshots")
    g.set_defaults(fn=cmd_gen_snapshots)

    r = sub.add_parser("record", help="turn live telemetry JSONL into a replay snapshot")
    r.add_argument("inputs", nargs="+")
    r.add_argument("--scenario", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--fact", action="append", help="key=value static fact, repeatable")
    r.add_argument("--since", type=float, help="unix ts: start of the window, becomes t_s=0")
    r.add_argument("--until", type=float, help="unix ts: end of the window (exclusive)")
    r.set_defaults(fn=cmd_record)

    c = sub.add_parser("contract-check", help="schema registry: immutability, compatibility, readers")
    c.set_defaults(fn=cmd_contract_check)

    a = p.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
