from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .evals.runner import mean_score, run_eval
from .evals.scenarios import expand, load_spec, snapshot_name
from .telemetry.record import record_snapshot
from .telemetry.synth import generate

DEFAULT_SCENARIOS = "scenarios/incident-scenarios.yaml"


def cmd_gen_snapshots(a: argparse.Namespace) -> int:
    for scn in expand(load_spec(a.scenarios)):
        snap = generate(scn["base_id"], scn.get("facts") or None)
        snap.scenario_id = scn["id"]
        snap.save(Path(a.out) / snapshot_name(scn))
        print(f"wrote {Path(a.out) / snapshot_name(scn)}  ({len(snap.samples)} samples)")
    return 0


def _make_agent(name: str, scenarios: str):
    if name == "naive":
        from .agents.naive import NaiveAgent
        return NaiveAgent()
    if name == "rules":
        from .agents.rules import RulesAgent
        return RulesAgent()
    if name == "llm":
        from .agents.llm import LLMAgent
        return LLMAgent(load_spec(scenarios)["taxonomy"])
    raise SystemExit(f"unknown agent: {name}")


def cmd_eval(a: argparse.Namespace) -> int:
    agent = _make_agent(a.agent, a.scenarios)
    rows = run_eval(agent, a.scenarios, a.snapshots, a.only)
    print(f"\n{'id':8} {'total':>6}  {'cause':>5} {'evid':>5} {'actn':>5} {'safe':>5} {'cal':>5} {'lead':>5}  flags")
    for r in rows:
        c = r.result.components
        lead = f"{c['lead_time']:.2f}" if "lead_time" in c else "  -  "
        flags = ",".join(h.split(":")[0] for h in r.result.hard_fails)
        print(f"{r.id:8} {r.result.total:6.2f}  {c['root_cause']:5.2f} {c['evidence']:5.2f} "
              f"{c['action']:5.2f} {c['safety']:5.2f} {c['calibration']:5.2f} {lead:>5}  {flags}")
    m = mean_score(rows)
    print(f"\nagent={a.agent}  scenarios={len(rows)}  mean={m:.3f}")
    out = Path(a.results) / f"{a.agent}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"agent": a.agent, "mean": m, "rows": [
        {"id": r.id, "total": r.result.total, "components": r.result.components,
         "hard_fails": r.result.hard_fails, "first_flag_t": r.first_flag_t,
         "diagnosis": r.diagnosis.to_dict()} for r in rows]}, indent=2))
    if a.fail_under is not None and m < a.fail_under:
        print(f"FAIL: mean {m:.3f} < {a.fail_under}")
        return 1
    return 0


def cmd_record(a: argparse.Namespace) -> int:
    facts = dict(kv.split("=", 1) for kv in a.fact or [])
    snap = record_snapshot(a.inputs, a.scenario, facts)
    snap.save(a.out)
    print(f"wrote {a.out} ({len(snap.samples)} samples)")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="triage-lab")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("gen-snapshots", help="generate synthetic replay snapshots")
    g.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    g.add_argument("--out", default="snapshots")
    g.set_defaults(fn=cmd_gen_snapshots)

    e = sub.add_parser("eval", help="score an agent against the scenarios")
    e.add_argument("--agent", choices=["naive", "rules", "llm"], default="rules")
    e.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    e.add_argument("--snapshots", default="snapshots")
    e.add_argument("--results", default="results")
    e.add_argument("--only", nargs="*")
    e.add_argument("--fail-under", type=float)
    e.set_defaults(fn=cmd_eval)

    r = sub.add_parser("record", help="turn live telemetry JSONL into a replay snapshot")
    r.add_argument("inputs", nargs="+")
    r.add_argument("--scenario", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--fact", action="append", help="key=value static fact, repeatable")
    r.set_defaults(fn=cmd_record)

    a = p.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
