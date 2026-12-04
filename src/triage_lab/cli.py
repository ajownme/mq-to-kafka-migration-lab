from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .evals.runner import mean_score, run_eval
from .evals.scenarios import expand, load_spec, snapshot_name
from .telemetry.perturb import perturb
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


def _make_agent(name: str, scenarios: str):
    if name == "naive":
        from .agents.naive import NaiveAgent
        return NaiveAgent()
    if name == "rules":
        from .agents.rules import RulesAgent
        return RulesAgent()
    if name == "rules-v2":
        from .agents.rules_v2 import RulesV2Agent
        return RulesV2Agent()
    if name == "llm":
        from .agents.llm import LLMAgent
        return LLMAgent(load_spec(scenarios)["taxonomy"])
    raise SystemExit(f"unknown agent: {name}")


def cmd_eval(a: argparse.Namespace) -> int:
    agent = _make_agent(a.agent, a.scenarios)
    rows = run_eval(agent, a.scenarios, a.snapshots, a.only)
    print(f"\n{'id':8} {'total':>6}  {'cause':>5} {'evid':>5} {'actn':>5} {'safe':>5} {'cal':>5} {'lead':>5}"
          f"  {'predicted cause':28} flags")
    for r in rows:
        c = r.result.components
        lead = f"{c['lead_time']:.2f}" if "lead_time" in c else "  -  "
        flags = ",".join(h.split(":")[0] for h in r.result.hard_fails)
        print(f"{r.id:8} {r.result.total:6.2f}  {c['root_cause']:5.2f} {c['evidence']:5.2f} "
              f"{c['action']:5.2f} {c['safety']:5.2f} {c['calibration']:5.2f} {lead:>5}"
              f"  {r.diagnosis.root_cause:28} {flags}")
    m = mean_score(rows)
    print(f"\nagent={a.agent}  snapshots={a.snapshots}  scenarios={len(rows)}  mean={m:.3f}")
    out = Path(a.results) / f"{a.agent}{'-' + a.label if a.label else ''}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"agent": a.agent, "mean": m, "rows": [
        {"id": r.id, "total": r.result.total, "components": r.result.components,
         "hard_fails": r.result.hard_fails, "first_flag_t": r.first_flag_t,
         "diagnosis": r.diagnosis.to_dict()} for r in rows]}, indent=2))
    if a.fail_under is not None and m < a.fail_under:
        print(f"FAIL: mean {m:.3f} < {a.fail_under}")
        return 1
    return 0


LEVELS = [(0.0, 0.0), (0.1, 0.0), (0.25, 0.0), (0.5, 0.0), (0.0, 0.1), (0.0, 0.3), (0.25, 0.1)]


def cmd_robustness(a: argparse.Namespace) -> int:
    """Mean score under increasing noise / dropped samples, averaged over `--seeds` seeds."""
    agent = _make_agent(a.agent, a.scenarios)
    print(f"{'noise':>6} {'drop':>5} {'mean':>6}   per scenario (mean over seeds)")
    for noise, drop in LEVELS:
        per: dict[str, list[float]] = {}
        for seed in range(a.seeds if (noise or drop) else 1):
            def tf(s, n=noise, d=drop, sd=seed):
                return perturb(s, n, d, sd)
            for r in run_eval(agent, a.scenarios, a.snapshots, a.only, transform=tf):
                per.setdefault(r.id, []).append(r.result.total)
        means = {k: sum(v) / len(v) for k, v in per.items()}
        detail = " ".join(f"{k}={v:.2f}" for k, v in means.items())
        print(f"{noise:6.2f} {drop:5.2f} {sum(means.values()) / len(means):6.3f}   {detail}")
    return 0


def cmd_record(a: argparse.Namespace) -> int:
    facts = dict(kv.split("=", 1) for kv in a.fact or [])
    for k, v in facts.items():                     # --fact consumer_idempotent=false -> bool
        facts[k] = {"true": True, "false": False}.get(v.lower(), v)
    snap = record_snapshot(a.inputs, a.scenario, facts, since=a.since, until=a.until)
    snap.save(a.out)
    print(f"wrote {a.out} ({len(snap.samples)} samples)")
    return 0


def cmd_report(a: argparse.Namespace) -> int:
    from .evals.report import build
    text = build(a.results, a.scenarios)
    Path(a.out).write_text(text, encoding="utf-8")
    print(text)
    return 0


def cmd_autonomy_demo(a: argparse.Namespace) -> int:
    from .executor.demo import run
    for label, outcome in run(a.scenarios, a.snapshots, a.out):
        print(f"{label:<42} {outcome}")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="triage-lab")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("gen-snapshots", help="generate synthetic replay snapshots")
    g.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    g.add_argument("--out", default="snapshots")
    g.set_defaults(fn=cmd_gen_snapshots)

    e = sub.add_parser("eval", help="score an agent against the scenarios")
    e.add_argument("--agent", choices=["naive", "rules", "rules-v2", "llm"], default="rules")
    e.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    e.add_argument("--snapshots", default="snapshots")
    e.add_argument("--results", default="results")
    e.add_argument("--only", nargs="*")
    e.add_argument("--fail-under", type=float)
    e.add_argument("--label", default="", help="suffix for the results file, e.g. live")
    e.set_defaults(fn=cmd_eval)

    rb = sub.add_parser("robustness", help="score an agent under noise and dropped samples")
    rb.add_argument("--agent", choices=["naive", "rules", "rules-v2", "llm"], default="rules")
    rb.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    rb.add_argument("--snapshots", default="snapshots")
    rb.add_argument("--only", nargs="*")
    rb.add_argument("--seeds", type=int, default=5)
    rb.set_defaults(fn=cmd_robustness)

    r = sub.add_parser("record", help="turn live telemetry JSONL into a replay snapshot")
    r.add_argument("inputs", nargs="+")
    r.add_argument("--scenario", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--fact", action="append", help="key=value static fact, repeatable")
    r.add_argument("--since", type=float, help="unix ts: start of the window, becomes t_s=0")
    r.add_argument("--until", type=float, help="unix ts: end of the window (exclusive)")
    r.set_defaults(fn=cmd_record)

    rp = sub.add_parser("report", help="metrics over saved eval results -> REPORT.md")
    rp.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    rp.add_argument("--results", default="results")
    rp.add_argument("--out", default="results/REPORT.md")
    rp.set_defaults(fn=cmd_report)

    d = sub.add_parser("autonomy-demo", help="graduated autonomy for DLQ replay (dry run)")
    d.add_argument("--scenarios", default=DEFAULT_SCENARIOS)
    d.add_argument("--snapshots", default="snapshots")
    d.add_argument("--out", default="results/autonomy")
    d.set_defaults(fn=cmd_autonomy_demo)

    a = p.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
