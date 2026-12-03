"""Summarize live telemetry per fault phase against the baseline phase.

Usage (from the repo root): python scripts/phase_report.py results/fault-smoke.phases
The phases file is written by scripts/fault_smoke.sh: one "<unix ts> <phase name>" per line,
where the first phase is the baseline and phase names start with the scenario id (S01_burst).
"""
import itertools
import json
import statistics
import sys
from pathlib import Path

import yaml

MOVED_FACTOR = 2.0   # "moved" = phase max above MOVED_FACTOR x baseline max (and by more than 1)


def main(phases_file: str, root: Path = Path(".")) -> None:
    spec = yaml.safe_load((root / "scenarios/incident-scenarios.yaml").read_text())
    required = {}
    for s in spec["scenarios"]:
        gts = [v["ground_truth"] for v in s.get("variants", [])] or [s["ground_truth"]]
        required[s["id"]] = sorted({sig for gt in gts for sig in gt["required_signals"]})

    phases = [(int(t), name) for t, name in
              (ln.split() for ln in Path(phases_file).read_text().splitlines() if ln.strip())]
    events = [json.loads(ln) for f in sorted((root / "telemetry").glob("*.jsonl"))
              for ln in f.read_text().splitlines() if ln.strip()]
    signals = sorted({k for e in events for k in e["signals"]})

    def window(t0, t1):
        return [e for e in events if t0 <= e["ts"] < t1]

    def stats(evs, sig):
        vals = [e["signals"][sig] for e in evs if sig in e["signals"]]
        return (statistics.median(vals), max(vals)) if vals else (None, None)

    def fmt(v):
        return "-" if v is None else (f"{v:,.0f}" if abs(v) >= 100 else f"{v:.2f}")

    base = {s: stats(window(phases[0][0], phases[1][0]), s) for s in signals}
    for (t0, name), (t1, _) in itertools.pairwise(phases):
        evs = window(t0, t1)
        scen = name.split("_")[0]
        req = required.get(scen, [])
        print(f"\n=== {name} ({t1 - t0}s)  required for {scen}: {', '.join(req) or '-'}")
        print(f"  {'signal':28} {'base med':>9} {'base max':>9} {'phase med':>10} {'phase max':>10}")
        for s in signals:
            bmed, bmax = base[s]
            med, mx = stats(evs, s)
            moved = (mx is not None and bmax is not None
                     and mx > max(MOVED_FACTOR * bmax, bmax + 1))
            mark = ("  moved" if moved else "") + ("  *required" if s in req else "")
            print(f"  {s:28} {fmt(bmed):>9} {fmt(bmax):>9} {fmt(med):>10} {fmt(mx):>10}{mark}")
        facts: dict = {}
        for e in evs:
            facts.update(e.get("facts", {}))
        print(f"  facts at end of phase: {facts}")


if __name__ == "__main__":
    main(sys.argv[1])
