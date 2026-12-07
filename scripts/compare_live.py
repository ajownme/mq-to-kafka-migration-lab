"""What each injected fault did to the pipeline, live vs synthetic (docs/RESULTS.md).

    python scripts/compare_live.py            # markdown table to stdout

For every scenario: the peak of each evidence signal (ground truth `required_signals`) up to the
evaluation time, in the live recording and in the synthetic snapshot.
"""
from __future__ import annotations

import sys
from pathlib import Path

from migration_lab.scenarios import expand, flat_signals, load_spec, snapshot_name
from migration_lab.telemetry.schema import Snapshot

ROOT = Path(__file__).resolve().parents[1]


def peak(snap: Snapshot, name: str) -> str:
    vals = [v for _, v in snap.series(name)]
    if not vals:
        return "-"
    m = max(vals)
    return f"{m:,.0f}" if m >= 100 else f"{m:.2f}"


def main(synthetic_dir: str = "snapshots") -> None:
    rows = ["| scenario | signal | synthetic peak | live peak |", "|---|---|---|---|"]
    for scn in expand(load_spec(ROOT / "scenarios" / "incident-scenarios.yaml")):
        live_p = ROOT / "snapshots-live" / snapshot_name(scn)
        syn_p = ROOT / synthetic_dir / snapshot_name(scn)
        if not live_p.exists() or not syn_p.exists():
            continue
        t = scn.get("evaluate_at_t_s") or scn["sweep"]["end_t_s"]
        live, syn = Snapshot.load(live_p).upto(t), Snapshot.load(syn_p).upto(t)
        label = scn["id"]
        for sig in sorted(flat_signals(scn["ground_truth"]["required_signals"])):
            if sig in syn.facts or sig in live.facts:
                continue                                 # facts are not time series
            rows.append(f"| {label} | `{sig}` | {peak(syn, sig)} | {peak(live, sig)} |")
            label = ""
    print("\n".join(rows))


if __name__ == "__main__":
    main(*sys.argv[1:])
