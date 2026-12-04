from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from ..agents.base import Agent, Diagnosis
from ..telemetry.schema import Snapshot
from .scenarios import expand, load_spec, snapshot_name
from .scoring import ScoreResult, evidence_departed, lead_time_score, score


@dataclass
class Row:
    id: str
    title: str
    result: ScoreResult
    diagnosis: Diagnosis
    first_flag_t: float | None = None
    notes: list[str] = field(default_factory=list)


def run_eval(agent: Agent, scenarios_path: str | Path, snapshots_dir: str | Path,
             only: list[str] | None = None,
             transform: Callable[[Snapshot], Snapshot] | None = None) -> list[Row]:
    """Score `agent` on every scenario whose snapshot exists in snapshots_dir (live snapshot
    sets need not cover every scenario). `transform` degrades each snapshot first (robustness)."""
    spec = load_spec(scenarios_path)
    default = spec["default_scoring"]
    rows: list[Row] = []
    for scn in expand(spec):
        if only and scn["id"] not in only and scn["base_id"] not in only:
            continue
        path = Path(snapshots_dir) / snapshot_name(scn)
        if not path.exists():
            continue
        snap = Snapshot.load(path)
        if transform:
            snap = transform(snap)
        truth = scn["ground_truth"]
        weights = scn.get("scoring", {}).get("weights", default["weights"])
        lead = None
        first_flag = None
        if "sweep" in scn:
            sw = scn["sweep"]
            for t in range(sw["start_t_s"], sw["end_t_s"] + 1, sw["step_s"]):
                cut = snap.upto(t)
                d = agent.diagnose(cut)
                if (d.root_cause == truth["root_cause"]
                        and evidence_departed(d, cut, truth.get("required_signals", []),
                                              must_include=truth.get("lead_requires_any"))):
                    first_flag = t
                    break
            lc = scn["scoring"]["lead_time"]
            lead = lead_time_score(first_flag, truth["incident_onset_t_s"], lc["full_credit_at_s"])
            eval_t = scn.get("evaluate_at_t_s", truth["incident_onset_t_s"] + sw["step_s"])
        else:
            eval_t = scn["evaluate_at_t_s"]
        diag = agent.diagnose(snap.upto(eval_t))
        res = score(diag, truth, snap.upto(eval_t), weights, default["hard_fail"], lead)
        rows.append(Row(scn["id"], scn["title"], res, diag, first_flag))
    return rows


def mean_score(rows: list[Row]) -> float:
    return sum(r.result.total for r in rows) / len(rows) if rows else 0.0
