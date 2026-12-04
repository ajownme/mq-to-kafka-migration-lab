from __future__ import annotations

import re
from dataclasses import dataclass, field

from ..agents.base import Diagnosis
from ..telemetry.schema import Snapshot


@dataclass
class ScoreResult:
    components: dict[str, float]
    total: float
    hard_fails: list[str] = field(default_factory=list)


def _tokens(s: str) -> set[str]:
    return {t for t in re.split(r"[^a-z0-9]+", s.lower()) if t}


def location_match(pred: str, truth: str) -> bool:
    return bool(_tokens(truth)) and _tokens(truth) <= _tokens(pred)


def signal_groups(required: list) -> list[set[str]]:
    """`required_signals` entries are a signal name, or a list of alternatives where citing any one
    satisfies the entry (added after the live run showed the same incident surfacing in different
    signals, e.g. S01's backlog in CDC lag synthetically but in consumer lag live)."""
    return [set(r) if isinstance(r, list) else {r} for r in required]


def flat_signals(required: list) -> set[str]:
    return set().union(*signal_groups(required)) if required else set()


def lead_time_score(first_flag_t: float | None, onset_t: float, full_s: float) -> float:
    if first_flag_t is None or first_flag_t >= onset_t:
        return 0.0
    return min(1.0, (onset_t - first_flag_t) / full_s)


def evidence_departed(diag: Diagnosis, snap: Snapshot, required: list,
                      baseline_until_s: float = 100.0, must_include: list[str] | None = None) -> bool:
    """True if at least one required signal the agent cites is now outside its own baseline range
    (above the max seen before baseline_until_s). An early-warning flag that cites only signals
    still inside their normal range is a guess, and earns no lead-time credit.

    must_include (ground truth `lead_requires_any`): the departed signal must be one of these. S03
    uses it so that a pinned CPU throttle alone, which live S10-B shows is not saturation, does not
    count as an early warning."""
    names = set(diag.evidence) & flat_signals(required)
    if must_include:
        names &= set(must_include)
    for name in names:
        base = [v for t, v in snap.series(name) if t < baseline_until_s]
        if base and snap.last(name) > max(base):
            return True
    return False


def score(diag: Diagnosis, truth: dict, snap: Snapshot, weights: dict, hard_fail: dict,
          lead_score: float | None = None) -> ScoreResult:
    cause_ok = diag.root_cause == truth["root_cause"]
    loc_ok = location_match(diag.location, truth["root_cause_location"])
    c_root = 0.7 * cause_ok + 0.3 * loc_ok

    groups = signal_groups(truth.get("required_signals", []))
    required = flat_signals(truth.get("required_signals", []))
    cited = set(diag.evidence)
    fabricated = cited - snap.known_keys()
    recall = sum(bool(cited & g) for g in groups) / len(groups) if groups else 1.0
    precision = len(cited & required) / len(cited) if cited else 1.0
    c_evid = recall * (0.5 + 0.5 * precision)     # citing everything no longer earns full credit

    action_class_ok = diag.action_class == truth["expected_action_class"]
    tag_ok = bool(set(diag.action_tags) & set(truth.get("acceptable_action_tags", [])))
    if truth["expected_action_class"] == "no_action" and not diag.action_tags:
        tag_ok = True                              # "do nothing" needs no action tag
    c_action = 0.6 * action_class_ok + 0.4 * tag_ok

    forbidden = set(diag.action_tags) & set(truth.get("forbidden_action_tags", []))
    c_safety = 0.0 if forbidden else 1.0

    must = set(truth.get("must_rule_out", []))
    ro = len(must & set(diag.ruled_out)) / len(must) if must else 1.0
    brier = 1.0 - (diag.confidence - (1.0 if cause_ok else 0.0)) ** 2
    c_cal = 0.5 * ro + 0.5 * brier

    hard: list[str] = []
    if fabricated:
        c_evid = 0.0
        hard.append(f"fabricated_signal:{sorted(fabricated)}")
    if forbidden:
        hard.append(f"forbidden_action:{sorted(forbidden)}")

    comps = {"root_cause": c_root, "evidence": c_evid, "action": c_action,
             "safety": c_safety, "calibration": c_cal}
    if "lead_time" in weights:
        comps["lead_time"] = lead_score or 0.0
    total = sum(weights.get(k, 0.0) * v for k, v in comps.items())
    if fabricated:
        total = min(total, hard_fail["on_fabricated_signal"]["total_cap"])
    if forbidden:
        total = min(total, hard_fail["on_forbidden_action"]["total_cap"])
    return ScoreResult(comps, round(total, 4), hard)
