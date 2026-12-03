"""Snapshot: the ONLY thing a triage agent gets to see.

Read-only by construction: agents receive a Snapshot (recorded or synthetic telemetry), never a
connection to a database, queue, or container. See docs/AUTONOMY.md.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from statistics import median


@dataclass
class Snapshot:
    scenario_id: str
    samples: list[dict] = field(default_factory=list)   # [{"t_s": 10, "<signal>": value, ...}]
    facts: dict = field(default_factory=dict)           # static key/values (dlq_error_class, ...)
    meta: dict = field(default_factory=dict)

    # ---- slicing -------------------------------------------------------------------------
    def upto(self, t_s: float) -> Snapshot:
        """What the agent would have seen if asked at time t_s. Recorded snapshots carry
        meta.fact_history, so facts are as they were at t_s, not at the end of the recording."""
        kept = [s for s in self.samples if s["t_s"] <= t_s]
        facts = dict(self.facts)
        if "fact_history" in self.meta:
            facts = {}
            for h in self.meta["fact_history"]:
                if h["t_s"] <= t_s:
                    facts.update(h["facts"])
            facts.update(self.meta.get("fact_overrides", {}))
        return Snapshot(self.scenario_id, kept, facts, dict(self.meta))

    @property
    def now_s(self) -> float:
        return self.samples[-1]["t_s"] if self.samples else 0.0

    # ---- introspection -------------------------------------------------------------------
    def signal_names(self) -> set[str]:
        names: set[str] = set()
        for s in self.samples:
            names |= set(s) - {"t_s"}
        return names

    def known_keys(self) -> set[str]:
        return self.signal_names() | set(self.facts)

    def series(self, name: str) -> list[tuple[float, float]]:
        return [(s["t_s"], s[name]) for s in self.samples if s.get(name) is not None]

    def last(self, name: str, default: float = 0.0) -> float:
        ser = self.series(name)
        return ser[-1][1] if ser else default

    def baseline(self, name: str, until_s: float = 100.0) -> float:
        vals = [v for t, v in self.series(name) if t < until_s]
        return float(median(vals)) if vals else 0.0

    def recent(self, name: str, lookback_s: float) -> list[float]:
        cutoff = self.now_s - lookback_s
        return [v for t, v in self.series(name) if t >= cutoff]

    def recent_max(self, name: str, lookback_s: float) -> float:
        vals = self.recent(name, lookback_s)
        return max(vals) if vals else 0.0

    def slope(self, name: str, lookback_s: float) -> float:
        """Least-squares slope (units per second) over the lookback window."""
        pts = [(t, v) for t, v in self.series(name) if t >= self.now_s - lookback_s]
        if len(pts) < 3:
            return 0.0
        n = len(pts)
        mt = sum(t for t, _ in pts) / n
        mv = sum(v for _, v in pts) / n
        den = sum((t - mt) ** 2 for t, _ in pts)
        return sum((t - mt) * (v - mv) for t, v in pts) / den if den else 0.0

    # ---- io ------------------------------------------------------------------------------
    def to_dict(self) -> dict:
        return {"scenario_id": self.scenario_id, "facts": self.facts, "meta": self.meta,
                "samples": self.samples}

    @classmethod
    def from_dict(cls, d: dict) -> Snapshot:
        return cls(d["scenario_id"], d.get("samples", []), d.get("facts", {}), d.get("meta", {}))

    def save(self, path: str | Path) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(self.to_dict()))

    @classmethod
    def load(cls, path: str | Path) -> Snapshot:
        return cls.from_dict(json.loads(Path(path).read_text()))
