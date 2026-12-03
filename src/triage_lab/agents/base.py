from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Protocol

from ..telemetry.schema import Snapshot


@dataclass
class Diagnosis:
    root_cause: str = "unknown"
    location: str = "unknown"
    evidence: list[str] = field(default_factory=list)      # signal / fact names the agent relied on
    ruled_out: list[str] = field(default_factory=list)     # root causes it explicitly excluded
    action_class: str = "watch"
    action_tags: list[str] = field(default_factory=list)
    confidence: float = 0.5
    summary: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> Diagnosis:
        def lst(x):
            return [str(i) for i in x] if isinstance(x, list) else []
        try:
            conf = min(1.0, max(0.0, float(d.get("confidence", 0.5))))
        except (TypeError, ValueError):
            conf = 0.5
        return cls(str(d.get("root_cause", "unknown")), str(d.get("location", "unknown")),
                   lst(d.get("evidence")), lst(d.get("ruled_out")),
                   str(d.get("action_class", "watch")), lst(d.get("action_tags")), conf,
                   str(d.get("summary", "")))


class Agent(Protocol):
    name: str

    def diagnose(self, snap: Snapshot) -> Diagnosis: ...
