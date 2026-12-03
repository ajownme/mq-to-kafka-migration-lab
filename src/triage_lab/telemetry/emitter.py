"""Tiny JSONL telemetry emitter used by every service. One line per emit."""
from __future__ import annotations

import json
import time
from pathlib import Path


class Telemetry:
    def __init__(self, path: str | None, component: str):
        self.path = Path(path) if path else None
        self.component = component
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def emit(self, facts: dict | None = None, **signals: float | None) -> None:
        if not self.path:
            return
        line = {"ts": time.time(), "component": self.component,
                "signals": {k: v for k, v in signals.items() if v is not None}}
        if facts := {k: v for k, v in (facts or {}).items() if v is not None}:
            line["facts"] = facts
        with self.path.open("a") as f:
            f.write(json.dumps(line) + "\n")
