"""Turn live telemetry JSONL (written by the services) into a replayable Snapshot."""
from __future__ import annotations

import json
from pathlib import Path

from .schema import Snapshot


def record_snapshot(jsonl_paths: list[str | Path], scenario_id: str, facts: dict | None = None,
                    step_s: int = 10) -> Snapshot:
    events = []
    for p in jsonl_paths:
        for line in Path(p).read_text().splitlines():
            if line.strip():
                events.append(json.loads(line))
    if not events:
        return Snapshot(scenario_id, [], facts or {}, {"recorded": True})
    t0 = min(e["ts"] for e in events)
    buckets: dict[int, dict] = {}
    recorded_facts: dict = {}
    for e in sorted(events, key=lambda e: e["ts"]):
        b = int((e["ts"] - t0) // step_s) * step_s
        buckets.setdefault(b, {"t_s": b}).update(e["signals"])   # last value in bucket wins
        recorded_facts.update(e.get("facts", {}))                 # last emitted value wins
    samples = [buckets[k] for k in sorted(buckets)]
    return Snapshot(scenario_id, samples, {**recorded_facts, **(facts or {})},
                    {"recorded": True, "t0": t0})
