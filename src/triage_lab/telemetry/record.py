"""Turn live telemetry JSONL (written by the services) into a replayable Snapshot."""
from __future__ import annotations

import json
from pathlib import Path

from .schema import Snapshot


def record_snapshot(jsonl_paths: list[str | Path], scenario_id: str, facts: dict | None = None,
                    step_s: int = 10, since: float | None = None,
                    until: float | None = None) -> Snapshot:
    """Bucket events into step_s samples with t_s relative to the first kept event (or to `since`).
    `facts` are CLI overrides and win over emitted facts at every point in time."""
    events = []
    for p in jsonl_paths:
        for line in Path(p).read_text().splitlines():
            if line.strip():
                e = json.loads(line)
                if (since is None or e["ts"] >= since) and (until is None or e["ts"] < until):
                    events.append(e)
    overrides = dict(facts or {})
    if not events:
        return Snapshot(scenario_id, [], overrides, {"recorded": True})
    t0 = since if since is not None else min(e["ts"] for e in events)
    buckets: dict[int, dict] = {}
    history: list[dict] = []
    final_facts: dict = {}
    for e in sorted(events, key=lambda e: e["ts"]):
        b = int((e["ts"] - t0) // step_s) * step_s
        buckets.setdefault(b, {"t_s": b}).update(e["signals"])   # last value in bucket wins
        if e.get("facts"):
            history.append({"t_s": b, "facts": e["facts"]})
            final_facts.update(e["facts"])                        # last emitted value wins
    samples = [buckets[k] for k in sorted(buckets)]
    meta = {"recorded": True, "t0": t0, "fact_history": history, "fact_overrides": overrides}
    return Snapshot(scenario_id, samples, {**final_facts, **overrides}, meta)
