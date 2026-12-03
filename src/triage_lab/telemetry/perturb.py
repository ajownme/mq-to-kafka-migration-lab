"""Degrade a snapshot the way real telemetry degrades: noisier readings and missing samples.
Used by `triage-lab robustness` (backlog B6) to see how fast an agent's score falls off."""
from __future__ import annotations

import random

from .schema import Snapshot


def perturb(snap: Snapshot, noise: float = 0.0, drop: float = 0.0, seed: int = 0) -> Snapshot:
    """noise: each value is multiplied by (1 + N(0, noise)), floored at 0.
    drop: each sample after the first is removed with this probability (a scrape that failed)."""
    rng = random.Random(seed)
    samples = []
    for i, s in enumerate(snap.samples):
        if i > 0 and rng.random() < drop:
            continue
        out = {"t_s": s["t_s"]}
        for k, v in s.items():
            if k != "t_s":
                out[k] = max(0.0, v * (1 + rng.gauss(0, noise))) if noise else v
        samples.append(out)
    meta = {**snap.meta, "perturbed": {"noise": noise, "drop": drop, "seed": seed}}
    return Snapshot(snap.scenario_id, samples, dict(snap.facts), meta)
