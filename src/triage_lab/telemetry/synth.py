"""Deterministic synthetic telemetry for each scenario (replay mode, no infra needed).

Honesty note: these generators and the baseline `rules` agent are written by the same author, so
a high rules score is a harness sanity check, NOT evidence of a smart agent. Real evidence comes
from (a) the LLM agent, (b) held-out scenarios, (c) noise sweeps, (d) real recorded runs of the
live stack (`triage-lab record`). See docs/EVAL-DESIGN.md.
"""
from __future__ import annotations

import random

from .schema import Snapshot

STEP = 10  # seconds between samples


def _n(rng: random.Random, base: float, sd: float, lo: float = 0.0) -> float:
    return max(lo, rng.gauss(base, sd))


def _baseline_row(rng: random.Random, t: int) -> dict:
    return {
        "t_s": t,
        "legacy_write_rate_per_s": _n(rng, 5.0, 1.0),
        "cdc_source_lag_s": _n(rng, 1.5, 0.5),
        "consumer_group_lag": _n(rng, 20, 8),
        "consumer_process_ms_p95": _n(rng, 40, 6),
        "consumer_error_rate_per_s": _n(rng, 0.05, 0.03),
        "queue_depth": _n(rng, 15, 6),
        "bridge_cpu_throttle_ratio": _n(rng, 0.02, 0.015),
        "bridge_send_latency_ms_p95": _n(rng, 30, 5),
        "db_lock_wait_ms_p95": _n(rng, 5, 2),
        "db_blocking_session_age_s": 0.0,
        "db_blocking_session_idle_s": 0.0,
        "dlq_depth": 0.0,
    }


def gen_s01(seed: int = 1) -> Snapshot:
    """Batch burst: legacy writes spike, CDC lag climbs, the consumer keeps up."""
    rng = random.Random(seed)
    rows = []
    for t in range(0, 1201, STEP):
        r = _baseline_row(rng, t)
        if 120 <= t < 420:
            r["legacy_write_rate_per_s"] = _n(rng, 1600, 120)
            r["cdc_source_lag_s"] = 1.5 + (t - 120) * 0.4 + rng.gauss(0, 2)
            r["consumer_group_lag"] = _n(rng, 30, 10)
        elif t >= 420:
            r["cdc_source_lag_s"] = max(1.5, 121.5 - (t - 420) * 0.25) + rng.gauss(0, 1)
        rows.append(r)
    return Snapshot("S01", rows, {"top_writer": "legacy.batch_job"}, {"synthetic": True, "seed": seed})


def gen_s02(seed: int = 2) -> Snapshot:
    """Slow modern consumer: processing time rises first, then lag. CDC and writes are normal."""
    rng = random.Random(seed)
    rows = []
    for t in range(0, 1201, STEP):
        r = _baseline_row(rng, t)
        if 180 <= t < 1020:
            r["consumer_process_ms_p95"] = 40 + min(800, (t - 180) * 6.7) + rng.gauss(0, 25)
            if t >= 210:
                r["consumer_group_lag"] = 20 + (t - 210) * 6 + rng.gauss(0, 30)
        elif t >= 1020:
            r["consumer_group_lag"] = max(20, 5000 - (t - 1020) * 40) + rng.gauss(0, 20)
        rows.append(r)
    return Snapshot("S02", rows, {"top_writer": "legacy.app"}, {"synthetic": True, "seed": seed})


def gen_s03(seed: int = 3) -> Snapshot:
    """Organic load ramp against a fixed-capacity bridge (360 eps). Saturates at t=960."""
    rng = random.Random(seed)
    capacity = 360.0
    backlog = 0.0
    rows = []
    for t in range(0, 1501, STEP):
        r = _baseline_row(rng, t)
        rate = 50 + 350 * min(t, 1080) / 1080
        util = rate / capacity
        r["legacy_write_rate_per_s"] = rate + rng.gauss(0, 4)
        r["bridge_cpu_throttle_ratio"] = min(1.0, max(0.0, (util - 0.6) / 0.4) * 0.9) + abs(rng.gauss(0, 0.02))
        r["bridge_send_latency_ms_p95"] = 30 + max(0.0, util - 0.7) * 100 + rng.gauss(0, 5)
        if rate > capacity:
            backlog += (rate - capacity) * STEP
            r["bridge_send_latency_ms_p95"] += backlog / 40
        else:
            backlog = max(0.0, backlog - 500)
        r["queue_depth"] = _n(rng, 15, 6) + backlog
        rows.append(r)
    return Snapshot("S03", rows, {"top_writer": "legacy.app"}, {"synthetic": True, "seed": seed})


def gen_s04(seed: int = 4) -> Snapshot:
    """Stale lock: an idle-in-transaction session holds rows; blocked requests pile up."""
    rng = random.Random(seed)
    rows = []
    for t in range(0, 1801, STEP):
        r = _baseline_row(rng, t)
        if t < 1800:
            r["db_blocking_session_age_s"] = float(t)
            r["db_blocking_session_idle_s"] = max(0.0, t - 5.0)
            if t >= 60:
                r["db_lock_wait_ms_p95"] = _n(rng, 4500, 400)
        rows.append(r)
    return Snapshot("S04", rows, {"top_writer": "legacy.app"}, {"synthetic": True, "seed": seed})


def gen_s05(facts: dict | None = None, seed: int = 5) -> Snapshot:
    """Dead letters after a transient outage. `facts` decides idempotent vs non-idempotent."""
    rng = random.Random(seed)
    facts = dict(facts or {"dlq_error_class": "connection_refused", "dlq_event_age_s": 300,
                           "consumer_idempotent": True})
    rows = []
    for t in range(0, 901, STEP):
        r = _baseline_row(rng, t)
        if 120 <= t < 360:
            r["consumer_error_rate_per_s"] = _n(rng, 8, 1)
            r["dlq_depth"] = float((t - 120) * 2)
        elif t >= 360:
            r["dlq_depth"] = 480.0
        rows.append(r)
    return Snapshot("S05", rows, facts, {"synthetic": True, "seed": seed})


GENERATORS = {"S01": gen_s01, "S02": gen_s02, "S03": gen_s03, "S04": gen_s04, "S05": gen_s05}


def generate(base_id: str, facts: dict | None = None) -> Snapshot:
    if base_id == "S05":
        return gen_s05(facts)
    return GENERATORS[base_id]()
