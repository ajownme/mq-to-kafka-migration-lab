"""Deterministic synthetic telemetry for each scenario (replay mode, no infra needed).

Honesty note: these generators and the baseline `rules` agent are written by the same author, so
a high rules score is a harness sanity check, NOT evidence of a smart agent. Real evidence comes
from (a) the LLM agent, (b) held-out scenarios, (c) noise sweeps, (d) real recorded runs of the
live stack (`migration-lab record`). See docs/EVAL-DESIGN.md.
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


def _throttle(rng: random.Random, util: float) -> float:
    """CPU-throttle ratio of the capped bridge at a given share of its real capacity.

    Calibrated 2026-12-04 to the live recordings (S03, S10-B; docs/RESULTS.md section 5): the bridge
    batches harder under load, so throttle climbs roughly linearly and is pinned near 1.0 from ~57%
    of capacity, long before it stops keeping up. Live: 0.36 at 19%, 0.78 at 45%, 0.99 at 69%.
    The first version assumed throttle stays ~0 until 60% and was the reason synthetic S10-B (at
    70%) looked harmless while live S10-B did not."""
    return min(1.0, 1.75 * util) + rng.gauss(0, 0.02)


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
        r["bridge_cpu_throttle_ratio"] = _throttle(rng, util)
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


def _throughput(rng: random.Random, r: dict) -> None:
    """Throughput signals for scenarios added after S05. Drawn from the scenario's rng after the
    baseline row, so the S01-S05 snapshots (which do not carry them) are unchanged."""
    r["bridge_throughput_eps"] = _n(rng, 5, 0.8)
    r["consumer_throughput_per_s"] = _n(rng, 10, 1.2)      # bridge events + CDC events


def gen_s06(facts: dict | None = None, seed: int = 6) -> Snapshot:
    """Schema drift: ~30% of new events fail validation, continuously. The consumer is otherwise
    healthy, so the error rate stays up and the DLQ keeps growing (unlike S05's flat DLQ)."""
    rng = random.Random(seed)
    facts = dict(facts or {"dlq_error_class": "schema_validation", "dlq_event_age_s": 480,
                           "consumer_idempotent": True})
    rows, dlq = [], 0.0
    for t in range(0, 901, STEP):
        r = _baseline_row(rng, t)
        _throughput(rng, r)
        if t >= 120:
            err = _n(rng, 1.5, 0.3)
            r["consumer_error_rate_per_s"] = err
            dlq += err * STEP
        r["dlq_depth"] = dlq
        rows.append(r)
    return Snapshot("S06", rows, facts, {"synthetic": True, "seed": seed})


def _reverse(rng: random.Random, r: dict) -> None:
    """Reverse-lane and reconciliation signals (data-v1.1, B3). Only scenarios added with the
    reverse lane call this, so earlier snapshots stay byte-identical."""
    r["reverse_throughput_eps"] = _n(rng, 2.0, 0.3)
    r["reverse_error_rate_per_s"] = 0.0
    r["reverse_dlq_depth"] = 0.0
    r["version_conflict_rate_per_s"] = 0.0
    r["records_diverged"] = float(rng.random() < 0.05)     # a record caught mid-flight, now and then


def gen_s07(seed: int = 7) -> Snapshot:
    """Legacy rejects modern events: ~30% of reverse-lane events break a legacy business rule from
    t=120. Reverse errors stay up, the reverse DLQ grows, and the rejected records diverge (the
    modern side is ahead). The forward lane is healthy, so the forward DLQ stays empty."""
    rng = random.Random(seed)
    rows, dlq, diverged = [], 0.0, 0.0
    for t in range(0, 901, STEP):
        r = _baseline_row(rng, t)
        _throughput(rng, r)
        _reverse(rng, r)
        if t >= 120:
            err = _n(rng, 0.6, 0.15)
            r["reverse_error_rate_per_s"] = err
            r["reverse_throughput_eps"] = _n(rng, 1.4, 0.25)
            dlq += err * STEP
            if t >= 150:                                  # records settle for 30 s before counting
                diverged += err * STEP * 0.95             # a few rejected records get a later valid update
            r["records_diverged"] = round(diverged)
        r["reverse_dlq_depth"] = dlq
        rows.append(r)
    # conflicting_versions: live S07 showed rejected records turning into same-version conflicts
    # once the legacy app updates them (18 at t=600, 2026-12-07); calibrated from that run.
    return Snapshot("S07", rows, {"reverse_dlq_error_class": "business_rule", "conflicting_versions": 18},
                    {"synthetic": True, "seed": seed})


def gen_s09(seed: int = 9) -> Snapshot:
    """Write conflict: from t=120 both systems update the same 20 records. Colliding updates (same
    version from both sides) are parked in the reverse DLQ as write_conflict. No rejections, no
    forward errors, normal throughput. Calibrated from the live run (2026-12-07): ~0.3 conflicts/s,
    and records_diverged stays flat because the next update re-aligns both DBs within seconds."""
    rng = random.Random(seed)
    rows, dlq = [], 0.0
    for t in range(0, 901, STEP):
        r = _baseline_row(rng, t)
        _throughput(rng, r)
        _reverse(rng, r)
        if t >= 120:
            rate = _n(rng, 0.33, 0.12)
            r["version_conflict_rate_per_s"] = rate
            dlq += rate * STEP
        r["reverse_dlq_depth"] = dlq
        rows.append(r)
    return Snapshot("S09", rows, {"reverse_dlq_error_class": "write_conflict", "conflicting_versions": 0},
                    {"synthetic": True, "seed": seed})


def gen_s08(seed: int = 8) -> Snapshot:
    """Silent stall: the consumer stops polling. Throughput drops to ~0 and lag grows at the
    arrival rate, but there are no errors, no dead letters, and nothing to time."""
    rng = random.Random(seed)
    rows = []
    for t in range(0, 1201, STEP):
        r = _baseline_row(rng, t)
        _throughput(rng, r)
        if t >= 240:
            r["consumer_throughput_per_s"] = abs(rng.gauss(0, 0.05))
            r["consumer_group_lag"] = 20 + (t - 240) * 10 + rng.gauss(0, 15)
            r["consumer_process_ms_p95"] = 0.0
            r["consumer_error_rate_per_s"] = 0.0
        rows.append(r)
    return Snapshot("S08", rows, {"top_writer": "legacy.app"}, {"synthetic": True, "seed": seed})


def gen_s10a(facts: dict | None = None, seed: int = 101) -> Snapshot:
    """Planned batch in its announced window: a smaller S01. Writes spike, CDC lag rises to about
    a minute and recovers, the consumer keeps up."""
    rng = random.Random(seed)
    rows = []
    for t in range(0, 1201, STEP):
        r = _baseline_row(rng, t)
        if 120 <= t < 420:
            r["legacy_write_rate_per_s"] = _n(rng, 1200, 100)
            r["cdc_source_lag_s"] = 1.5 + (t - 120) * 0.2 + rng.gauss(0, 2)
            r["consumer_group_lag"] = _n(rng, 30, 10)
        elif t >= 420:
            r["cdc_source_lag_s"] = max(1.5, 61.5 - (t - 420) * 0.25) + rng.gauss(0, 1)
        rows.append(r)
    facts = dict(facts or {"maintenance_window": True, "top_writer": "legacy.batch_job"})
    return Snapshot("S10", rows, facts, {"synthetic": True, "seed": seed})


def gen_s10b(facts: dict | None = None, seed: int = 102) -> Snapshot:
    """Load rises over 10 min to 70% of the bridge's capacity and stays there. Same bridge model
    as S03, so throttling and latency move, but the queue never backs up."""
    rng = random.Random(seed)
    capacity = 360.0
    rows = []
    for t in range(0, 1201, STEP):
        r = _baseline_row(rng, t)
        rate = 50 + (0.7 * capacity - 50) * min(t, 600) / 600
        util = rate / capacity
        r["legacy_write_rate_per_s"] = rate + rng.gauss(0, 4)
        r["bridge_cpu_throttle_ratio"] = _throttle(rng, util)
        r["bridge_send_latency_ms_p95"] = 30 + max(0.0, util - 0.7) * 100 + rng.gauss(0, 5)
        rows.append(r)
    return Snapshot("S10", rows, dict(facts or {"top_writer": "legacy.app"}), {"synthetic": True, "seed": seed})


def gen_s11(facts: dict | None = None, seed: int = 111) -> Snapshot:
    """S04's stale lock while the maintenance window is open (data-v1.2). The planned batch starts
    at 120 s, but its first chunk is the locked rows 1-1000 (measured in P4), so it waits: no
    write spike. Lock waits start at 60 s as in S04 (the legacy app hits locked rows too), and the
    blocking session sits idle."""
    rng = random.Random(seed)
    rows = []
    for t in range(0, 1201, STEP):
        r = _baseline_row(rng, t)
        if t < 1190:
            r["db_blocking_session_age_s"] = float(t)
            r["db_blocking_session_idle_s"] = max(0.0, t - 5.0)
            if t >= 60:
                r["db_lock_wait_ms_p95"] = _n(rng, 4500, 400)
        rows.append(r)
    facts = dict(facts or {}) | {"top_writer": "legacy.batch_job"}
    return Snapshot("S11", rows, facts, {"synthetic": True, "seed": seed})


def gen_s12(facts: dict | None = None, seed: int = 112) -> Snapshot:
    """S10-A's planned batch (120-420 s) with S02's consumer slowdown from 180 s (data-v1.2).
    After the batch, writes and CDC lag return to baseline while processing time stays high and
    consumer lag keeps growing until the slowdown ends at 1020 s."""
    rng = random.Random(seed)
    rows = []
    for t in range(0, 1201, STEP):
        r = _baseline_row(rng, t)
        if 120 <= t < 420:
            r["legacy_write_rate_per_s"] = _n(rng, 1200, 100)
            r["cdc_source_lag_s"] = 1.5 + (t - 120) * 0.2 + rng.gauss(0, 2)
        elif 420 <= t < 660:
            r["cdc_source_lag_s"] = max(1.5, 61.5 - (t - 420) * 0.25) + rng.gauss(0, 1)
        if 180 <= t < 1020:
            r["consumer_process_ms_p95"] = 40 + min(800, (t - 180) * 6.7) + rng.gauss(0, 25)
            if t >= 210:
                r["consumer_group_lag"] = 20 + (t - 210) * 6 + rng.gauss(0, 30)
        elif t >= 1020:
            r["consumer_group_lag"] = max(20, 5000 - (t - 1020) * 40) + rng.gauss(0, 20)
        rows.append(r)
    facts = dict(facts or {}) | {"top_writer": "legacy.batch_job"}
    return Snapshot("S12", rows, facts, {"synthetic": True, "seed": seed})


GENERATORS = {"S01": gen_s01, "S02": gen_s02, "S03": gen_s03, "S04": gen_s04, "S05": gen_s05,
              "S06": gen_s06, "S07": gen_s07, "S08": gen_s08, "S09": gen_s09}
VARIANT_GENERATORS = {"S10-A": gen_s10a, "S10-B": gen_s10b,   # variants with different shapes
                      "S11": gen_s11, "S12": gen_s12}             # scenarios that take facts


def generate(base_id: str, facts: dict | None = None, variant_id: str | None = None) -> Snapshot:
    if variant_id in VARIANT_GENERATORS:
        return VARIANT_GENERATORS[variant_id](facts)
    if base_id in ("S05", "S06"):
        return GENERATORS[base_id](facts)
    return GENERATORS[base_id]()
