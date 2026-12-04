"""Rules agent v2: v1 with exactly two signatures rewritten after the live run (2026-12-03,
docs/RESULTS.md section 5). Everything else is inherited unchanged, so the held-out misses v1 has
(S06-B's unknown error label, S08's stall, S10-A's maintenance window) are left alone on purpose:
v2 is meant to show what learning from live data buys, not to be fitted to the held-out set.

1. producer_burst: live, Debezium kept up and the burst backed up in *consumer* lag. A burst now
   shows as a write spike plus either lag, with consumer processing time normal (unlike S02).
2. capacity_saturation: live, a pinned CPU throttle (0.99) went with an empty queue (S10-B). High
   throttle now needs a second sign: load still rising, or the queue growing. Latency alone no
   longer counts (it spiked during the benign S10-A batch on the slow disk).
"""
from __future__ import annotations

from ..telemetry.schema import Snapshot
from .rules import Match, RulesAgent


def _producer_burst_v2(s: Snapshot) -> Match:
    w_base = max(s.baseline("legacy_write_rate_per_s"), 1.0)
    l_base = max(s.baseline("consumer_group_lag"), 1.0)
    p_base = max(s.baseline("consumer_process_ms_p95"), 1.0)
    cdc_behind = s.last("cdc_source_lag_s") > 30
    consumer_behind = s.last("consumer_group_lag") > 10 * l_base
    if (s.recent_max("legacy_write_rate_per_s", 180) > 3 * w_base
            and (cdc_behind or consumer_behind)
            and s.last("consumer_process_ms_p95") < 4 * p_base):
        ev = ["legacy_write_rate_per_s", "consumer_group_lag"] + (["cdc_source_lag_s"] if cdc_behind else [])
        where = "CDC is behind" if cdc_behind else "CDC keeps up but the backlog sits in the consumer lag"
        return Match(True, ev, s.facts.get("top_writer", "legacy.db"), "recommend_fix",
                     ["throttle_producer", "chunk_batch", "notify_downstream_staleness"],
                     f"A write burst upstream is flooding the pipeline ({where}); "
                     "consumer processing time is normal, so the consumer is not the cause.")
    return Match(False)


def _capacity_v2(s: Snapshot) -> Match:
    thr = s.last("bridge_cpu_throttle_ratio")
    throttled = thr > 0.8 or (thr > 0.35 and s.slope("bridge_cpu_throttle_ratio", 120) > 0)
    load_rising = s.slope("legacy_write_rate_per_s", 300) > 0.1          # > +30 events/s per 5 min
    q_base = max(s.baseline("queue_depth"), 1.0)
    queue_growing = s.last("queue_depth") > max(10 * q_base, 100)
    if throttled and (load_rising or queue_growing):
        ev = ["bridge_cpu_throttle_ratio", "bridge_send_latency_ms_p95"]
        ev += (["legacy_write_rate_per_s"] if load_rising else []) + (["queue_depth"] if queue_growing else [])
        return Match(True, ev, "bridge.mq_kafka", "recommend_fix",
                     ["raise_bridge_limits", "apply_backpressure"],
                     "The bridge is CPU-throttled and " + ("the queue is backing up." if queue_growing
                     else "load is still rising toward its fixed ceiling."))
    return Match(False)


class RulesV2Agent(RulesAgent):
    name = "rules-v2"

    def checks(self, snap: Snapshot) -> dict[str, Match]:
        c = super().checks(snap)
        c["capacity_saturation"] = _capacity_v2(snap)
        c["producer_burst"] = _producer_burst_v2(snap)
        return c
