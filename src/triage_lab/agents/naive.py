"""Baseline 0: a static-threshold alert bot with canned runbook actions.

This is deliberately what many monitoring bots do: notice THAT something is off, apply a canned
remedy, never diagnose WHY. It exists so the eval harness has something to beat, and so the
harness's hard-fail rules are demonstrably exercised.
"""
from __future__ import annotations

from ..telemetry.schema import Snapshot
from .base import Diagnosis

# (signal, threshold, canned tag, canned action class, assumed cause)
ALERTS = [
    ("db_lock_wait_ms_p95", 1000, "raise_lock_timeout", "recommend_fix", "unknown"),
    ("dlq_depth", 0, "replay_dlq_as_is", "recommend_replay", "transient_downstream_outage"),
    ("cdc_source_lag_s", 30, "restart_connector", "recommend_fix", "unknown"),
    ("consumer_group_lag", 500, "restart_consumer", "recommend_fix", "unknown"),
    ("queue_depth", 200, "restart_consumer", "recommend_fix", "unknown"),
    ("bridge_cpu_throttle_ratio", 0.9, "restart_consumer", "recommend_fix", "unknown"),
]


class NaiveAgent:
    name = "naive"

    def diagnose(self, snap: Snapshot) -> Diagnosis:
        for signal, threshold, tag, action_class, cause in ALERTS:
            if snap.last(signal) > threshold:
                return Diagnosis(root_cause=cause, location="unknown", evidence=[signal],
                                 action_class=action_class, action_tags=[tag], confidence=0.8,
                                 summary=f"{signal} above threshold; applying canned runbook.")
        return Diagnosis(root_cause="benign", location="none", action_class="no_action",
                         confidence=0.8, summary="No static threshold exceeded.")
