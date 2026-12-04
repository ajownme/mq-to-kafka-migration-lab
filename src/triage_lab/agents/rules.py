"""Baseline 1: a hand-written differential-diagnosis agent over generic signal signatures.

Each root cause has a SIGNATURE over signals (not over scenario ids). Causes whose signature is
absent are reported as ruled out. It is a baseline for the LLM agent, not the showcase itself.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from ..telemetry.schema import Snapshot
from .base import Diagnosis

TRANSIENT = {"connection_refused", "timeout", "unavailable"}
SCHEMA = {"schema_validation"}


@dataclass
class Match:
    matched: bool
    evidence: list[str] = field(default_factory=list)
    location: str = "unknown"
    action_class: str = "watch"
    tags: list[str] = field(default_factory=list)
    summary: str = ""


def _stale_lock(s: Snapshot) -> Match:
    age, idle = s.last("db_blocking_session_age_s"), s.last("db_blocking_session_idle_s")
    wait = s.recent_max("db_lock_wait_ms_p95", 120)
    if age > 300 and idle > 0.8 * age and wait > 1000:
        return Match(True, ["db_blocking_session_age_s", "db_blocking_session_idle_s",
                            "db_lock_wait_ms_p95"], "legacy.db", "escalate_human",
                     ["identify_blocking_session", "verify_owner_dead", "implement_lock_lease"],
                     "A blocking session has been idle for most of its life while lock waits climb.")
    return Match(False)


def _dlq(s: Snapshot) -> tuple[Match, Match]:
    """Returns (transient_outage_match, schema_mismatch_match)."""
    depth = s.last("dlq_depth")
    cls = s.facts.get("dlq_error_class")
    if depth <= 0 or cls is None:
        return Match(False), Match(False)
    ev = ["dlq_depth", "consumer_error_rate_per_s", "dlq_error_class"]
    healthy = s.last("consumer_error_rate_per_s") < 0.5
    if cls in SCHEMA:
        return Match(False), Match(True, ev, "modern.service", "recommend_hold_replay",
                                   ["hold_replay"], "Dead letters fail schema validation; replay as-is would fail again.")
    if cls in TRANSIENT:
        if not healthy:
            return Match(True, ev, "modern.service", "watch", ["keep_watching"],
                         "Outage is still in progress; do not replay yet."), Match(False)
        if s.facts.get("consumer_idempotent") is True:
            return Match(True, ev, "modern.service", "recommend_replay", ["replay_dlq", "verify_drain"],
                         "Transient failure, consumer recovered and idempotent: replay is safe."), Match(False)
        return Match(True, ev + ["consumer_idempotent"], "modern.service", "recommend_hold_replay",
                     ["hold_replay", "check_partial_apply", "add_idempotency_key"],
                     "Transient failure but consumer is not (known) idempotent: replay may double-apply."), Match(False)
    return Match(False), Match(False)


def _capacity(s: Snapshot) -> Match:
    thr = s.last("bridge_cpu_throttle_ratio")
    rising = s.slope("bridge_cpu_throttle_ratio", 120) > 0
    lat_base = max(s.baseline("bridge_send_latency_ms_p95"), 1.0)
    lat = s.last("bridge_send_latency_ms_p95")
    if (thr > 0.35 and rising) or thr > 0.8 or lat > 3 * lat_base:
        return Match(True, ["bridge_cpu_throttle_ratio", "bridge_send_latency_ms_p95"],
                     "bridge.mq_kafka", "recommend_fix",
                     ["raise_bridge_limits", "apply_backpressure"],
                     "Bridge CPU throttling is rising toward its fixed capacity ceiling.")
    return Match(False)


def _consumer_slow(s: Snapshot) -> Match:
    p_base = max(s.baseline("consumer_process_ms_p95"), 1.0)
    l_base = max(s.baseline("consumer_group_lag"), 1.0)
    if (s.last("consumer_process_ms_p95") > 4 * p_base and s.last("consumer_group_lag") > 10 * l_base
            and s.last("cdc_source_lag_s") < 10):
        return Match(True, ["consumer_group_lag", "consumer_process_ms_p95", "cdc_source_lag_s",
                            "legacy_write_rate_per_s"], "modern.service", "recommend_fix",
                     ["investigate_slow_consumer"],
                     "Consumer processing time is up and its lag grows while the source is healthy.")
    return Match(False)


def _producer_burst(s: Snapshot) -> Match:
    w_base = max(s.baseline("legacy_write_rate_per_s"), 1.0)
    l_base = max(s.baseline("consumer_group_lag"), 1.0)
    if (s.recent_max("legacy_write_rate_per_s", 180) > 3 * w_base
            and s.last("cdc_source_lag_s") > 30 and s.last("consumer_group_lag") < 10 * l_base):
        return Match(True, ["cdc_source_lag_s", "consumer_group_lag", "legacy_write_rate_per_s"],
                     s.facts.get("top_writer", "legacy.db"), "recommend_fix",
                     ["throttle_producer", "chunk_batch", "notify_downstream_staleness"],
                     "A write burst upstream is outrunning CDC; the downstream consumer is keeping up.")
    return Match(False)


class RulesAgent:
    name = "rules"

    def checks(self, snap: Snapshot) -> dict[str, Match]:
        transient, schema = _dlq(snap)
        return {
            "stale_lock": _stale_lock(snap),
            "transient_downstream_outage": transient,
            "schema_mismatch": schema,
            "capacity_saturation": _capacity(snap),
            "consumer_slow": _consumer_slow(snap),
            "producer_burst": _producer_burst(snap),
        }

    def diagnose(self, snap: Snapshot) -> Diagnosis:
        checks = self.checks(snap)
        matched = [c for c, m in checks.items() if m.matched]
        if not matched:
            return Diagnosis("benign", "none", [], list(checks), "no_action", [], 0.5,
                             "No known failure signature present.")
        cause = matched[0]
        m = checks[cause]
        conf = 0.9 if len(matched) == 1 else 0.6
        return Diagnosis(cause, m.location, m.evidence,
                         [c for c in checks if c != cause and not checks[c].matched],
                         m.action_class, m.tags, conf, m.summary)
