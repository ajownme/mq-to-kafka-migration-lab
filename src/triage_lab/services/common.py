"""Shared helpers for the live-stack services (run on the live stack, B1)."""
from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path


def env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name, default)
    if v is None:
        raise RuntimeError(f"missing env var {name}")
    return v


def envelope(origin: str, entity_id: str, version: int, type_: str = "record.updated") -> dict:
    """Every event carries origin + event_id from day one (loop detection, conflict triage)."""
    return {"schema_version": 1, "event_id": str(uuid.uuid4()), "origin": origin,
            "entity_id": entity_id, "version": version, "type": type_, "ts": time.time()}


def ensure_topics(bootstrap: str, *topics: str) -> None:
    """Create topics up front instead of racing broker auto-creation on the first produce.
    Raises if Kafka is not reachable yet; the compose restart policy retries."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in topics])
    for fut in futures.values():
        try:
            fut.result(timeout=30)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


CONTROL_DEFAULT ={"extra_latency_ms": 0, "fail": False, "fail_class": "connection_refused",
                   "events_per_s": None}


def read_control() -> dict:
    """Runtime fault switches written by the injector (a tiny JSON file, no restarts needed)."""
    path = Path(os.environ.get("CONTROL_PATH", "/telemetry/control.json"))
    try:
        return {**CONTROL_DEFAULT, **json.loads(path.read_text())}
    except (OSError, json.JSONDecodeError):
        return dict(CONTROL_DEFAULT)


_cpu_prev = {"thr": 0, "per": 0}


def cpu_throttle_ratio() -> float:
    """Fraction of CPU periods throttled since last call (cgroup v2). 0.0 if unavailable."""
    try:
        stat = dict(line.split() for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines())
        thr, per = int(stat["nr_throttled"]), int(stat["nr_periods"])
    except (OSError, KeyError, ValueError):
        return 0.0
    d_thr, d_per = thr - _cpu_prev["thr"], per - _cpu_prev["per"]
    _cpu_prev.update(thr=thr, per=per)
    return d_thr / d_per if d_per > 0 else 0.0


def p95(values: list[float]) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(0.95 * len(s)))]
