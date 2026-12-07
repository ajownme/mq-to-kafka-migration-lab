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


CONTROL_DEFAULT = {"extra_latency_ms": 0, "fail": False, "fail_class": "connection_refused",
                   "events_per_s": None}
_control = {"t": float("-inf"), "value": dict(CONTROL_DEFAULT)}


def read_control(max_age_s: float = 1.0) -> dict:
    """Runtime fault switches written by the injector (a tiny JSON file, no restarts needed).
    Cached for max_age_s: on Docker Desktop a bind-mounted read measured ~2.5 ms under load, and
    reading it per message capped the modern consumer near 330 msg/s."""
    now = time.monotonic()
    if now - _control["t"] >= max_age_s:
        path = Path(os.environ.get("CONTROL_PATH", "/telemetry/control.json"))
        try:
            _control["value"] = {**CONTROL_DEFAULT, **json.loads(path.read_text())}
        except FileNotFoundError:
            _control["value"] = dict(CONTROL_DEFAULT)
        except (OSError, json.JSONDecodeError):
            pass                       # caught the injector mid-write: keep the last good value
        _control["t"] = now
    return _control["value"]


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


def mq_queue_size(queue: str) -> float | None:
    """ActiveMQ queue depth over Jolokia; None if the broker is unreachable (never raises)."""
    import base64
    import urllib.request
    url = (f"http://{env('MQ_HOST')}:8161/api/jolokia/read/org.apache.activemq:type=Broker,"
           f"brokerName=localhost,destinationType=Queue,destinationName={queue}/QueueSize")
    req = urllib.request.Request(url)
    req.add_header("Authorization", "Basic " + base64.b64encode(
        f"{env('MQ_USER')}:{env('MQ_PASS')}".encode()).decode())
    req.add_header("Origin", "http://localhost")
    try:
        with urllib.request.urlopen(req, timeout=2) as r:
            value = json.load(r).get("value")
    except Exception:  # noqa: BLE001  metrics probe must never crash a service
        return None
    return float(value) if isinstance(value, (int, float)) else 0.0   # not created yet: empty
