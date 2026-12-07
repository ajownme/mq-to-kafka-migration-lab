"""Generate the Grafana dashboard (P3): infra/grafana/dashboards/pipeline.json.

    python scripts/gen_dashboard.py

One row per question an on-call engineer asks, in the order they ask it. Panels use only metrics
the exporter serves (lab_<signal>), so every panel maps to a signal in the incident taxonomy.
"""
import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "infra" / "grafana" / "dashboards" / "pipeline.json"

ROWS = [
    ("Is data flowing end to end?", [
        ("End-to-end lag p95 (source commit -> modern DB)", ["e2e_lag_s_p95"], "s",
         "S01 showed CDC lag alone can hide an incident: the backlog sat in the consumer."),
        ("Throughput", ["bridge_throughput_eps", "consumer_throughput_per_s", "legacy_write_rate_per_s"],
         "ops", ""),
        ("Backlogs", ["consumer_group_lag", "queue_depth"], "short", ""),
        ("CDC lag", ["cdc_source_lag_s"], "s", ""),
    ]),
    ("Is anything failing?", [
        ("Dead letters (forward / reverse)", ["dlq_depth", "reverse_dlq_depth"], "short", ""),
        ("Error rates", ["consumer_error_rate_per_s", "reverse_error_rate_per_s"], "ops", ""),
        ("Consumer processing p95", ["consumer_process_ms_p95"], "ms", ""),
    ]),
    ("Is something saturated or stuck?", [
        ("Bridge CPU throttle", ["bridge_cpu_throttle_ratio"], "percentunit", "Fixed 0.15 CPU (S03)."),
        ("Bridge send latency p95", ["bridge_send_latency_ms_p95"], "ms", ""),
        ("Legacy DB lock wait p95", ["db_lock_wait_ms_p95"], "ms", ""),
        ("Oldest blocking session", ["db_blocking_session_age_s", "db_blocking_session_idle_s"], "s",
         "Idle for most of its life while lock waits climb: S04."),
    ]),
    ("Do the two systems agree?", [
        ("Reverse lane throughput", ["reverse_throughput_eps"], "ops", ""),
        ("Write conflicts", ["version_conflict_rate_per_s"], "ops", "S09: no errors anywhere else."),
        ("Records diverged (settled 30 s)", ["records_diverged"], "short", ""),
    ]),
    ("Is the telemetry itself fresh?", [
        ("Telemetry age per component", ["telemetry_age_seconds"], "s",
         "Above ~20 s: a component stopped reporting (crashed, or a stalled writer)."),
    ]),
]


def panel(pid: int, title: str, metrics: list[str], unit: str, desc: str, x: int, y: int) -> dict:
    return {
        "id": pid, "type": "timeseries", "title": title, "description": desc,
        "datasource": {"type": "prometheus", "uid": "prometheus"},
        "gridPos": {"h": 8, "w": 6, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}},
        "targets": [{"refId": chr(65 + i), "expr": f"lab_{m}",
                     "legendFormat": m if len(metrics) > 1 else "{{component}}"}
                    for i, m in enumerate(metrics)],
    }


def build() -> dict:
    panels, pid, y = [], 1, 0
    for title, items in ROWS:
        panels.append({"id": pid, "type": "row", "title": title, "collapsed": False,
                       "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}})
        pid, y = pid + 1, y + 1
        for i, (t, m, unit, desc) in enumerate(items):
            panels.append(panel(pid, t, m, unit, desc, (i % 4) * 6, y + (i // 4) * 8))
            pid += 1
        y += 8 * ((len(items) + 3) // 4)
    return {"uid": "mq-kafka-lab", "title": "MQ -> Kafka migration lab", "schemaVersion": 39,
            "time": {"from": "now-30m", "to": "now"}, "refresh": "10s", "tags": ["lab"],
            "panels": panels}


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(build(), indent=2) + "\n")
    print(f"{OUT} ({sum(p['type'] == 'timeseries' for p in build()['panels'])} panels)")
