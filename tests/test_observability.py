"""P3: the Prometheus exporter, end-to-end lag source timestamps, and the dashboard's metrics."""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

from migration_lab.scenarios import load_spec
from migration_lab.telemetry.exporter import collect, last_line, render

ROOT = Path(__file__).resolve().parents[1]


def test_render_signals_facts_and_age():
    text = render({"modern": {"ts": 100.0, "component": "modern",
                              "signals": {"dlq_depth": 3, "consumer_idempotent": True},
                              "facts": {"dlq_error_class": 'bad "class"'}}}, now=103.5)
    assert 'lab_dlq_depth{component="modern"} 3.0' in text
    assert "consumer_idempotent" not in text                      # booleans are not gauges
    assert 'lab_fact{component="modern",key="dlq_error_class",value="bad \\"class\\""} 1' in text
    assert 'lab_telemetry_age_seconds{component="modern"} 3.5' in text
    assert text.count("# TYPE lab_dlq_depth gauge") == 1


def test_last_line_skips_a_partial_line(tmp_path):
    p = tmp_path / "bridge.jsonl"
    p.write_text(json.dumps({"ts": 1, "signals": {"a": 1}}) + "\n" + '{"ts": 2, "sig')
    assert last_line(p)["ts"] == 1
    assert collect(tmp_path)["bridge"]["signals"] == {"a": 1}
    assert last_line(tmp_path / "missing.jsonl") is None


def test_source_ts_for_bridge_and_cdc_events():
    pytest.importorskip("confluent_kafka")
    from migration_lab.services.common import envelope
    from migration_lab.services.modern_service import source_ts
    ev = envelope("legacy", "rec-1", 2)
    assert source_ts("legacy.events.v1", json.dumps(ev).encode()) == ev["ts"]
    cdc = {"payload": {"after": {"entity_id": "rec-1", "version": 2}, "source": {"ts_ms": 1500}}}
    assert source_ts("cdc.public.records", json.dumps(cdc).encode()) == 1.5
    assert source_ts("cdc.public.records", b"{}") is None and source_ts("x", b"not json") is None


def test_dashboard_is_generated_and_uses_only_taxonomy_signals():
    spec = importlib.util.spec_from_file_location("gen_dashboard", ROOT / "scripts" / "gen_dashboard.py")
    gen = importlib.util.module_from_spec(spec)
    sys.modules["gen_dashboard"] = gen
    spec.loader.exec_module(gen)
    committed = json.loads((ROOT / "infra/grafana/dashboards/pipeline.json").read_text())
    assert committed == gen.build(), "run python scripts/gen_dashboard.py"
    signals = set(load_spec(ROOT / "scenarios/incident-scenarios.yaml")["taxonomy"]["telemetry_signals"])
    used = {t["expr"].removeprefix("lab_") for p in committed["panels"] for t in p.get("targets", [])}
    assert used - {"telemetry_age_seconds"} <= signals
    assert "e2e_lag_s_p95" in used
