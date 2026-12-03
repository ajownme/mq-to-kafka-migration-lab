import json

from triage_lab.telemetry.record import record_snapshot


def test_record_buckets_and_merges(tmp_path):
    a, b = tmp_path / "a.jsonl", tmp_path / "b.jsonl"
    a.write_text("\n".join(json.dumps(x) for x in [
        {"ts": 100.0, "component": "bridge", "signals": {"queue_depth": 10}},
        {"ts": 112.0, "component": "bridge", "signals": {"queue_depth": 50}}]))
    b.write_text(json.dumps({"ts": 101.0, "component": "modern", "signals": {"dlq_depth": 3}}))
    snap = record_snapshot([a, b], "LIVE-1", {"consumer_idempotent": "true"})
    assert [s["t_s"] for s in snap.samples] == [0, 10]
    assert snap.samples[0] == {"t_s": 0, "queue_depth": 10, "dlq_depth": 3}
    assert snap.facts["consumer_idempotent"] == "true"
