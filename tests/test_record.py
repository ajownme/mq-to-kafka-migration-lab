import json

from migration_lab.telemetry.record import record_snapshot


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


def test_record_takes_emitted_facts_and_cli_overrides(tmp_path):
    a = tmp_path / "a.jsonl"
    a.write_text("\n".join(json.dumps(x) for x in [
        {"ts": 100.0, "component": "modern", "signals": {"dlq_depth": 0},
         "facts": {"consumer_idempotent": True, "dlq_error_class": "timeout"}},
        {"ts": 110.0, "component": "modern", "signals": {"dlq_depth": 4},
         "facts": {"dlq_error_class": "connection_refused"}}]))
    snap = record_snapshot([a], "LIVE-2", {"consumer_idempotent": "false"})
    assert snap.facts == {"consumer_idempotent": "false", "dlq_error_class": "connection_refused"}
    assert all("facts" not in s for s in snap.samples)


def test_upto_shows_facts_as_of_that_time(tmp_path):
    a = tmp_path / "a.jsonl"
    a.write_text("\n".join(json.dumps(x) for x in [
        {"ts": 0.0, "component": "monitor", "signals": {"q": 1}, "facts": {"top_writer": "legacy.app"}},
        {"ts": 120.0, "component": "monitor", "signals": {"q": 2},
         "facts": {"top_writer": "legacy.batch_job"}},
        {"ts": 600.0, "component": "monitor", "signals": {"q": 3}, "facts": {"top_writer": "legacy.app"}}]))
    snap = record_snapshot([a], "LIVE-3", {"maintenance_window": True})
    assert snap.upto(60).facts == {"top_writer": "legacy.app", "maintenance_window": True}
    assert snap.upto(300).facts["top_writer"] == "legacy.batch_job"
    assert snap.upto(900).facts["top_writer"] == "legacy.app"


def test_record_window_rebases_time(tmp_path):
    a = tmp_path / "a.jsonl"
    a.write_text("\n".join(json.dumps({"ts": t, "component": "x", "signals": {"q": t}})
                           for t in (100.0, 150.0, 200.0, 260.0)))
    snap = record_snapshot([a], "LIVE-4", since=150.0, until=260.0)
    assert [s["t_s"] for s in snap.samples] == [0, 50]
