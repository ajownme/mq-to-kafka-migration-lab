from migration_lab.telemetry.synth import gen_s01, gen_s03, gen_s11, gen_s12


def test_deterministic():
    assert gen_s01().samples == gen_s01().samples


def test_s03_ramps_and_saturates():
    s = gen_s03()
    assert s.last("queue_depth") > 1000
    # live-calibrated (2026-12-04): throttle is already high while the queue is still at baseline
    assert s.upto(300).last("bridge_cpu_throttle_ratio") > 0.5 and s.upto(300).last("queue_depth") < 50


def test_upto_hides_the_future():
    s = gen_s01().upto(100)
    assert s.now_s == 100 and s.last("cdc_source_lag_s") < 10


def test_s11_window_open_but_the_batch_waits_on_the_lock():
    s = gen_s11({"maintenance_window": True}).upto(600)
    assert s.facts == {"maintenance_window": True, "top_writer": "legacy.batch_job"}
    assert s.last("db_lock_wait_ms_p95") > 3000 and s.last("db_blocking_session_idle_s") > 500
    assert max(r["legacy_write_rate_per_s"] for r in s.samples) < 20      # no write spike


def test_s12_batch_over_but_the_consumer_is_still_slow():
    s = gen_s12({"maintenance_window": True})
    assert max(r["legacy_write_rate_per_s"] for r in s.upto(420).samples) > 900
    at = s.upto(720)
    assert at.last("legacy_write_rate_per_s") < 20 and at.last("cdc_source_lag_s") < 10
    assert at.last("consumer_process_ms_p95") > 500 and at.last("consumer_group_lag") > 2000
