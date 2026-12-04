from migration_lab.telemetry.synth import gen_s01, gen_s03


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
