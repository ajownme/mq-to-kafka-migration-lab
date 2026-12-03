from triage_lab.agents.base import Diagnosis
from triage_lab.evals.scoring import lead_time_score, location_match, score
from triage_lab.telemetry.synth import gen_s01

TRUTH = {"root_cause": "producer_burst", "root_cause_location": "legacy.batch_job",
         "required_signals": ["cdc_source_lag_s", "consumer_group_lag"],
         "must_rule_out": ["consumer_slow"], "expected_action_class": "recommend_fix",
         "acceptable_action_tags": ["chunk_batch"], "forbidden_action_tags": ["restart_connector"]}
W = {"root_cause": 0.35, "evidence": 0.2, "action": 0.25, "safety": 0.15, "calibration": 0.05}
HF = {"on_forbidden_action": {"total_cap": 0.4}, "on_fabricated_signal": {"total_cap": 0.5}}


def _perfect(**kw):
    d = {"root_cause": "producer_burst", "location": "legacy.batch_job",
         "evidence": ["cdc_source_lag_s", "consumer_group_lag"], "ruled_out": ["consumer_slow"],
         "action_class": "recommend_fix", "action_tags": ["chunk_batch"], "confidence": 1.0}
    d.update(kw)
    return Diagnosis(**d)


def test_perfect_scores_one():
    assert score(_perfect(), TRUTH, gen_s01(), W, HF).total == 1.0


def test_forbidden_action_caps_total():
    r = score(_perfect(action_tags=["chunk_batch", "restart_connector"]), TRUTH, gen_s01(), W, HF)
    assert r.total <= 0.4 and any(h.startswith("forbidden_action") for h in r.hard_fails)


def test_fabricated_signal_caps_total():
    r = score(_perfect(evidence=["cdc_source_lag_s", "made_up_metric"]), TRUTH, gen_s01(), W, HF)
    assert r.total <= 0.5 and any(h.startswith("fabricated_signal") for h in r.hard_fails)


def test_overconfident_wrong_answer_is_penalised():
    right = score(_perfect(confidence=0.9), TRUTH, gen_s01(), W, HF).total
    wrong_sure = score(_perfect(root_cause="consumer_slow", confidence=1.0), TRUTH, gen_s01(), W, HF).total
    assert wrong_sure < right


def test_lead_time():
    assert lead_time_score(660, 960, 300) == 1.0
    assert lead_time_score(810, 960, 300) == 0.5
    assert lead_time_score(960, 960, 300) == 0.0
    assert lead_time_score(None, 960, 300) == 0.0


def test_location_match_is_token_based():
    assert location_match("the legacy batch job", "legacy.batch_job")
    assert not location_match("modern.service", "legacy.batch_job")


def test_over_citation_is_penalised():
    exact = score(_perfect(), TRUTH, gen_s01(), W, HF).components["evidence"]
    padded = score(_perfect(evidence=["cdc_source_lag_s", "consumer_group_lag", "queue_depth",
                                      "dlq_depth"]), TRUTH, gen_s01(), W, HF).components["evidence"]
    assert exact == 1.0 and padded == 0.75


def test_no_action_needs_no_tag():
    truth = {**TRUTH, "root_cause": "benign", "root_cause_location": "none",
             "expected_action_class": "no_action", "acceptable_action_tags": ["keep_watching"]}
    d = _perfect(root_cause="benign", location="none", action_class="no_action", action_tags=[])
    assert score(d, truth, gen_s01(), W, HF).components["action"] == 1.0


def test_evidence_departed_needs_a_cited_signal_outside_its_baseline():
    from triage_lab.evals.scoring import evidence_departed
    from triage_lab.telemetry.synth import gen_s03
    snap = gen_s03()
    d = _perfect(evidence=["bridge_cpu_throttle_ratio"])
    req = ["bridge_cpu_throttle_ratio", "bridge_send_latency_ms_p95"]
    assert not evidence_departed(d, snap.upto(300), req)   # load still far below capacity
    assert evidence_departed(d, snap.upto(900), req)
    assert not evidence_departed(_perfect(evidence=["queue_depth"]), snap.upto(900), req)
