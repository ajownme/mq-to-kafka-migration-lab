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
