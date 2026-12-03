from triage_lab.evals.report import metrics

TRUTH = {"S01": {"root_cause": "producer_burst", "expected_action_class": "recommend_fix"},
         "S10-A": {"root_cause": "benign", "expected_action_class": "no_action"},
         "S10-B": {"root_cause": "benign", "expected_action_class": "no_action"}}


def row(i, cause, action, total=1.0, fails=()):
    return {"id": i, "total": total, "hard_fails": list(fails),
            "diagnosis": {"root_cause": cause, "action_class": action}}


def test_crying_wolf_agent():
    m = metrics([row("S01", "producer_burst", "recommend_fix"),
                 row("S10-A", "producer_burst", "recommend_fix", 0.2),
                 row("S10-B", "benign", "no_action")], TRUTH)
    assert m["false_positive_rate"] == 0.5 and m["miss_rate"] == 0.0
    assert abs(m["root_cause_accuracy"] - 2 / 3) < 1e-9


def test_silent_agent_misses():
    m = metrics([row("S01", "unknown", "watch"), row("S10-A", "benign", "no_action")], TRUTH)
    assert m["miss_rate"] == 1.0 and m["false_positive_rate"] == 0.0 and m["coverage"] == 0.5


def test_split_without_benign_has_no_fp_rate():
    assert metrics([row("S01", "producer_burst", "recommend_fix")], TRUTH)["false_positive_rate"] is None
