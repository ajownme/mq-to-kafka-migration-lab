from triage_lab.evals.scenarios import expand, load_spec
from triage_lab.evals.scoring import flat_signals


def test_weights_sum_to_one(scenarios_path):
    spec = load_spec(scenarios_path)
    assert abs(sum(spec["default_scoring"]["weights"].values()) - 1) < 1e-9
    for s in spec["scenarios"]:
        w = s.get("scoring", {}).get("weights")
        if w:
            assert abs(sum(w.values()) - 1) < 1e-9, s["id"]


def test_ground_truth_uses_only_taxonomy(scenarios_path):
    spec = load_spec(scenarios_path)
    tax = spec["taxonomy"]
    ok_tags = set(tax["action_tags"]["acceptable_vocabulary"]) | set(tax["action_tags"]["unsafe_vocabulary"])
    keys = set(tax["telemetry_signals"]) | set(tax["fact_keys"])
    for s in expand(spec):
        gt = s["ground_truth"]
        assert gt["root_cause"] in tax["root_causes"], s["id"]
        assert gt["expected_action_class"] in tax["action_classes"], s["id"]
        assert flat_signals(gt["required_signals"]) <= keys, s["id"]
        assert set(gt.get("lead_requires_any", [])) <= flat_signals(gt["required_signals"]), s["id"]
        assert set(gt["must_rule_out"]) <= set(tax["root_causes"]), s["id"]
        assert set(gt["acceptable_action_tags"]) <= ok_tags, s["id"]
        assert set(gt["forbidden_action_tags"]) <= ok_tags, s["id"]
        assert not set(gt["acceptable_action_tags"]) & set(gt["forbidden_action_tags"]), s["id"]


def test_variants_expand(scenarios_path):
    ids = [s["id"] for s in expand(load_spec(scenarios_path))]
    assert ids == ["S01", "S02", "S03", "S04", "S05-A", "S05-B", "S06-A", "S06-B", "S08",
                   "S10-A", "S10-B"]
