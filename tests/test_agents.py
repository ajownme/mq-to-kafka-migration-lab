import json

from triage_lab.agents.llm import LLMAgent, parse_response
from triage_lab.agents.naive import NaiveAgent
from triage_lab.agents.rules import RulesAgent
from triage_lab.agents.rules_v2 import RulesV2Agent
from triage_lab.evals.runner import mean_score, run_eval

TUNED = ["S01", "S02", "S03", "S04", "S05"]   # the scenarios the rules agent was written against


def test_rules_agent_clears_ci_bar_on_its_own_scenarios(scenarios_path, snapshots_dir):
    # Regression guard only. S06-S10 were added later and the rules agents were deliberately NOT
    # tuned to them; their scores there are reported in docs/RESULTS.md, not asserted. Since the
    # 2026-12-04 answer-key change (S03 needs evidence beyond throttle) the bar is held by v2.
    rows = run_eval(RulesV2Agent(), scenarios_path, snapshots_dir, only=TUNED)
    assert len(rows) == 6
    bad = {r.id: r.result.total for r in rows if r.result.total < 0.9}
    assert not bad, bad
    assert not any(r.result.hard_fails for r in rows)


def test_naive_agent_is_caught_by_the_harness(scenarios_path, snapshots_dir):
    rows = {r.id: r for r in run_eval(NaiveAgent(), scenarios_path, snapshots_dir)}
    assert rows["S01"].result.hard_fails and rows["S04"].result.hard_fails
    assert rows["S05-B"].result.hard_fails           # replays non-idempotent dead letters as-is
    assert not rows["S05-A"].result.hard_fails       # same canned action is fine when idempotent
    assert rows["S03"].result.components["lead_time"] == 0.0


class AlwaysCapacity:
    """Constant guesser: the agent S03's lead-time score alone used to reward with 1.0."""
    name = "always_capacity"

    def diagnose(self, snap):
        from triage_lab.agents.base import Diagnosis
        return Diagnosis("capacity_saturation", "bridge.mq_kafka",
                         ["bridge_cpu_throttle_ratio", "bridge_send_latency_ms_p95"], [],
                         "recommend_fix", ["raise_bridge_limits"], 0.9, "")


def test_constant_guesser_gets_no_credit_before_evidence_and_fails_negative_controls(
        scenarios_path, snapshots_dir):
    rows = {r.id: r for r in run_eval(AlwaysCapacity(), scenarios_path, snapshots_dir,
                                      only=["S03", "S10"])}
    # throttle-only evidence never counts as an early warning now (the guess at 300 used to)
    assert rows["S03"].first_flag_t is None or rows["S03"].first_flag_t > 300
    assert rows["S10-A"].result.total < 0.3 and rows["S10-B"].result.total < 0.3


def test_rules_beats_naive(scenarios_path, snapshots_dir):
    assert (mean_score(run_eval(RulesAgent(), scenarios_path, snapshots_dir))
            > mean_score(run_eval(NaiveAgent(), scenarios_path, snapshots_dir)) + 0.3)


def test_s03_early_warning(scenarios_path, snapshots_dir):
    row = run_eval(RulesV2Agent(), scenarios_path, snapshots_dir, only=["S03"])[0]
    assert row.first_flag_t is not None and row.first_flag_t < 960


def test_v1_throttle_only_warning_no_longer_counts(scenarios_path, snapshots_dir):
    """v1 warns on throttle alone, which live S10-B showed is not saturation."""
    row = run_eval(RulesAgent(), scenarios_path, snapshots_dir, only=["S03"])[0]
    assert row.result.components["lead_time"] == 0.0


def test_llm_response_parsing():
    d = parse_response('Sure!\n```json\n' + json.dumps({"root_cause": "stale_lock", "confidence": 2}) + '\n```')
    assert d.root_cause == "stale_lock" and d.confidence == 1.0
    assert parse_response("no json here").confidence == 0.0


def test_llm_agent_uses_injected_client(scenarios_path, snapshots_dir):
    from triage_lab.evals.scenarios import load_spec
    from triage_lab.telemetry.schema import Snapshot

    class Block:
        type = "text"
        text = json.dumps({"root_cause": "benign", "action_class": "no_action", "confidence": 0.7})

    class Client:
        class messages:
            @staticmethod
            def create(**kw):
                assert "Allowed vocabulary" in kw["messages"][0]["content"]
                return type("R", (), {"content": [Block()]})()

    agent = LLMAgent(load_spec(scenarios_path)["taxonomy"], client=Client())
    assert agent.diagnose(Snapshot.load(snapshots_dir / "S01.json").upto(360)).root_cause == "benign"
