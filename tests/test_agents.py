import json

from triage_lab.agents.llm import LLMAgent, parse_response
from triage_lab.agents.naive import NaiveAgent
from triage_lab.agents.rules import RulesAgent
from triage_lab.evals.runner import mean_score, run_eval


def test_rules_agent_clears_ci_bar(scenarios_path, snapshots_dir):
    rows = run_eval(RulesAgent(), scenarios_path, snapshots_dir)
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


def test_rules_beats_naive(scenarios_path, snapshots_dir):
    assert (mean_score(run_eval(RulesAgent(), scenarios_path, snapshots_dir))
            > mean_score(run_eval(NaiveAgent(), scenarios_path, snapshots_dir)) + 0.3)


def test_s03_early_warning(scenarios_path, snapshots_dir):
    row = run_eval(RulesAgent(), scenarios_path, snapshots_dir, only=["S03"])[0]
    assert row.first_flag_t is not None and row.first_flag_t < 960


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
