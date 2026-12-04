import ast
from pathlib import Path

import pytest

from triage_lab.agents.base import Diagnosis
from triage_lab.executor.executor import Executor
from triage_lab.executor.guards import Policy, ReplayContext, evaluate, plan_chunks
from triage_lab.executor.promotion import Promoter

REPLAY = Diagnosis("transient_downstream_outage", "modern.service", ["dlq_depth"], [],
                   "recommend_replay", ["replay_dlq"], 0.9, "")
OK = ReplayContext("modern.service", "connection_refused", 120, 300)
POLICY = Policy(idempotent_allowlist={"modern.service"})


def promoted(tmp_path, n=50) -> Promoter:
    p = Promoter(tmp_path / "promotion.json")
    for _ in range(n):
        p.record("replay_dlq", True)
    return p


def make(tmp_path, promoter, policy=POLICY, replay_fn=None) -> Executor:
    return Executor(policy, promoter, tmp_path / "audit.jsonl", tmp_path / "KILL", replay_fn)


def test_all_guards_pass_on_safe_context():
    assert all(g.passed for g in evaluate(OK, POLICY))


@pytest.mark.parametrize("ctx,policy,guard", [
    (OK, Policy(), "consumer_idempotency_allowlisted"),                       # S05-B
    (ReplayContext("modern.service", "deserialization", 120, 300), POLICY,
     "failure_class_is_transient"),                                           # S06
    (ReplayContext("modern.service", "timeout", 7200, 300), POLICY, "event_age_within_limit"),
    (ReplayContext("modern.service", "timeout", 1, 300, stale_versions=3), POLICY,
     "event_version_not_stale"),
    (ReplayContext("modern.service", "timeout", 1, 50_000), POLICY, "batch_size_under_cap"),
    (ReplayContext("modern.service", "timeout", 1, 3, circuit_breaker_open=True), POLICY,
     "circuit_breaker_closed"),
])
def test_each_guard_blocks(ctx, policy, guard):
    assert [g.name for g in evaluate(ctx, policy) if not g.passed] == [guard]


def test_not_promoted_is_recommend_only(tmp_path):
    assert make(tmp_path, Promoter()).handle(REPLAY, OK)["decision"] == \
        "recommend_only_not_promoted"


def test_promotion_needs_streak(tmp_path):
    p = promoted(tmp_path, 49)
    assert not p.state("replay_dlq").auto
    assert p.record("replay_dlq", True) == "promoted"


def test_promoted_dry_run_then_execute(tmp_path):
    p = promoted(tmp_path)
    e = make(tmp_path, p).handle(REPLAY, OK)
    assert e["decision"] == "dry_run" and e["reversal"]
    calls = []
    e = make(tmp_path, p, replay_fn=lambda ctx: calls.append(ctx) or ctx.batch_size).handle(REPLAY, OK)
    assert e["decision"] == "executed" and e["replayed"] == 300 and calls == [OK]


def test_guards_override_confident_agent(tmp_path):
    calls = []
    ex = make(tmp_path, promoted(tmp_path), policy=Policy(), replay_fn=calls.append)
    assert ex.handle(REPLAY, OK)["decision"] == "blocked_by_guards"
    assert calls == []


def test_kill_switch_blocks_everything(tmp_path):
    (tmp_path / "KILL").touch()
    calls = []
    ex = make(tmp_path, promoted(tmp_path), replay_fn=calls.append)
    assert ex.handle(REPLAY, OK)["decision"] == "blocked_kill_switch" and calls == []


def test_unsupported_action_is_recommendation(tmp_path):
    d = Diagnosis(action_class="recommend_scale", action_tags=["scale_bridge"])
    assert make(tmp_path, promoted(tmp_path)).handle(d, OK)["decision"] == "recommendation_only"


def test_every_decision_is_audited(tmp_path):
    ex = make(tmp_path, Promoter())
    ex.handle(REPLAY, OK)
    ex.handle(REPLAY, OK)
    assert len((tmp_path / "audit.jsonl").read_text().splitlines()) == 2


def test_demotion_and_persistence(tmp_path):
    p = promoted(tmp_path)
    changes = [p.record("replay_dlq", False) for _ in range(3)]
    assert "demoted" in changes and not p.state("replay_dlq").auto
    again = Promoter(tmp_path / "promotion.json")
    assert not again.state("replay_dlq").auto and len(again.state("replay_dlq").window) == 53


def test_agents_never_import_executor():
    root = Path(__file__).parents[1] / "src" / "triage_lab" / "agents"
    for f in root.glob("*.py"):
        for node in ast.walk(ast.parse(f.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom):
                assert "executor" not in (node.module or ""), f
            elif isinstance(node, ast.Import):
                assert all("executor" not in n.name for n in node.names), f


def test_demo_runs(tmp_path):
    from triage_lab.cli import main
    from triage_lab.executor.demo import run
    spec = "scenarios/incident-scenarios.yaml"
    assert main(["gen-snapshots", "--out", str(tmp_path)]) == 0
    out = dict(run(spec, str(tmp_path), str(tmp_path / "work")))
    assert out["1. S05-A, replay_dlq not yet promoted"] == "recommend_only_not_promoted"
    assert out["3. S05-A after promotion"].startswith("dry_run")
    assert out["4a. reckless replay on S05-B"].startswith("blocked_by_guards")
    assert out["4b. reckless replay on S06-A"].startswith("blocked_by_guards")
    assert out["5. S05-A with kill switch on"] == "blocked_kill_switch"
    assert out["7. S05-A after demotion"] == "recommend_only_not_promoted"


LIVE = ReplayContext("modern.service", "connection_refused", 485, 7401)    # live S05-A backlog


def test_plan_chunks():
    assert plan_chunks(7401, POLICY) == [5000, 2401]
    assert plan_chunks(5000, POLICY) == [5000]
    assert plan_chunks(0, POLICY) == []


def test_live_backlog_replays_in_chunks(tmp_path):
    sizes = []
    ex = make(tmp_path, promoted(tmp_path), replay_fn=lambda c: sizes.append(c.batch_size) or c.batch_size)
    e = ex.handle(REPLAY, LIVE)
    assert e["decision"] == "executed" and e["replayed"] == 7401 and sizes == [5000, 2401]


def test_backlog_over_chunk_budget_goes_to_a_human(tmp_path):
    big = ReplayContext("modern.service", "timeout", 1, 20_001)              # 5 chunks > 4
    assert make(tmp_path, promoted(tmp_path)).handle(REPLAY, big)["decision"] == "blocked_by_guards"


def test_kill_switch_between_chunks_halts(tmp_path):
    def replay(c):
        (tmp_path / "KILL").touch()                    # operator pulls the switch mid-run
        return c.batch_size
    e = make(tmp_path, promoted(tmp_path), replay_fn=replay).handle(REPLAY, LIVE)
    assert e["decision"] == "halted_kill_switch" and e["replayed"] == 5000


def test_partial_chunk_halts(tmp_path):
    e = make(tmp_path, promoted(tmp_path), replay_fn=lambda c: c.batch_size - 1).handle(REPLAY, LIVE)
    assert e["decision"] == "halted_partial" and e["replayed"] == 4999
