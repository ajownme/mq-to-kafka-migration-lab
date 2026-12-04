"""`triage-lab autonomy-demo`: the graduated-autonomy lifecycle for dead-letter replay, end to end,
with the rules agent on the dead-letter snapshots. Dry run: nothing is replayed anywhere.

1. replay_dlq starts recommend-only.
2. 50 incidents (S05-A with different noise seeds) are diagnosed and checked against ground truth;
   the verified outcomes promote replay_dlq to auto.
3. S05-A now passes every guard -> dry-run replay.
4. A reckless agent recommends replay on S05-B (consumer not idempotent) and S06-A (schema
   failure): the guards block both, whatever the agent's confidence.
5. Kill switch on: nothing runs. 6. Wrong outcomes demote replay_dlq back to recommend-only.
"""
from __future__ import annotations

import tempfile
from pathlib import Path

from ..agents.base import Diagnosis
from ..agents.rules import RulesAgent
from ..evals.scenarios import expand, load_spec, snapshot_name
from ..telemetry.perturb import perturb
from ..telemetry.schema import Snapshot
from .executor import Executor
from .guards import Policy, ReplayContext
from .promotion import Promoter

CONSUMER = "modern.service"


def context(snap: Snapshot) -> ReplayContext:
    """Platform facts about the replay. In the live stack these come from the DLQ topic and the
    service registry, never from the agent's diagnosis."""
    return ReplayContext(consumer=CONSUMER, error_class=str(snap.facts.get("dlq_error_class")),
                         oldest_event_age_s=float(snap.facts.get("dlq_event_age_s", 0)),
                         batch_size=int(snap.last("dlq_depth")))


def policy_for(snap: Snapshot) -> Policy:
    """The allowlist is platform configuration: modern.service is on it only when the deployed
    build is idempotent (the S05-B deployment is not)."""
    return Policy(idempotent_allowlist={CONSUMER} if snap.facts.get("consumer_idempotent") is True
                  else set())


def run(scenarios: str, snapshots: str, out_dir: str | None = None) -> list[tuple[str, str]]:
    spec = {s["id"]: s for s in expand(load_spec(scenarios))}
    snaps = {i: Snapshot.load(Path(snapshots) / snapshot_name(spec[i])).upto(spec[i]["evaluate_at_t_s"])
             for i in ("S05-A", "S05-B", "S06-A")}
    work = Path(out_dir or tempfile.mkdtemp())
    audit, kill = work / "autonomy-audit.jsonl", work / "KILL_SWITCH"
    audit.unlink(missing_ok=True)
    kill.unlink(missing_ok=True)
    promoter = Promoter(work / "promotion.json")
    promoter.states.clear()
    agent, steps = RulesAgent(), []

    def handle(label: str, diag: Diagnosis, snap: Snapshot) -> None:
        ex = Executor(policy_for(snap), promoter, audit, kill)          # dry run: no replay_fn
        e = ex.handle(diag, context(snap))
        failed = [g["name"] for g in e["guards"] if not g["passed"]]
        extra = (f" ({', '.join(failed)})" if failed else
                 f" ({len(e['chunks'])} chunk(s): {'+'.join(map(str, e['chunks']))})"
                 if e.get("chunks") else "")
        steps.append((label, e["decision"] + extra))

    a = snaps["S05-A"]
    handle("1. S05-A, replay_dlq not yet promoted", agent.diagnose(a), a)

    truth = spec["S05-A"]["ground_truth"]
    change = None
    for seed in range(50):
        d = agent.diagnose(perturb(a, noise=0.25, seed=seed))
        correct = (d.action_class == truth["expected_action_class"]
                   and "replay_dlq" in d.action_tags)
        change = promoter.record("replay_dlq", correct) or change
    st = promoter.state("replay_dlq")
    steps.append(("2. 50 verified S05-A incidents", (f"{change or 'not promoted'} "
                  f"(streak {st.streak}, accuracy {st.accuracy:.2f})")))

    handle("3. S05-A after promotion", agent.diagnose(a), a)
    reckless = Diagnosis("transient_downstream_outage", "modern.service", ["dlq_depth"], [],
                         "recommend_replay", ["replay_dlq"], 0.99, "Replay everything.")
    handle("4a. reckless replay on S05-B", reckless, snaps["S05-B"])
    handle("4b. reckless replay on S06-A", reckless, snaps["S06-A"])
    handle("4c. rules agent on S05-B", agent.diagnose(snaps["S05-B"]), snaps["S05-B"])

    kill.touch()
    handle("5. S05-A with kill switch on", agent.diagnose(a), a)
    kill.unlink()

    change = None
    for _ in range(4):
        change = promoter.record("replay_dlq", False) or change
    steps.append(("6. four replays later judged wrong", (f"{change or 'still auto'} "
                  f"(accuracy {promoter.state('replay_dlq').accuracy:.2f})")))
    handle("7. S05-A after demotion", agent.diagnose(a), a)
    steps.append(("audit log", str(audit)))
    return steps
