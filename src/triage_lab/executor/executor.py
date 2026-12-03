"""The deterministic executor. Order of checks, all of which are logged:
kill switch -> action supported -> promoted to auto -> every guard passes -> execute (or dry run).
Anything short of all of those leaves the agent's output as a recommendation for a human."""
from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path

from ..agents.base import Diagnosis
from .guards import Policy, ReplayContext, evaluate
from .promotion import Promoter

SUPPORTED = {"replay_dlq"}           # the one action type allowed to graduate (docs/AUTONOMY.md)
REVERSAL = {"replay_dlq": "replayed events are idempotent upserts; re-apply the prior version "
                          "from the modern DB audit columns, or restore from the DLQ copy"}


class Executor:
    def __init__(self, policy: Policy, promoter: Promoter, audit_path: str | Path,
                 kill_switch_path: str | Path, replay_fn: Callable[[ReplayContext], int] | None = None):
        """replay_fn performs the replay and returns how many events it re-sent. None = dry run."""
        self.policy, self.promoter = policy, promoter
        self.audit_path, self.kill_switch = Path(audit_path), Path(kill_switch_path)
        self.replay_fn = replay_fn

    def handle(self, diag: Diagnosis, ctx: ReplayContext) -> dict:
        action = next((t for t in diag.action_tags if t in SUPPORTED), None)
        entry = {"ts": time.time(), "agent": {"root_cause": diag.root_cause,
                 "action_class": diag.action_class, "tags": diag.action_tags,
                 "confidence": diag.confidence, "summary": diag.summary},
                 "action": action, "context": asdict(ctx), "guards": [], "reversal": None}
        if self.kill_switch.exists():
            entry["decision"] = "blocked_kill_switch"
        elif action is None:
            entry["decision"] = "recommendation_only"         # nothing this executor may run
        elif not self.promoter.state(action).auto:
            entry["decision"] = "recommend_only_not_promoted"
        else:
            guards = evaluate(ctx, self.policy)
            entry["guards"] = [asdict(g) for g in guards]
            if not all(g.passed for g in guards):
                entry["decision"] = "blocked_by_guards"
            elif self.replay_fn is None:
                entry["decision"], entry["reversal"] = "dry_run", REVERSAL[action]
            else:
                entry["decision"], entry["reversal"] = "executed", REVERSAL[action]
                entry["replayed"] = self.replay_fn(ctx)
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        with self.audit_path.open("a") as f:
            f.write(json.dumps(entry) + "\n")
        return entry
