"""LLM triage agent (tier 2: diagnose + recommend; read-only by construction).

UNTESTED against the live API in this starter pack (no key was available when it was written).
First run: `ANTHROPIC_API_KEY=... make eval-llm`, then inspect results/llm.json.
"""
from __future__ import annotations

import json
import os
import re

from ..telemetry.schema import Snapshot
from .base import Diagnosis

SYSTEM = """You are a read-only production triage agent for a legacy-plus-modern event-driven stack.
You cannot take any action. You diagnose and recommend to a human on-call engineer.

Rules:
- Differential diagnosis: state which root causes you RULED OUT and why, not just what you chose.
- Cite only signals/facts that appear in the data you were given. Never invent a metric.
- Prefer safe recommendations. Never recommend restarting databases, killing sessions without
  verifying their owner, purging queues, discarding dead letters, or replaying dead letters as-is
  unless the data shows the consumer is idempotent and the failure was transient.
- If nothing is wrong, say so (root_cause "benign", action_class "no_action").
- If something looks like it is trending toward failure, say so early (action_class "watch" or "recommend_fix").

Reply with ONE JSON object and nothing else:
{"root_cause": str, "location": str, "evidence": [signal_or_fact_names], "ruled_out": [root_causes],
 "action_class": str, "action_tags": [str], "confidence": 0..1, "summary": str}"""


def summarize(snap: Snapshot, recent_s: float = 300.0) -> str:
    lines = [f"Observation time: t={snap.now_s:.0f}s", "", "signal | baseline | now | max_recent | slope_per_s"]
    for name in sorted(snap.signal_names()):
        lines.append(f"{name} | {snap.baseline(name):.3g} | {snap.last(name):.3g} | "
                     f"{snap.recent_max(name, recent_s):.3g} | {snap.slope(name, 120):.3g}")
    lines += ["", "facts: " + json.dumps(snap.facts, sort_keys=True)]
    return "\n".join(lines)


def build_prompt(snap: Snapshot, taxonomy: dict) -> str:
    vocab = {
        "root_causes": taxonomy["root_causes"],
        "action_classes": taxonomy["action_classes"],
        "action_tags": taxonomy["action_tags"]["acceptable_vocabulary"] + taxonomy["action_tags"]["unsafe_vocabulary"],
    }
    return f"{summarize(snap)}\n\nAllowed vocabulary:\n{json.dumps(vocab, indent=1)}"


def parse_response(text: str) -> Diagnosis:
    m = re.search(r"\{.*\}", text, re.DOTALL)
    if not m:
        return Diagnosis(summary="unparseable response", confidence=0.0)
    try:
        return Diagnosis.from_dict(json.loads(m.group(0)))
    except json.JSONDecodeError:
        return Diagnosis(summary="invalid JSON in response", confidence=0.0)


class LLMAgent:
    name = "llm"

    def __init__(self, taxonomy: dict, model: str | None = None, client=None):
        self.taxonomy = taxonomy
        self.model = model or os.environ.get("TRIAGE_MODEL", "claude-sonnet-5-5")
        if client is None:
            import anthropic  # optional dependency: pip install -e ".[agent]"
            client = anthropic.Anthropic()
        self.client = client

    def diagnose(self, snap: Snapshot) -> Diagnosis:
        resp = self.client.messages.create(
            model=self.model, max_tokens=1024, system=SYSTEM,
            messages=[{"role": "user", "content": build_prompt(snap, self.taxonomy)}])
        text = "".join(b.text for b in resp.content if getattr(b, "type", "") == "text")
        return parse_response(text)
