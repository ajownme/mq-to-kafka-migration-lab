"""Deterministic safety guards for dead-letter replay. They read facts about the dead letters and
the consumer, never the agent's reasoning: an agent that is confidently wrong cannot pass them."""
from __future__ import annotations

from dataclasses import dataclass, field

TRANSIENT_CLASSES = {"connection_refused", "timeout", "unavailable"}


@dataclass
class ReplayContext:
    """What the executor knows about the replay, from the platform rather than from the agent."""
    consumer: str
    error_class: str
    oldest_event_age_s: float
    batch_size: int
    stale_versions: int = 0                 # events older than the version already applied downstream
    circuit_breaker_open: bool = False


@dataclass
class Policy:
    idempotent_allowlist: set[str] = field(default_factory=set)
    max_event_age_s: float = 3600
    max_batch: int = 5000


@dataclass
class GuardResult:
    name: str
    passed: bool
    detail: str


def evaluate(ctx: ReplayContext, policy: Policy) -> list[GuardResult]:
    """All six guards from scenarios/incident-scenarios.yaml (S05-A autonomy). Every one must pass."""
    return [
        GuardResult("consumer_idempotency_allowlisted", ctx.consumer in policy.idempotent_allowlist,
                    f"{ctx.consumer} {'is' if ctx.consumer in policy.idempotent_allowlist else 'is not'}"
                    " on the idempotency allowlist"),
        GuardResult("failure_class_is_transient", ctx.error_class in TRANSIENT_CLASSES,
                    f"error class {ctx.error_class!r}"),
        GuardResult("event_age_within_limit", ctx.oldest_event_age_s <= policy.max_event_age_s,
                    f"oldest event {ctx.oldest_event_age_s:.0f}s, limit {policy.max_event_age_s:.0f}s"),
        GuardResult("event_version_not_stale", ctx.stale_versions == 0,
                    f"{ctx.stale_versions} event(s) older than the applied version"),
        GuardResult("batch_size_under_cap", ctx.batch_size <= policy.max_batch,
                    f"batch {ctx.batch_size}, cap {policy.max_batch}"),
        GuardResult("circuit_breaker_closed", not ctx.circuit_breaker_open,
                    "circuit breaker " + ("open" if ctx.circuit_breaker_open else "closed")),
    ]
