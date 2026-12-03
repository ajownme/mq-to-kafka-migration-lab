"""Tier-3 sandbox (backlog B8): the only place an action can be taken, and only one action type
(dead-letter replay). The agent decides WHAT; this package decides WHETHER it is safe, with
deterministic guards, an audit log, a kill switch and graduated promotion. See docs/AUTONOMY.md.

Agents must never import this package (enforced by tests/test_executor.py)."""
