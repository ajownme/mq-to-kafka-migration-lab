"""Graduated autonomy: an action type starts recommend-only, is promoted to auto-execute after a
streak of verified-correct recommendations at a minimum accuracy, and is demoted automatically when
rolling accuracy drops. Proposal from docs/AUTONOMY.md: 50 consecutive correct at >= 98%."""
from __future__ import annotations

import json
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class PromotionState:
    action: str
    auto: bool = False
    streak: int = 0
    window: deque = field(default_factory=lambda: deque(maxlen=100))   # recent outcomes (bools)

    @property
    def accuracy(self) -> float:
        return sum(self.window) / len(self.window) if self.window else 0.0


class Promoter:
    def __init__(self, path: str | Path | None = None, promote_streak: int = 50,
                 promote_accuracy: float = 0.98, demote_accuracy: float = 0.95):
        self.path = Path(path) if path else None
        self.promote_streak, self.promote_accuracy = promote_streak, promote_accuracy
        self.demote_accuracy = demote_accuracy
        self.states: dict[str, PromotionState] = {}
        if self.path and self.path.exists():
            for a, d in json.loads(self.path.read_text()).items():
                self.states[a] = PromotionState(a, d["auto"], d["streak"],
                                                deque(d["window"], maxlen=100))

    def state(self, action: str) -> PromotionState:
        return self.states.setdefault(action, PromotionState(action))

    def record(self, action: str, correct: bool) -> str | None:
        """Record a human-verified outcome. Returns 'promoted' / 'demoted' when the mode changes."""
        s = self.state(action)
        s.window.append(correct)
        s.streak = s.streak + 1 if correct else 0
        change = None
        if (not s.auto and s.streak >= self.promote_streak
                and s.accuracy >= self.promote_accuracy):
            s.auto, change = True, "promoted"
        elif s.auto and (not correct and s.accuracy < self.demote_accuracy):
            s.auto, change = False, "demoted"
        self._save()
        return change

    def _save(self) -> None:
        if self.path:
            self.path.write_text(json.dumps({a: {"auto": s.auto, "streak": s.streak,
                                                 "window": list(s.window)}
                                             for a, s in self.states.items()}))
