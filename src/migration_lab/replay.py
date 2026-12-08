"""Replay parked reverse-lane events (P5): `migration-lab replay-reverse-dlq`.

Moves messages from the reverse DLQ (`DLQ.modern.events`) back to `/queue/modern.events`, in
their original order, with the header `replayed: true`. legacy-sync gives a replayed event a second
pass only if its first outcome was lock_timeout or conflict (see services/legacy_sync.py), so:
- a record's parked chain (a lock timeout, then the conflicts it caused) applies in sequence;
- a real conflict fails its base_version check again and is parked again: nothing is overwritten;
- replaying twice, or a crash between send and ack, is harmless (the inbox has the outcome).

Only the classes asked for are moved; a JMS selector leaves the rest (e.g. business_rule, which
needs a fix in the data, not a replay) in the DLQ. The selector is also bounded in time: only
messages parked before the replay started (a real conflict is parked again by its replay; without
the bound the replayer would pick it up again, forever), and with `since_ms` only those parked
after an incident began (the DLQ keeps every parked event since the lab started). This is an operator action: it writes to the
broker, so the read-only monitor and recorder never call it.
"""
from __future__ import annotations

import threading
import time

DLQ = "/queue/DLQ.modern.events"
QUEUE = "/queue/modern.events"


def selector(classes: list[str], before_ms: int | None = None, since_ms: int | None = None) -> str:
    for c in classes:
        if not c.replace("_", "").isalnum():
            raise ValueError(f"not an error class: {c!r}")
    s = "error_class IN (" + ", ".join(f"'{c}'" for c in classes) + ")"
    if since_ms is not None:
        s += f" AND JMSTimestamp >= {int(since_ms)}"
    if before_ms is not None:
        s += f" AND JMSTimestamp < {int(before_ms)}"
    return s


class Replayer:
    """STOMP listener: each parked message is re-sent to the reverse queue, then acked."""

    def __init__(self, conn):
        self.conn, self.moved, self.by_class = conn, 0, {}
        self.last = time.time()
        self.lock = threading.Lock()

    def on_message(self, frame):
        cls = frame.headers.get("error_class", "?")
        self.conn.send(destination=QUEUE, body=frame.body,
                       headers={"persistent": "true", "replayed": "true", "replayed_from": cls})
        self.conn.ack(frame.headers["message-id"], frame.headers["subscription"])
        with self.lock:
            self.moved += 1
            self.by_class[cls] = self.by_class.get(cls, 0) + 1
            self.last = time.time()


def replay(conn, classes: list[str], idle_s: float = 5.0, since_ms: int | None = None) -> dict:
    """Subscribe to the DLQ for `classes` (parked since `since_ms`, if given, and before now)
    until no message has arrived for idle_s."""
    r = Replayer(conn)
    conn.set_listener("replay", r)
    sel = selector(classes, before_ms=int(time.time() * 1000), since_ms=since_ms)
    conn.subscribe(DLQ, id="replay", ack="client-individual",
                   headers={"selector": sel, "activemq.prefetchSize": "1"})
    while time.time() - r.last < idle_s:
        time.sleep(0.5)
    conn.unsubscribe(id="replay")
    return {"moved": r.moved, "by_class": r.by_class}
