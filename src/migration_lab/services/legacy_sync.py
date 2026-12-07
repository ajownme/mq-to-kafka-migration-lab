"""Reverse-lane sink (B3): applies modern events from ActiveMQ `modern.events` to the legacy DB.

- Version guard: an event is applied only if it is newer than the legacy row, so redeliveries
  are no-ops (the lanes are at-least-once).
- Write conflict (S09): the legacy row already has the SAME version, written by the legacy side.
  Both systems bumped the record from the same version at nearly the same time, and each side's
  guard rejects the other's update. This service cannot know which write should win (a policy
  decision), so it leaves the row alone and parks the losing event in the reverse dead-letter
  queue with error_class write_conflict. Without parking, the next update on the record makes
  both DBs agree again and the modern change is silently lost (measured live, S09).
- Business-rule rejection (S07): the legacy DB refuses the event (a constraint the modern system
  does not have). The event goes to the reverse dead-letter queue with its error class.
- Losing its own DB connection is not the event's fault: reconnect and retry, never dead-letter.

Telemetry (10 s): reverse_throughput_eps, reverse_error_rate_per_s (rejections),
reverse_dlq_depth (rejections + parked conflicts), version_conflict_rate_per_s; fact
reverse_dlq_error_class (class of the latest parked event).
"""
import json
import threading
import time
import traceback

import psycopg
import stomp

from ..telemetry.emitter import Telemetry
from .common import env, mq_queue_size

QUEUE = "/queue/modern.events"
DLQ = "DLQ.modern.events"
APPLY = ("UPDATE records SET version = %s, origin = 'modern', payload = payload || %s::jsonb, "
         "updated_at = now() WHERE entity_id = %s AND version < %s RETURNING id")
CURRENT = "SELECT version, origin FROM records WHERE entity_id = %s"


def connect_db(dsn: str):
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True, application_name="legacy.sync",
                                   connect_timeout=3)
        except psycopg.OperationalError as exc:
            print(f"legacy DB unavailable, retrying: {str(exc).strip()[:120]}", flush=True)
            time.sleep(1)


def classify(db, ev: dict) -> str:
    """Outcome for one modern event: applied | stale | conflict | missing. Raises psycopg errors."""
    row = db.execute(APPLY, (ev["version"], json.dumps(ev.get("payload") or {}), ev["entity_id"],
                             ev["version"])).fetchone()
    if row:
        return "applied"
    cur = db.execute(CURRENT, (ev["entity_id"],)).fetchone()
    if cur is None:
        return "missing"
    version, origin = cur
    return "conflict" if version == ev["version"] and origin != "modern" else "stale"


class Sync(stomp.ConnectionListener):
    def __init__(self, conn, db, reconnect):
        self.conn, self.db, self.reconnect = conn, db, reconnect
        self.lock = threading.Lock()
        self.counts = {"applied": 0, "stale": 0, "conflict": 0, "missing": 0, "rejected": 0, "echo": 0}
        self.error_class: str | None = None
        self.failed = False

    def on_message(self, frame):
        try:
            self.handle(frame)
        except Exception:  # noqa: BLE001  escaping here kills stomp's receiver thread silently
            traceback.print_exc()
            self.failed = True

    def handle(self, frame):
        ev = json.loads(frame.body)
        ack = (frame.headers["message-id"], frame.headers["subscription"])
        if ev.get("origin") != "modern":                        # echo guard
            outcome = "echo"
        else:
            while True:
                try:
                    outcome = classify(self.db, ev)
                    break
                except psycopg.Error as exc:
                    if isinstance(exc, psycopg.OperationalError) and (self.db.closed or self.db.broken):
                        print("legacy DB connection lost, reconnecting", flush=True)
                        self.db = self.reconnect()
                        continue
                    outcome = "rejected"                         # the legacy DB refused the event
                    self.error_class = ("business_rule" if isinstance(exc, psycopg.errors.CheckViolation)
                                        else type(exc).__name__)
                    self.conn.send(destination=f"/queue/{DLQ}", body=frame.body,
                                   headers={"persistent": "true", "error_class": self.error_class})
                    break
        if outcome == "conflict":                                  # park it, never drop it
            self.error_class = "write_conflict"
            self.conn.send(destination=f"/queue/{DLQ}", body=frame.body,
                           headers={"persistent": "true", "error_class": "write_conflict"})
        with self.lock:
            self.counts[outcome] += 1
        self.conn.ack(*ack)

    def take_counts(self) -> dict:
        with self.lock:
            counts, self.counts = self.counts, dict.fromkeys(self.counts, 0)
        return counts


def main() -> None:
    tel = Telemetry(env("TELEMETRY_PATH", "/telemetry/legacy_sync.jsonl"), "legacy_sync")

    def reconnect():
        return connect_db(env("LEGACY_DSN"))

    conn = stomp.Connection([(env("MQ_HOST"), int(env("MQ_STOMP_PORT")))])
    sync = Sync(conn, reconnect(), reconnect)
    conn.set_listener("sync", sync)
    conn.connect(env("MQ_USER"), env("MQ_PASS"), wait=True)
    conn.subscribe(QUEUE, id="1", ack="client-individual", headers={"activemq.prefetchSize": "50"})
    last = time.time()
    while True:
        if sync.failed or not conn.is_connected():   # exit, do not idle as a zombie
            raise SystemExit("legacy-sync: handling failed or STOMP disconnected, exiting")
        time.sleep(max(0.0, last + 10 - time.time()))
        elapsed, last = time.time() - last, time.time()
        c = sync.take_counts()
        tel.emit(facts={"reverse_dlq_error_class": sync.error_class},
                 reverse_throughput_eps=(c["applied"] + c["stale"] + c["conflict"]) / elapsed,
                 reverse_error_rate_per_s=c["rejected"] / elapsed,
                 reverse_dlq_depth=mq_queue_size(DLQ),
                 version_conflict_rate_per_s=c["conflict"] / elapsed)


if __name__ == "__main__":
    main()
